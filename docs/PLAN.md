# SwiftRing implementation plan

## Agreed direction

C++20 library, Linux x86-64, one publisher and multiple subscribers. Subscribers join before publication or during enforced publisher quiescence. REJECT is the default; implement it first. No dynamic allocation or mutex locks on polling paths; bounded O(1) attempts for fixed-size messages in SPSC. Broadcast may scan subscriber cursors.

## Milestones

1. Foundation: CMake package, configuration API, validation, external consumer, Linux CI.
2. Lifecycle (mapping, validation, lifetime locks and publisher ownership implemented; stable subscriber identities implemented): versioned shared mappings, readiness, exclusive roles, stable subscriber identities, safe cleanup and checked layout sizing.
3. REJECT SPSC (implemented; deterministic crash-transition injection pending): complete-message publication, copy-out receive, explicit ACK, full/empty results, wraparound and subprocess tests.
4. REJECT broadcast and restart (implemented; exhaustive fault injection pending): per-subscriber cursors, slowest-reader retention, deterministic crash tests.
5. DROP_NEWEST (implemented; Linux CI passed): explicit incoming-loss opt-in, `DROPPED_NEWEST` result, and shared publication/drop statistics, without mutating accepted backlog. Reconnect, publisher handoff, rejected/error calls, and retained-message replay passed Linux tests. Counter saturation was reviewed without an exhaustive runtime saturation test.
6. BLOCK, SPIN_WAIT, and HYBRID are implemented and passed Linux CI across GCC Debug, GCC Debug with ASan/UBSan, and Clang Release. HYBRID received 20 repeat runs alongside the other wait-policy concurrency checks and installed-package consumption.
7. OVERWRITE_OLDEST: reservation/generation protocol, explicit loss opt-in, gap detection, stale-ACK rejection. Return READER_BUSY without eviction or publication if a reader is copying the target slot. Prove safety before implementation.
8. Policy test matrix: unit tests, subprocess tests, deterministic fault injection, randomized sequence/checksum stress, allocation audits.
9. Native benchmarks: per-policy attempted/accepted/delivered/lost rates, p50/p99/p99.9 latency, throughput, CPU, fanout and saturation. Separate publish-call, delivery, and all-ACK timing. Preserve raw repeated results and host details.
10. Integration examples and operations guide.

## Policy semantics

| Policy | Full ring | Retention |
| --- | --- | --- |
| REJECT | BUFFER_FULL immediately | Existing messages retained |
| BLOCK | `try_publish`: BUFFER_FULL; `publish`: wait for space, timeout or cancellation | ACK before reuse |
| SPIN_WAIT | `try_publish`: BUFFER_FULL; `publish`: busy-poll until space, timeout or cancellation | ACK before reuse |
| DROP_NEWEST | Return DROPPED_NEWEST and count the incoming drop | Accepted backlog and ACK cursors retained |
| OVERWRITE_OLDEST | Safely evict or return READER_BUSY | Evicted messages lost; report gaps |
| HYBRID | `try_publish`: BUFFER_FULL; `publish`: spin for `spin_duration`, then futex-wait until space, timeout or cancellation | ACK before reuse |

Keep storage, retention and waiting layers separate. Select policy at creation, validate attachments, and do not switch retention modes live. Ordinary concurrent payload copying and overwrite is unsafe even with a sequence check afterward. Use short read reservations and exclusive replacement; abandoned reservations require verified ownership recovery, not timeout-based reclamation.

Receiving is separate from ACK. Restart can replay unacknowledged retained messages; application effects may repeat. Shared memory is not durable across reboot, unlink or power loss. Publisher retry can also duplicate application events. Loss policies explicitly weaken delivery guarantees.

## DROP_NEWEST milestone contract

- Creation requires `allow_message_loss = true` with DROP_NEWEST. REJECT remains the default; its full-ring result stays `BUFFER_FULL`.
- A full-ring drop returns `DROPPED_NEWEST` with zero sequence and size. The shared drop counter saturates at `UINT64_MAX`; payload storage, publication sequence, and ACK progress do not change.
- `Channel::stats() const noexcept` returns `ChannelStats { published_messages, dropped_newest }`, with both fields zero-initialized `std::uint64_t` values. Publication totals reflect committed messages under all implemented policies. Errors change neither count. A moved-from handle returns zeros.
- Any mapped handle can observe the counters. They survive close/reopen and publisher handoff until unlink. DROP_NEWEST introduced ABI version 4 without changing physical storage size. BLOCK now requires ABI version 5; incompatible objects must be removed and recreated.
- Statistics are a nontransactional snapshot. A crash after committing a drop count but before returning its result can leave a counted drop that the caller did not observe. The API does not promise transactional exactly-once accounting or durable metrics.
- A dropped incoming event consumes no transport sequence, so it does not create a subscriber delivery gap. Applications that need source-gap detection must carry their own event IDs. Accepted messages retain ACK-before-reuse and restart replay semantics.

Acceptance tests cover opt-in validation, full-ring result, unchanged retained payloads and ACK cursors, progress after ACK, publication/drop totals across observers and publisher handoff, moved-from handles, and error paths that leave counts unchanged. Linux CI passed normal and ASan/UBSan configurations, including 20 repeated broadcast startup runs and external package consumption. Saturation at UINT64_MAX was reviewed, not reached through runtime calls. See the linked verification run in README.md.

## BLOCK milestone contract

- `publish(std::span<const std::byte>, std::stop_token stop = {}) noexcept` provides the waiting call. BLOCK `try_publish()` remains immediate and returns `BUFFER_FULL` on saturation. Other immediate errors return without waiting.
- A configured timeout uses elapsed monotonic time. No timeout permits indefinite waiting until space or cancellation. Timeout zero allows the first attempt, returning `TIMEOUT` if full. A token stopped at entry returns `CANCELLED` before publishing; after full, cancellation and deadline are checked before subsequent attempts. Committed success wins over a later cancellation request.
- `TIMEOUT`, `CANCELLED`, and `WAIT_ERROR` commit no message and change neither publication nor drop totals. `WAIT_ERROR` reports an unexpected waiting-system failure. The caller keeps its payload alive and unchanged while waiting.
- Process-shared futex waits request at most 10 milliseconds per sleep. Successful BLOCK ACK updates progress and notification state and calls futex wake. Recheck capacity after expected-value changes, signal interruptions, spurious wakes and wait expiry. Periodic checks cover cancellation and progress committed before a peer dies without notifying; they never reclaim unacknowledged backlog.
- REJECT and DROP_NEWEST hot paths remain unchanged and syscall-free. Polling performs no dynamic allocation or mutex locking; BLOCK ACK includes a syscall. Bounded polling attempts do not imply a bounded blocking call or hard real-time response deadline.
- ABI version 5 grows the shared control area from 128 to 192 bytes for notification state. Existing objects require explicit removal and recreation. No subscriber removal or live policy changes are introduced.

Native GCC Debug, GCC ASan/UBSan, and Clang Release validation passed, including 20 repetitions of BLOCK and broadcast checks plus installed-package consumption. Tests exercise immediate success/full behavior, zero and finite timeouts, pre-cancellation and cancellation while waiting, wakeup after ACK in another process, unchanged counters on unsuccessful waits, and repeated capacity/wait races. Dedicated crash-transition injection remains a later hardening task; do not describe periodic rechecks as proof of exhaustive crash recovery. SPIN_WAIT and HYBRID have separate contracts below.

## SPIN_WAIT milestone contract

- The public API is unchanged: `publish(payload, stop = {})` applies SPIN_WAIT while `try_publish()` remains an immediate attempt returning `BUFFER_FULL` on saturation. The loop uses the x86 pause hint, with no futex wait, sleep, scheduler yield, mutex, or dynamic allocation in polling. ACK remains syscall-free.
- Timeout and cancellation ordering match BLOCK. Pre-cancellation prevents publication; timeout zero permits the initial attempt. Before each retry, check cancellation and elapsed monotonic time. Committed success wins over a later cancellation request. Ordinary errors return immediately; timeout/cancellation do not consume sequence numbers or change counters.
- All accepted backlog remains protected until ACK. SPIN_WAIT drops no messages and respects the slowest registered subscriber, including offline identities. `std::nullopt` timeout permits unbounded busy polling until progress or cancellation.
- `spin_duration` remains HYBRID-only and must be zero for SPIN_WAIT. There is no automatic transition to sleeping, automatic affinity, or dedicated-core reservation. CPU capacity must be budgeted by the application; timing and cancellation are not hard scheduling guarantees.
- ABI remains version 5 with unchanged shared storage. Existing ABI-5 objects need no migration for this implementation. Policy support is distinct from layout compatibility: older binaries can reject SPIN_WAIT operations or subscriber setup. Live policy changes remain unsupported.

Native GCC Debug, GCC ASan/UBSan, and Clang Release checks passed. Tests cover immediate success/full/error results, timeout zero and finite timeout, pre-cancellation and cancellation during polling, slowest-reader gating, cross-process ACK progress, retained payloads, sequence continuity, and unchanged statistics on unsuccessful waits. No measured latency or CPU advantage is claimed.

## HYBRID milestone contract

- `try_publish()` remains immediate. `publish()` uses `_mm_pause()` for `spin_duration`, then the process-shared futex path. A zero duration starts with waiting. Timeout covers both phases; cancellation and commit precedence match BLOCK.
- ACK release-stores progress and notifies the futex event. Periodic bounded waits recheck capacity after wakeups and cover ACK progress committed just before a peer exits. Accepted backlog remains protected until ACK.
- ABI remains version 5; no new shared state is required. Polling has no dynamic allocation or mutex lock. HYBRID ACK performs a futex wake.
- Tests cover spin-to-wait ACK wakeup, zero-duration behavior, immediate attempts, cancellation after the spin phase, and a timeout shorter than the spin duration. [Linux CI](https://github.com/PranavBalaji122/SwiftRing/actions/runs/49082927739) passed the GCC Debug, GCC Debug with ASan/UBSan, and Clang Release matrix, including repeated concurrency checks and external package consumption. No performance advantage or exhaustive crash recovery is claimed.

## Open before the relevant implementation stage

- Subscriber removal workflow remains open. New IDs start at the next publication during an enforced publisher pause; existing IDs resume their ACK cursor. Zero registered subscribers returns NO_SUBSCRIBER.
- Concrete message schema, subscriber limits, native benchmark hardware and numeric targets.
- Exact reservation state machine, publisher restart protocol and sequence rollover handling.

Canonical planning brief: https://chatgpt.com/space/page_53f22677bf888191b2c1297afdead647
