# SwiftRing implementation plan

## Agreed direction

C++20 library, Linux x86-64, one publisher and multiple subscribers. Subscribers join before publication or during enforced publisher quiescence. REJECT is the default; implement it first. No dynamic allocation or mutex locks on polling paths; bounded O(1) attempts for fixed-size messages in SPSC. Broadcast may scan subscriber cursors.

## Milestones

1. Foundation: CMake package, configuration API, validation, external consumer, Linux CI.
2. Lifecycle (mapping, validation, lifetime locks and publisher ownership implemented; stable subscriber identities implemented): versioned shared mappings, readiness, exclusive roles, stable subscriber identities, safe cleanup and checked layout sizing.
3. REJECT SPSC (implemented; deterministic crash-transition injection pending): complete-message publication, copy-out receive, explicit ACK, full/empty results, wraparound and subprocess tests.
4. REJECT broadcast and restart (implemented; exhaustive fault injection pending): per-subscriber cursors, slowest-reader retention, deterministic crash tests.
5. DROP_NEWEST (implemented; Linux CI passed): explicit incoming-loss opt-in, `DROPPED_NEWEST` result, and shared publication/drop statistics, without mutating accepted backlog. Reconnect, publisher handoff, rejected/error calls, and retained-message replay passed Linux tests. Counter saturation was reviewed without an exhaustive runtime saturation test.
6. BLOCK, SPIN_WAIT, HYBRID: deadlines, cancellation, shared futex notifications and missed-wakeup/crash rechecks.
7. OVERWRITE_OLDEST: reservation/generation protocol, explicit loss opt-in, gap detection, stale-ACK rejection. Return READER_BUSY without eviction or publication if a reader is copying the target slot. Prove safety before implementation.
8. Policy test matrix: unit tests, subprocess tests, deterministic fault injection, randomized sequence/checksum stress, allocation audits.
9. Native benchmarks: per-policy attempted/accepted/delivered/lost rates, p50/p99/p99.9 latency, throughput, CPU, fanout and saturation. Separate publish-call, delivery, and all-ACK timing. Preserve raw repeated results and host details.
10. Integration examples and operations guide.

## Policy semantics

| Policy | Full ring | Retention |
| --- | --- | --- |
| REJECT | BUFFER_FULL immediately | Existing messages retained |
| BLOCK | Sleep until space or optional timeout | ACK before reuse |
| SPIN_WAIT | Poll until space, deadline or cancellation | ACK before reuse |
| DROP_NEWEST | Return DROPPED_NEWEST and count the incoming drop | Accepted backlog and ACK cursors retained |
| OVERWRITE_OLDEST | Safely evict or return READER_BUSY | Evicted messages lost; report gaps |
| HYBRID | Spin for a duration, then sleep | ACK before reuse |

Keep storage, retention and waiting layers separate. Select policy at creation, validate attachments, and do not switch retention modes live. Ordinary concurrent payload copying and overwrite is unsafe even with a sequence check afterward. Use short read reservations and exclusive replacement; abandoned reservations require verified ownership recovery, not timeout-based reclamation.

Receiving is separate from ACK. Restart can replay unacknowledged retained messages; application effects may repeat. Shared memory is not durable across reboot, unlink or power loss. Publisher retry can also duplicate application events. Loss policies explicitly weaken delivery guarantees.

## DROP_NEWEST milestone contract

- Creation requires `allow_message_loss = true` with DROP_NEWEST. REJECT remains the default; its full-ring result stays `BUFFER_FULL`.
- A full-ring drop returns `DROPPED_NEWEST` with zero sequence and size. The shared drop counter saturates at `UINT64_MAX`; payload storage, publication sequence, and ACK progress do not change.
- `Channel::stats() const noexcept` returns `ChannelStats { published_messages, dropped_newest }`, with both fields zero-initialized `std::uint64_t` values. Publication totals reflect committed messages under REJECT and DROP_NEWEST. Errors change neither count. A moved-from handle returns zeros.
- Any mapped handle can observe the counters. They survive close/reopen and publisher handoff until unlink. ABI version 4 replaces version 3 despite unchanged physical storage size; incompatible objects must be removed and recreated.
- Statistics are a nontransactional snapshot. A crash after committing a drop count but before returning its result can leave a counted drop that the caller did not observe. The API does not promise transactional exactly-once accounting or durable metrics.
- A dropped incoming event consumes no transport sequence, so it does not create a subscriber delivery gap. Applications that need source-gap detection must carry their own event IDs. Accepted messages retain ACK-before-reuse and restart replay semantics.

Acceptance tests cover opt-in validation, full-ring result, unchanged retained payloads and ACK cursors, progress after ACK, publication/drop totals across observers and publisher handoff, moved-from handles, and error paths that leave counts unchanged. Linux CI passed normal and ASan/UBSan configurations, including 20 repeated broadcast startup runs and external package consumption. Saturation at UINT64_MAX was reviewed, not reached through runtime calls. See the linked verification run in README.md.

## Open before the relevant implementation stage

- Subscriber removal workflow remains open. New IDs start at the next publication during an enforced publisher pause; existing IDs resume their ACK cursor. Zero registered subscribers returns NO_SUBSCRIBER.
- Concrete message schema, subscriber limits, native benchmark hardware and numeric targets.
- Exact reservation state machine, publisher restart protocol and sequence rollover handling.

Canonical planning brief: https://chatgpt.com/space/page_53f22677bf888191b2c1297afdead647
