# SwiftRing implementation plan

## Agreed direction

C++20 library, Linux x86-64, one publisher and multiple subscribers. Subscribers join before publication or during enforced publisher quiescence. REJECT is the default; implement it first. No dynamic allocation or mutex locks on polling paths; bounded O(1) attempts for fixed-size messages in SPSC. Broadcast may scan subscriber cursors.

## Milestones

1. Foundation: CMake package, configuration API, validation, external consumer, Linux CI.
2. Lifecycle (mapping, validation, lifetime locks and publisher ownership implemented; stable subscriber identities implemented): versioned shared mappings, readiness, exclusive roles, stable subscriber identities, safe cleanup and checked layout sizing.
3. REJECT SPSC (implemented; deterministic crash-transition injection pending): complete-message publication, copy-out receive, explicit ACK, full/empty results, wraparound and subprocess tests.
4. REJECT broadcast and restart (implemented; exhaustive fault injection pending): per-subscriber cursors, slowest-reader retention, deterministic crash tests.
5. DROP_NEWEST: explicit incoming-loss result and counters, without mutating backlog.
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
| DROP_NEWEST | Report incoming drop | Accepted backlog retained |
| OVERWRITE_OLDEST | Safely evict or return READER_BUSY | Evicted messages lost; report gaps |
| HYBRID | Spin for a duration, then sleep | ACK before reuse |

Keep storage, retention and waiting layers separate. Select policy at creation, validate attachments, and do not switch retention modes live. Ordinary concurrent payload copying and overwrite is unsafe even with a sequence check afterward. Use short read reservations and exclusive replacement; abandoned reservations require verified ownership recovery, not timeout-based reclamation.

Receiving is separate from ACK. Restart can replay unacknowledged retained messages; application effects may repeat. Shared memory is not durable across reboot, unlink or power loss. Publisher retry can also duplicate application events. Loss policies explicitly weaken delivery guarantees.

## Open before the relevant implementation stage

- Subscriber removal workflow remains open. New IDs start at the next publication during an enforced publisher pause; existing IDs resume their ACK cursor. Zero registered subscribers returns NO_SUBSCRIBER.
- Concrete message schema, subscriber limits, native benchmark hardware and numeric targets.
- Exact reservation state machine, publisher restart protocol and sequence rollover handling.

Canonical planning brief: https://chatgpt.com/space/page_53f22677bf888191b2c1297afdead647
