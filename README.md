# SwiftRing

A C++20 shared-memory broadcast library targeting Linux x86-64.

**Status: REJECT, DROP_NEWEST, BLOCK, SPIN_WAIT, and HYBRID tested on Linux x86-64.** One publisher sends each accepted message to every registered subscriber. Stable subscriber IDs retain independent ACK progress across reconnects. OVERWRITE_OLDEST, subscriber removal, and comprehensive fault-transition recovery remain pending. No performance claims are made.

## Build

Requires Linux x86-64, a C++20 compiler, and CMake 3.20+.

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Debug
cmake --build build --parallel
ctest --test-dir build --output-on-failure
cmake --install build --prefix "$PWD/install"
cmake -S examples/consumer -B build-consumer -DCMAKE_PREFIX_PATH="$PWD/install"
cmake --build build-consumer --parallel
./build-consumer/consumer
```

Enable ASan/UBSan with `-DSWIFTRING_ENABLE_SANITIZERS=ON`. Native macOS builds are intentionally rejected; Linux x86-64 emulation can check functionality but is not valid native latency evidence.

## Use in another C++ project

```cmake
find_package(SwiftRing 0.1 CONFIG REQUIRED)
target_link_libraries(your_program PRIVATE SwiftRing::SwiftRing)
```

Include `<swiftring/config.hpp>` and call `swiftring::validate(config)`. Validation does not create a channel or imply that a runtime policy is implemented. Channel creation also checks complete layout sizing and alignment arithmetic. Defaults are initial examples, not stable ABI commitments.

See [the build plan](docs/PLAN.md) for milestones and delivery semantics.

## Channel lifecycle

```cpp
#include <swiftring/channel.hpp>
{
    auto channel = swiftring::Channel::create("prices");
    channel.claim_publisher();
    auto observer = swiftring::Channel::open("prices");
    auto bytes = observer.mapped_bytes();
    (void)bytes;
} // closes mappings and descriptors; does not delete the named object
swiftring::Channel::unlink("prices");
```

Names contain 1–200 ASCII letters, digits, underscores or hyphens. Objects use the `/swiftring_` prefix and mode 0600. Setup failures throw exceptions; OS failures use `std::system_error`. Existing names are never truncated. Incomplete or incompatible objects are rejected and require explicit removal. Inspection is available through `config()`, `mapped_bytes()`, and `stats()`; there is no CLI yet.

Linux OFD byte-range locks coordinate initialization, lifetime and publisher ownership. Removal requires all handles to close. Publisher ownership survives a crash if another process still holds an inherited descriptor: forked children must close inherited handles or exec before independently opening a channel. Handles are move-only and not intended for concurrent method calls. Do not unlink, truncate or modify objects outside this API while in use; this is a cooperative single-user primitive, not a security boundary.

Layout metadata is immutable after creation. ABI version 5 adds a shared notification word for BLOCK and grows the control area from 128 to 192 bytes; older objects are rejected and must be explicitly removed and recreated. Creation can leave an incomplete object on failure. Sparse payload storage does not guarantee future memory availability: exhausting `/dev/shm` while writing mapped pages can fail at runtime. Comprehensive crash-transition recovery and hard resource-reservation guarantees are future work.

Lifecycle references: [Linux shared-memory objects](https://man7.org/linux/man-pages/man3/shm_open.3.html) and [OFD locks](https://man7.org/linux/man-pages/man2/F_OFD_SETLK.2const.html).

## REJECT broadcast

Register all initial subscriber IDs before claiming the publisher role. The default `max_subscribers` is eight. Each handle owns at most one subscriber ID; use separate handles for separate IDs.

```cpp
#include <array>
#include <swiftring/channel.hpp>

auto publisher = swiftring::Channel::create("example");
auto strategy = swiftring::Channel::open("example");
auto recorder = swiftring::Channel::open("example");
strategy.claim_subscriber("strategy");
recorder.claim_subscriber("recorder");
publisher.claim_publisher();
std::array<std::byte, 16> message{};
auto sent = publisher.try_publish(message);
for (auto* reader : {&strategy, &recorder}) {
    auto received = reader->try_receive(message);
    if (received.status == swiftring::MessageStatus::MESSAGE) {
        // Process the copied bytes before acknowledging.
        auto ack = reader->acknowledge(received.sequence);
        (void)ack;
    }
}
(void)sent;
```

Normally each endpoint runs in a separate process. Close all handles before unlinking the channel. Subscriber IDs are 1–55 non-NUL bytes; they are exact, case-sensitive identifiers. The same ID cannot be claimed by two live independently opened handles. `claim_subscriber()` without an argument uses `"default"` for compatibility with the single-subscriber example.

- Publish with no registered IDs returns `NO_SUBSCRIBER` without advancing sequence.
- Every registered subscriber retains its backlog after close or crash. A fast reader cannot free slots still needed by another registered reader. An offline subscriber can therefore cause `BUFFER_FULL`.
- A previously registered ID can reconnect while publishing continues. Its ACK cursor is never reset by reconnect.
- New IDs require the publisher role to be released: call `pause_publisher()` or close the publisher handle. Admission and publisher-role acquisition exclude each other through setup locks. Restart publication with `claim_publisher()`; another process may claim the publisher role while it is paused.
- Newly admitted IDs start at the next publication, not historical backlog. Existing IDs retain their own earlier progress. Registration slots are bounded by `max_subscribers`; there is no removal API yet.
- `BUFFER_FULL` leaves retained messages and sequence unchanged. Oversized payloads return `PAYLOAD_TOO_LARGE`.
- Receive returns that subscriber's oldest unacknowledged message. Repeated receive returns it again until ACK. An undersized destination reports its required size without authorizing a new ACK.
- ACK accepts only the sequence successfully received by that handle. Duplicate, skipped, or zero ACKs fail. ACK state and subscriber identity transfer with a moved handle.
- Empty messages are valid. Sequence exhaustion returns `SEQUENCE_EXHAUSTED`; drain and recreate instead of wrapping identity.
- REJECT, DROP_NEWEST, BLOCK, SPIN_WAIT, and HYBRID are implemented. Other policies return `UNSUPPORTED` on publication; subscriber claims reject those unimplemented policies at setup.
- Polling operations perform no allocation or mutex locking. REJECT, DROP_NEWEST, and SPIN_WAIT ACK remain syscall-free. BLOCK and HYBRID ACK perform a futex wake. `try_publish()` scans the configured subscriber table: O(max_subscribers), and O(1) when configured for one subscriber and fixed-size payloads. Receive/ACK use only their subscriber's cursor; BLOCK and HYBRID ACK also update the shared notification word.
- A handle is single-thread-owned. After fork, close inherited handles or exec; do not use inherited endpoint roles.

### Ordering and restart contract

The publisher copies size and payload before a release-store to the publication cursor. The subscriber acquire-loads that cursor before copying. Each subscriber release-stores ACK after the copy and application processing; the publisher acquire-loads all registered ACK cursors and uses the minimum before reusing storage. Unacknowledged payloads cannot be overwritten on this path.

Only one process can own each role. A writer dying before publication leaves its partial slot invisible and replaceable by the next publisher. A committed message remains visible. A subscriber reconnecting before ACK replays the message; after ACK it moves to the next. Application effects and publisher retries can still duplicate events. Dedicated crash-transition injection remains a later hardening task; current tests include a subscriber killed after receive but before ACK, retained backlog replay, publisher ownership death, and a three-reader subprocess stress run.

These inter-process atomic operations rely on the supported Linux x86-64 compiler/platform contract and lock-free 32-bit and 64-bit atomics, not a universal ISO C++ IPC guarantee. No reboot durability is provided.

### Registration safety

Registration writes the ID and initial ACK before release-storing the registered flag. Publication checks that flag with acquire semantics. IDs remain immutable after registration; incomplete registration may be retried once its owning process exits. The publisher role cannot coexist with new registration, so a subscriber cannot be admitted halfway through publication. Reader role locks are separate from roster and publisher locks, allowing existing IDs to reconnect without changing membership.

## DROP_NEWEST and shared statistics

Choose DROP_NEWEST when keeping accepted backlog matters more than accepting every incoming message. Set both `policy = BackpressurePolicy::DROP_NEWEST` and `allow_message_loss = true` when creating the channel. Attachments use that stored configuration; retention modes cannot be switched live. REJECT remains the default and still returns `BUFFER_FULL` without dropping or counting an incoming message.

When the ring is full, DROP_NEWEST returns `MessageStatus::DROPPED_NEWEST` with `sequence == 0` and `size == 0`. It increments the shared `dropped_newest` counter, which saturates at `UINT64_MAX`. Existing payloads, publication sequence, and all subscriber ACK cursors remain unchanged. Errors such as `NO_SUBSCRIBER`, `PAYLOAD_TOO_LARGE`, and `WRONG_ROLE` count as neither drops nor publications.

This example deliberately fills a two-slot ring before receiving. In an application, the endpoints normally run in separate processes, and the publisher handles `DROPPED_NEWEST` explicitly.

```cpp
#include <array>
#include <iostream>
#include <swiftring/channel.hpp>

int main() {
    {
        swiftring::ChannelConfig config;
        config.capacity = 2;
        config.backpressure.policy = swiftring::BackpressurePolicy::DROP_NEWEST;
        config.backpressure.allow_message_loss = true;
        auto publisher = swiftring::Channel::create("drop_example", config);
        auto subscriber = swiftring::Channel::open("drop_example");
        subscriber.claim_subscriber("recorder");
        publisher.claim_publisher();

        std::array<std::byte, 16> payload{};
        for (int attempt = 0; attempt < 3; ++attempt) {
            auto result = publisher.try_publish(payload);
            if (result.status == swiftring::MessageStatus::DROPPED_NEWEST) {
                std::cout << "Incoming message dropped\n";
            } else if (result.status != swiftring::MessageStatus::PUBLISHED) {
                // Handle this error separately; it is not an incoming drop.
                std::cerr << "Publication failed\n";
                break;
            }
        }

        auto totals = subscriber.stats(); // Any mapped handle can inspect totals.
        std::cout << totals.published_messages << " published, "
                  << totals.dropped_newest << " dropped\n"; // 2 published, 1 dropped
        for (;;) {
            auto received = subscriber.try_receive(payload);
            if (received.status != swiftring::MessageStatus::MESSAGE) break;
            // Process this accepted message before acknowledging it.
            auto ack = subscriber.acknowledge(received.sequence);
            if (ack != swiftring::MessageStatus::ACKNOWLEDGED) break;
        }
    }
    swiftring::Channel::unlink("drop_example"); // All handles have closed.
}
```

`Channel::stats() const noexcept` returns `ChannelStats`, containing `std::uint64_t published_messages` and `std::uint64_t dropped_newest`, both initialized to zero. The published count tracks committed publications for all implemented policies. Statistics are observed in shared memory and survive closing/reopening handles and publisher handoff until the object is unlinked. A moved-from handle returns zero for both fields.

The two fields form a nontransactional snapshot: concurrent activity can advance one between the reads. A committed drop count can also survive a publisher crash before the caller receives `DROPPED_NEWEST`. These metrics are neither exactly-once accounting of caller-observed results nor durable records across reboot or power loss.

An incoming drop consumes no publication sequence. Subscribers therefore see consecutive transport sequences for accepted messages, not a delivery gap for the rejected incoming event. Include application event IDs in payloads when consumers need to identify missing source events. ACK-before-reuse and restart replay continue to protect accepted backlog under DROP_NEWEST.

### DROP_NEWEST verification

[Linux CI for the integration candidate](https://github.com/PranavBalaji122/SwiftRing/actions/runs/48200202712) passed all five test suites, 20 repeated broadcast startup runs, and the installed-package example both with and without ASan/UBSan. Coverage includes retained backlog, sequence continuity, errors versus drops, zero-length messages, repeated wraparound, observer statistics, publisher handoff, and subscriber death before ACK. The UINT64_MAX saturation guard was reviewed, not exercised by making an impractical number of public API calls. These are correctness checks, not performance benchmarks.

## BLOCK publication

Select `BackpressurePolicy::BLOCK` at channel creation to wait for the slowest registered subscriber to free space. `try_publish()` remains an immediate attempt and returns `BUFFER_FULL` when full. Use `publish(std::span<const std::byte>, std::stop_token stop = {}) noexcept` to wait. BLOCK preserves accepted backlog and never counts an incoming drop.

Set `config.backpressure.timeout` to an optional `std::chrono::nanoseconds` duration. No timeout (`std::nullopt`) allows waiting until capacity becomes available or cancellation is requested. A zero timeout still permits the first publication attempt; a full ring then returns `TIMEOUT`. Errors such as `WRONG_ROLE`, `PAYLOAD_TOO_LARGE`, and `NO_SUBSCRIBER` return without waiting.

```cpp
#include <array>
#include <chrono>
#include <iostream>
#include <stop_token>
#include <swiftring/channel.hpp>

int main() {
    {
        swiftring::ChannelConfig config;
        config.capacity = 2;
        config.backpressure.policy = swiftring::BackpressurePolicy::BLOCK;
        config.backpressure.timeout = std::chrono::milliseconds{50};
        auto publisher = swiftring::Channel::create("block_example", config);
        auto subscriber = swiftring::Channel::open("block_example");
        subscriber.claim_subscriber("recorder");
        publisher.claim_publisher();

        std::array<std::byte, 16> payload{};
        for (int attempt = 0; attempt < 3; ++attempt) {
            auto result = publisher.publish(payload);
            if (result.status == swiftring::MessageStatus::TIMEOUT) {
                // This example leaves both accepted messages unacknowledged.
                std::cout << "Timed out waiting for subscriber ACK\n";
            } else if (result.status != swiftring::MessageStatus::PUBLISHED) {
                std::cerr << "Publication failed\n";
                break;
            }
        }

        std::stop_source stop;
        stop.request_stop();
        auto cancelled = publisher.publish(payload, stop.get_token());
        if (cancelled.status == swiftring::MessageStatus::CANCELLED)
            std::cout << "Cancelled before publication\n";
    }
    swiftring::Channel::unlink("block_example");
}
```

A token already stopped at entry returns `CANCELLED` before publishing. After a full result, the implementation checks cancellation and elapsed monotonic time before subsequent attempts. A publication already committed returns `PUBLISHED` even if cancellation arrives afterward. `TIMEOUT`, `CANCELLED`, and `WAIT_ERROR` indicate no publication by that call; they leave publication/drop totals unchanged. `WAIT_ERROR` reports an unexpected waiting-system failure. Keep payload bytes alive and unchanged throughout `publish()`, and continue to use each handle from only one thread. A different thread may request stop through its own stop-source handle.

BLOCK uses process-shared futex waits with requested sleep intervals of at most 10 milliseconds. Successful ACK stores progress, updates the notification word, and calls futex wake. Periodic rechecks notice cancellation and ACK progress even if a subscriber dies after committing ACK but before notifying the publisher. They do not discard the backlog of a subscriber that died before ACK. The interval and configured timeout are not hard real-time response guarantees: scheduling can delay the process.

The kernel atomically checks the futex word against the expected value before sleeping. SwiftRing rechecks its capacity predicate after wakes, expected-value changes (`EAGAIN`), signal interruptions (`EINTR`), and periodic wait expiry; a wake alone does not prove space is available. See [Linux FUTEX_WAIT semantics](https://man7.org/linux/man-pages/man2/FUTEX_WAIT.2const.html). The periodic recovery mechanism does not constitute comprehensive crash-transition fault-injection coverage.

BLOCK native tests passed in GCC Debug, GCC ASan/UBSan, and Clang Release. Subscriber removal and live configuration changes are not implemented; a retained offline subscriber can keep the ring full until it reconnects and ACKs. HYBRID uses the same ACK notification and timeout path after its configured spin phase.

### BLOCK verification

[Integration CI](https://github.com/PranavBalaji122/SwiftRing/actions/runs/48414136550) passed all six suites and external package consumption under GCC Debug, GCC ASan/UBSan, and Clang Release. Each configuration also passed 20 repetitions of both broadcast and BLOCK tests. Tests cover immediate results, zero/finite timeouts, pre-cancellation and in-flight cancellation, retained payloads, slowest-reader gating, cross-process ACK progress, and signal exposure during waits.

Independent implementation and test reviews found no blocking issues. Deterministic injection at the check-to-sleep and ACK-before-notification transitions, forced WAIT_ERROR, event rollover, and maximum-duration timeout execution remain future hardening tests. Signal exposure does not prove that every run interrupted the exact futex syscall. These checks are not latency benchmarks or proof of exhaustive crash recovery.

## SPIN_WAIT publication

Select `BackpressurePolicy::SPIN_WAIT` to keep checking capacity while a ring is full. `try_publish()` still returns `BUFFER_FULL` immediately. `publish(payload, stop)` retries with the x86 pause instruction between attempts; it does not use futex waits, sleep, or yield to the scheduler. Polling takes no mutex and allocates no memory. SPIN_WAIT ACK remains syscall-free and does not issue BLOCK notifications.

Use the BLOCK example above with this configuration to try the same timeout and cancellation behavior with busy polling:

```cpp
swiftring::ChannelConfig config;
config.capacity = 2;
config.backpressure.policy = swiftring::BackpressurePolicy::SPIN_WAIT;
config.backpressure.timeout = std::chrono::milliseconds{50};
// Leave spin_duration at zero: it is reserved for HYBRID.
```

SPIN_WAIT uses the same timeout and cancellation precedence as BLOCK. A token already stopped at entry returns `CANCELLED` before publication. Timeout zero permits one initial attempt, then returns `TIMEOUT` if full. Subsequent attempts check cancellation and elapsed monotonic time first; committed publication returns `PUBLISHED` even if cancellation arrives afterward. An unsuccessful wait consumes no message sequence, changes neither statistics counter, and leaves accepted backlog protected by ACK-before-reuse. Ordinary errors return without spinning.

With `timeout = std::nullopt`, a full ring causes unbounded busy polling until space becomes available or cancellation is requested. This mode suits callers that can dedicate CPU capacity to waiting; SwiftRing does not pin threads or reserve a core. A slow or offline subscriber can keep the publisher spinning, and CPU contention can delay both endpoints. Configure a timeout or supply a cancellable token when that must stop. Neither timeout nor cancellation promises a hard scheduling deadline, and no latency advantage has yet been measured.

`spin_duration` is HYBRID-only and must remain zero for SPIN_WAIT. SPIN_WAIT never changes from spinning to sleeping. The shared layout stays at ABI version 5; this policy adds no storage migration. An older binary that lacks SPIN_WAIT support may still reject its messaging operations or subscriber claim despite understanding the layout. Use binaries that support the configured policy at both endpoints.

### SPIN_WAIT verification

[Linux CI](https://github.com/PranavBalaji122/SwiftRing/actions/runs/48589928472) passed under GCC Debug, GCC ASan/UBSan, and Clang Release. Tests cover immediate attempts, zero/finite timeouts, cancellation, slowest-reader retention, cross-process ACK progress, sequence continuity, and unchanged counters on unsuccessful waits. Performance benchmarks and comprehensive crash-transition coverage remain future work.

## HYBRID publication

Select `BackpressurePolicy::HYBRID` to busy-spin with the x86 pause hint for `spin_duration`, then wait on the shared futex notification used by BLOCK. A zero spin duration starts in the waiting phase. `try_publish()` remains a single immediate attempt. The overall optional timeout includes both phases; stop-token cancellation and ACK-before-reuse match BLOCK and SPIN_WAIT. ACK progress is release-stored before the notification, and bounded futex rechecks cover missed notifications and peers that exit after committing an ACK.

```cpp
swiftring::ChannelConfig config;
config.backpressure.policy = swiftring::BackpressurePolicy::HYBRID;
config.backpressure.spin_duration = std::chrono::microseconds{20};
config.backpressure.timeout = std::chrono::milliseconds{5};
```

HYBRID does not discard accepted messages or bypass the slowest subscriber. It trades CPU use during the initial spin interval for fewer sleep/wakeup transitions when capacity is released quickly. It does not guarantee a latency advantage or hard timeout. HYBRID ACK performs a futex wake; polling allocates no memory and takes no mutex. ABI remains version 5.

### HYBRID verification

Tests exercise spin-to-wait ACK wakeup, zero-duration behavior, immediate `try_publish()`, cancellation after the spin phase, and an overall deadline shorter than the spin duration. [Linux CI](https://github.com/PranavBalaji122/SwiftRing/actions/runs/49082927739) passed GCC Debug, GCC Debug with ASan/UBSan, and Clang Release, including 20 repeat runs of HYBRID and the other wait-policy checks and installed-package consumption. Performance benchmarks and exhaustive crash-transition injection remain future work.
