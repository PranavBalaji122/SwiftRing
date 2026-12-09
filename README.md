# SwiftRing

A C++20 shared-memory broadcast library targeting Linux x86-64.

**Status: REJECT and DROP_NEWEST broadcast implemented and tested on Linux x86-64.** One publisher sends each accepted message to every registered subscriber. Stable subscriber IDs retain independent ACK progress across reconnects. Waiting policies, OVERWRITE_OLDEST, subscriber removal, and comprehensive fault-transition recovery remain pending. No performance claims are made.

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

Layout metadata is immutable after creation. ABI version 4 adds shared DROP_NEWEST accounting without changing the physical storage size; older objects are rejected and must be explicitly removed and recreated. Creation can leave an incomplete object on failure. Sparse payload storage does not guarantee future memory availability: exhausting `/dev/shm` while writing mapped pages can fail at runtime. Comprehensive crash-transition recovery and hard resource-reservation guarantees are future work.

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
- REJECT and DROP_NEWEST are implemented. Other policies return `UNSUPPORTED` on publication; subscriber claims reject those unimplemented policies at setup.
- Polling operations perform no allocation, mutex locking, or syscalls. Publish scans the configured subscriber table: O(max_subscribers), and O(1) when configured for one subscriber and fixed-size payloads. Receive/ACK use only their subscriber's cursor.
- A handle is single-thread-owned. After fork, close inherited handles or exec; do not use inherited endpoint roles.

### Ordering and restart contract

The publisher copies size and payload before a release-store to the publication cursor. The subscriber acquire-loads that cursor before copying. Each subscriber release-stores ACK after the copy and application processing; the publisher acquire-loads all registered ACK cursors and uses the minimum before reusing storage. Unacknowledged payloads cannot be overwritten on this path.

Only one process can own each role. A writer dying before publication leaves its partial slot invisible and replaceable by the next publisher. A committed message remains visible. A subscriber reconnecting before ACK replays the message; after ACK it moves to the next. Application effects and publisher retries can still duplicate events. Dedicated crash-transition injection remains a later hardening task; current tests include a subscriber killed after receive but before ACK, retained backlog replay, publisher ownership death, and a three-reader subprocess stress run.

These inter-process atomic operations rely on the supported Linux x86-64 compiler/platform contract and lock-free 64-bit atomics, not a universal ISO C++ IPC guarantee. No reboot durability is provided.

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

`Channel::stats() const noexcept` returns `ChannelStats`, containing `std::uint64_t published_messages` and `std::uint64_t dropped_newest`, both initialized to zero. The published count tracks committed publications for both supported policies. Statistics are observed in shared memory and survive closing/reopening handles and publisher handoff until the object is unlinked. A moved-from handle returns zero for both fields.

The two fields form a nontransactional snapshot: concurrent activity can advance one between the reads. A committed drop count can also survive a publisher crash before the caller receives `DROPPED_NEWEST`. These metrics are neither exactly-once accounting of caller-observed results nor durable records across reboot or power loss.

An incoming drop consumes no publication sequence. Subscribers therefore see consecutive transport sequences for accepted messages, not a delivery gap for the rejected incoming event. Include application event IDs in payloads when consumers need to identify missing source events. ACK-before-reuse and restart replay continue to protect accepted backlog under DROP_NEWEST.

### DROP_NEWEST verification

[Linux CI for the integration candidate](https://github.com/PranavBalaji122/SwiftRing/actions/runs/48200202712) passed all five test suites, 20 repeated broadcast startup runs, and the installed-package example both with and without ASan/UBSan. Coverage includes retained backlog, sequence continuity, errors versus drops, zero-length messages, repeated wraparound, observer statistics, publisher handoff, and subscriber death before ACK. The UINT64_MAX saturation guard was reviewed, not exercised by making an impractical number of public API calls. These are correctness checks, not performance benchmarks.
