# SwiftRing

A C++20 shared-memory broadcast library targeting Linux x86-64.

**Status: REJECT SPSC messaging implemented.** Channels configured with `max_subscribers = 1` support publication, copy-out receive, explicit ACK and retained-message replay. Broadcast, named subscriber identities, waiting/loss policies and comprehensive fault recovery remain pending. No performance claims are made.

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

Names contain 1–200 ASCII letters, digits, underscores or hyphens. Objects use the `/swiftring_` prefix and mode 0600. Setup failures throw exceptions; OS failures use `std::system_error`. Existing names are never truncated. Incomplete or incompatible objects are rejected and require explicit removal. Inspection is available through `config()` and `mapped_bytes()`; there is no CLI yet.

Linux OFD byte-range locks coordinate initialization, lifetime and publisher ownership. Removal requires all handles to close. Publisher ownership survives a crash if another process still holds an inherited descriptor: forked children must close inherited handles or exec before independently opening a channel. Handles are move-only and not intended for concurrent method calls. Do not unlink, truncate or modify objects outside this API while in use; this is a cooperative single-user primitive, not a security boundary.

The mapped header is immutable after creation. ABI version 2 adds atomic publication and ACK cursors; older objects are rejected and must be explicitly removed and recreated. Creation can leave an incomplete object on failure. Sparse payload storage does not guarantee future memory availability: exhausting `/dev/shm` while writing mapped pages can fail at runtime. Message recovery and hard resource-reservation guarantees are future work.

Lifecycle references: [Linux shared-memory objects](https://man7.org/linux/man-pages/man3/shm_open.3.html) and [OFD locks](https://man7.org/linux/man-pages/man2/F_OFD_SETLK.2const.html).

## REJECT messaging milestone

Set `config.max_subscribers = 1` before creation. The default configuration still reserves eight subscribers for the planned broadcast API; messaging explicitly rejects that configuration until broadcast is implemented.

```cpp
swiftring::ChannelConfig config;
config.max_subscribers = 1;
auto publisher = swiftring::Channel::create("example", config);
publisher.claim_publisher();
// Usually in a separate process:
auto reader = swiftring::Channel::open("example");
reader.claim_subscriber();
std::array<std::byte, 16> message{};
auto sent = publisher.try_publish(message);
auto received = reader.try_receive(message);
if (received.status == swiftring::MessageStatus::MESSAGE) {
    // Process the copied bytes before acknowledging.
    auto ack = reader.acknowledge(received.sequence);
    (void)ack;
}
(void)sent;
```

Include `<array>` as well as `<swiftring/channel.hpp>`. Close all handles before unlinking the channel.

- Publish before initial registration returns `NO_SUBSCRIBER` without advancing sequence. The sole subscriber identity persists after close or crash; reconnect resumes its ACK cursor.
- `BUFFER_FULL` leaves retained messages and sequence unchanged. Oversized payloads return `PAYLOAD_TOO_LARGE`.
- Receive returns the oldest unacknowledged message. Repeated receive returns that same message until ACK. An undersized destination returns its required size without authorizing a new ACK.
- ACK accepts only the sequence successfully received by that handle. Duplicate, skipped, or zero ACKs fail. ACK state transfers with a moved handle.
- Empty messages are valid. Sequence exhaustion returns `SEQUENCE_EXHAUSTED`; the channel must be drained and recreated rather than wrapping sequence identity.
- Non-REJECT or multi-subscriber publication returns `UNSUPPORTED`. Subscriber claims reject these configurations at setup.
- Polling operations perform no allocation, mutex locking, or syscalls and use bounded work for fixed payload sizes. A handle is single-thread-owned. After fork, close inherited handles or exec; do not use inherited endpoint roles.

### Ordering and restart contract

The publisher copies size and payload before a release-store to the publication cursor. The subscriber acquire-loads that cursor before copying. The subscriber release-stores ACK after the copy and application processing; the publisher acquire-loads ACK before reusing storage. Unacknowledged payloads cannot be overwritten on this path.

Only one process can own each role. A writer dying before publication leaves its partial slot invisible and replaceable by the next publisher. A committed message remains visible. A subscriber reconnecting before ACK replays the message; after ACK it moves to the next. Application effects and publisher retries can still duplicate events. Dedicated crash-transition injection remains a later hardening task; current tests cover reconnect replay and process ownership death.

These inter-process atomic operations rely on the supported Linux x86-64 compiler/platform contract and lock-free 64-bit atomics, not a universal ISO C++ IPC guarantee. No reboot durability is provided.
