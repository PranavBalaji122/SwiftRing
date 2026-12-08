# SwiftRing

A C++20 shared-memory broadcast library targeting Linux x86-64.

**Status: channel lifecycle implemented; messaging pending.** The library validates configuration, creates and maps named shared-memory channels, validates attachments, claims exclusive publisher ownership, and removes inactive channels. Messaging, subscriber registration, ACKs, message recovery, and runtime backpressure policies are not yet implemented. No performance claims are made.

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

The mapped header is immutable after creation. Subscriber and slot space is reserved but has no messaging state yet; its ABI will change before messaging ships. Creation can leave an incomplete object on failure. Sparse payload storage does not guarantee future memory availability: exhausting `/dev/shm` while writing mapped pages can fail at runtime. Message recovery and hard resource-reservation guarantees are future work.

Lifecycle references: [Linux shared-memory objects](https://man7.org/linux/man-pages/man3/shm_open.3.html) and [OFD locks](https://man7.org/linux/man-pages/man2/F_OFD_SETLK.2const.html).
