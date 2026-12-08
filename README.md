# SwiftRing

A C++20 shared-memory broadcast library targeting Linux x86-64.

**Status: foundation only.** The library currently validates channel configuration and supports CMake installation/consumption. Shared-memory channels, messaging, ACKs, recovery, and the six runtime policies are planned, not implemented. No performance claims are made.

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

Include `<swiftring/config.hpp>` and call `swiftring::validate(config)`. Validation does not create a channel or imply that a runtime policy is implemented. Current size checks cover payload multiplication; full shared-layout sizing checks belong to the upcoming lifecycle implementation. Defaults are initial examples, not stable ABI commitments.

See [the build plan](docs/PLAN.md) for milestones and delivery semantics.
