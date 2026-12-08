#pragma once
#include <chrono>
#include <cstddef>
#include <optional>

namespace swiftring {
enum class BackpressurePolicy {
    REJECT, BLOCK, SPIN_WAIT, DROP_NEWEST, OVERWRITE_OLDEST, HYBRID
};
struct BackpressureConfig {
    BackpressurePolicy policy = BackpressurePolicy::REJECT;
    std::optional<std::chrono::nanoseconds> timeout = std::nullopt;
    std::chrono::nanoseconds spin_duration{0};
    bool allow_message_loss = false;
};
struct ChannelConfig {
    std::size_t capacity = 4096;
    std::size_t max_payload_bytes = 240;
    std::size_t max_subscribers = 8;
    BackpressureConfig backpressure{};
};
enum class ConfigError {
    NONE, INVALID_CAPACITY, INVALID_PAYLOAD_SIZE, INVALID_SUBSCRIBER_COUNT,
    SIZE_OVERFLOW, INVALID_POLICY, LOSS_NOT_ENABLED, INVALID_TIMEOUT,
    INVALID_SPIN_DURATION, UNUSED_WAIT_OPTION
};
// Validates configuration only. No channel or transport is created.
[[nodiscard]] ConfigError validate(const ChannelConfig& config) noexcept;
} // namespace swiftring
