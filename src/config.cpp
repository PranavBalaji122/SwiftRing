#include <swiftring/config.hpp>
#include <bit>
#include <limits>

namespace swiftring {
ConfigError validate(const ChannelConfig& c) noexcept {
    if (c.capacity < 2 || !std::has_single_bit(c.capacity)) return ConfigError::INVALID_CAPACITY;
    if (c.max_payload_bytes == 0) return ConfigError::INVALID_PAYLOAD_SIZE;
    if (c.max_subscribers == 0) return ConfigError::INVALID_SUBSCRIBER_COUNT;
    if (c.capacity > std::numeric_limits<std::size_t>::max() / c.max_payload_bytes)
        return ConfigError::SIZE_OVERFLOW;
    const auto& b = c.backpressure;
    bool waits = false;
    switch (b.policy) {
    case BackpressurePolicy::REJECT: break;
    case BackpressurePolicy::DROP_NEWEST:
    case BackpressurePolicy::OVERWRITE_OLDEST:
        if (!b.allow_message_loss) return ConfigError::LOSS_NOT_ENABLED;
        break;
    case BackpressurePolicy::BLOCK:
    case BackpressurePolicy::SPIN_WAIT:
    case BackpressurePolicy::HYBRID: waits = true; break;
    default: return ConfigError::INVALID_POLICY;
    }
    if (b.timeout && b.timeout->count() < 0) return ConfigError::INVALID_TIMEOUT;
    if (b.spin_duration.count() < 0) return ConfigError::INVALID_SPIN_DURATION;
    if ((!waits && b.timeout) ||
        (b.policy != BackpressurePolicy::HYBRID && b.spin_duration.count() != 0))
        return ConfigError::UNUSED_WAIT_OPTION;
    return ConfigError::NONE;
}
} // namespace swiftring
