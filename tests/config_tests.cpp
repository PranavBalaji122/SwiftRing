#include <swiftring/config.hpp>
#include <iostream>
#include <limits>
using namespace swiftring;
int main() {
    int failures = 0;
    auto check = [&](ChannelConfig c, ConfigError expected) {
        if (validate(c) != expected) { ++failures; std::cerr << "Unexpected validation result\n"; }
    };
    ChannelConfig c;
    check(c, ConfigError::NONE);
    for (auto capacity : {std::size_t{0}, std::size_t{1}, std::size_t{3}}) {
        c = {}; c.capacity = capacity; check(c, ConfigError::INVALID_CAPACITY);
    }
    c = {}; c.max_payload_bytes = 0; check(c, ConfigError::INVALID_PAYLOAD_SIZE);
    c = {}; c.max_subscribers = 0; check(c, ConfigError::INVALID_SUBSCRIBER_COUNT);
    c = {}; c.max_payload_bytes = std::numeric_limits<std::size_t>::max(); check(c, ConfigError::SIZE_OVERFLOW);
    for (auto policy : {BackpressurePolicy::DROP_NEWEST, BackpressurePolicy::OVERWRITE_OLDEST}) {
        c = {}; c.backpressure.policy = policy; check(c, ConfigError::LOSS_NOT_ENABLED);
        c.backpressure.allow_message_loss = true; check(c, ConfigError::NONE);
    }
    for (auto policy : {BackpressurePolicy::BLOCK, BackpressurePolicy::SPIN_WAIT, BackpressurePolicy::HYBRID}) {
        c = {}; c.backpressure.policy = policy;
        c.backpressure.timeout = std::chrono::nanoseconds{0}; check(c, ConfigError::NONE);
        c.backpressure.timeout = std::chrono::nanoseconds{-1}; check(c, ConfigError::INVALID_TIMEOUT);
    }
    c = {}; c.backpressure.timeout = std::chrono::nanoseconds{1}; check(c, ConfigError::UNUSED_WAIT_OPTION);
    c = {}; c.backpressure.spin_duration = std::chrono::nanoseconds{-1}; check(c, ConfigError::INVALID_SPIN_DURATION);
    c = {}; c.backpressure.spin_duration = std::chrono::nanoseconds{1}; check(c, ConfigError::UNUSED_WAIT_OPTION);
    c.backpressure.policy = BackpressurePolicy::HYBRID; check(c, ConfigError::NONE);
    c = {}; c.backpressure.policy = static_cast<BackpressurePolicy>(999); check(c, ConfigError::INVALID_POLICY);
    return failures == 0 ? 0 : 1;
}
