#include <swiftring/channel.hpp>
#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <iostream>
#include <stdexcept>
#include <string>
#include <thread>
#include <sys/mman.h>
#include <unistd.h>

using namespace swiftring;
using namespace std::chrono_literals;
namespace {
void require(bool value, const char* reason) {
    if (!value) throw std::runtime_error(reason);
}
struct Cleanup {
    std::string name;
    explicit Cleanup(const char* suffix) : name("hybrid_" + std::to_string(getpid()) + "_" + suffix) {}
    ~Cleanup() { shm_unlink(("/swiftring_" + name).c_str()); }
};
ChannelConfig configuration(std::chrono::nanoseconds spin, std::optional<std::chrono::nanoseconds> timeout) {
    ChannelConfig config;
    config.capacity = 2;
    config.max_payload_bytes = sizeof(std::uint64_t);
    config.max_subscribers = 1;
    config.backpressure.policy = BackpressurePolicy::HYBRID;
    config.backpressure.spin_duration = spin;
    config.backpressure.timeout = timeout;
    return config;
}
auto payload(const std::uint64_t& value) { return std::as_bytes(std::span{&value, 1}); }
void fill(Channel& publisher) {
    const std::uint64_t value = 1;
    require(publisher.try_publish(payload(value)).status == MessageStatus::PUBLISHED, "first fill failed");
    require(publisher.try_publish(payload(value)).status == MessageStatus::PUBLISHED, "second fill failed");
}
void acknowledge_first(Channel& reader) {
    std::uint64_t value{};
    auto result = reader.try_receive(std::as_writable_bytes(std::span{&value, 1}));
    require(result.status == MessageStatus::MESSAGE && result.sequence == 1 && value == 1, "first message changed");
    require(reader.acknowledge(result.sequence) == MessageStatus::ACKNOWLEDGED, "ACK failed");
}
void spin_then_sleep_wakes_on_ack() {
    Cleanup cleanup("wake");
    auto publisher = Channel::create(cleanup.name, configuration(5ms, 500ms));
    auto reader = Channel::open(cleanup.name);
    reader.claim_subscriber("reader");
    publisher.claim_publisher();
    fill(publisher);
    std::atomic<bool> acknowledged{false};
    std::jthread reader_thread([&] {
        std::this_thread::sleep_for(40ms);
        acknowledge_first(reader);
        acknowledged.store(true, std::memory_order_release);
    });
    const std::uint64_t value = 3;
    const auto result = publisher.publish(payload(value));
    reader_thread.join();
    require(acknowledged.load(std::memory_order_acquire), "reader did not ACK");
    require(result.status == MessageStatus::PUBLISHED && result.sequence == 3, "HYBRID did not resume after ACK");
    require(publisher.stats().published_messages == 3 && publisher.stats().dropped_newest == 0,
            "HYBRID changed statistics unexpectedly");
}
void timeout_and_nonblocking_attempts() {
    Cleanup cleanup("timeout");
    auto publisher = Channel::create(cleanup.name, configuration(100ms, 20ms));
    auto reader = Channel::open(cleanup.name);
    reader.claim_subscriber("reader");
    publisher.claim_publisher();
    fill(publisher);
    const std::uint64_t value = 3;
    require(publisher.try_publish(payload(value)).status == MessageStatus::BUFFER_FULL,
            "try_publish waited instead of returning BUFFER_FULL");
    const auto began = std::chrono::steady_clock::now();
    const auto result = publisher.publish(payload(value));
    const auto elapsed = std::chrono::steady_clock::now() - began;
    require(result.status == MessageStatus::TIMEOUT && result.sequence == 0, "timeout committed or returned the wrong status");
    require(elapsed >= 10ms && elapsed < 5s, "HYBRID timeout did not honor its overall deadline");
    require(publisher.stats().published_messages == 2 && publisher.stats().dropped_newest == 0,
            "timed-out HYBRID publish changed statistics");
}
void zero_spin_uses_block_wait() {
    Cleanup cleanup("zero_spin");
    auto publisher = Channel::create(cleanup.name, configuration(0ns, 500ms));
    auto reader = Channel::open(cleanup.name);
    reader.claim_subscriber("reader");
    publisher.claim_publisher();
    fill(publisher);
    std::jthread reader_thread([&] {
        std::this_thread::sleep_for(20ms);
        acknowledge_first(reader);
    });
    const std::uint64_t value = 3;
    const auto result = publisher.publish(payload(value));
    reader_thread.join();
    require(result.status == MessageStatus::PUBLISHED && result.sequence == 3,
            "zero-duration HYBRID did not use the blocking phase");
}
void cancellation_after_spin_phase() {
    Cleanup cleanup("cancel");
    auto publisher = Channel::create(cleanup.name, configuration(2ms, std::nullopt));
    auto reader = Channel::open(cleanup.name);
    reader.claim_subscriber("reader");
    publisher.claim_publisher();
    fill(publisher);
    const std::uint64_t value = 3;
    MessageResult result{MessageStatus::WAIT_ERROR};
    std::atomic<bool> entered{false};
    std::jthread worker([channel = std::move(publisher), &result, &entered,
                         value = std::uint64_t{3}](std::stop_token stop) mutable {
        entered.store(true, std::memory_order_release);
        result = channel.publish(payload(value), stop);
    });
    const auto entry_deadline = std::chrono::steady_clock::now() + 5s;
    while (!entered.load(std::memory_order_acquire) && std::chrono::steady_clock::now() < entry_deadline)
        std::this_thread::yield();
    std::this_thread::sleep_for(25ms);
    worker.request_stop();
    worker.join();
    require(entered.load(std::memory_order_acquire), "publisher worker did not start");
    require(result.status == MessageStatus::CANCELLED && result.sequence == 0,
            "HYBRID ignored cancellation after its spin phase");
    require(reader.stats().published_messages == 2 && reader.stats().dropped_newest == 0,
            "cancelled HYBRID wait changed statistics");
}
} // namespace
int main() {
    try {
        spin_then_sleep_wakes_on_ack();
        timeout_and_nonblocking_attempts();
        zero_spin_uses_block_wait();
        cancellation_after_spin_phase();
        return 0;
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
