#pragma once
#include <swiftring/config.hpp>
#include <cstddef>
#include <cstdint>
#include <span>
#include <stop_token>
#include <string_view>

namespace swiftring {
// Setup operations throw std::invalid_argument, std::runtime_error, or
// std::system_error. Messaging operations return explicit statuses.
enum class MessageStatus {
    PUBLISHED, MESSAGE, ACKNOWLEDGED, BUFFER_FULL, EMPTY, NO_SUBSCRIBER,
    PAYLOAD_TOO_LARGE, DESTINATION_TOO_SMALL, INVALID_ACK, WRONG_ROLE,
    UNSUPPORTED, SEQUENCE_EXHAUSTED, DROPPED_NEWEST, TIMEOUT, CANCELLED,
    WAIT_ERROR
};
struct MessageResult {
    MessageStatus status;
    std::uint64_t sequence = 0;
    std::size_t size = 0;
};
struct ChannelStats {
    std::uint64_t published_messages = 0;
    std::uint64_t dropped_newest = 0;
};
class Channel {
public:
    static Channel create(std::string_view name, const ChannelConfig& config = {});
    static Channel open(std::string_view name);
    // Requires no live handles. Never truncates or resets an existing object.
    static void unlink(std::string_view name);
    ~Channel();
    Channel(Channel&& other) noexcept;
    Channel& operator=(Channel&& other) noexcept;
    Channel(const Channel&) = delete;
    Channel& operator=(const Channel&) = delete;
    [[nodiscard]] const ChannelConfig& config() const noexcept { return config_; }
    [[nodiscard]] std::size_t mapped_bytes() const noexcept { return bytes_; }
    // Independent shared counter reads, not an atomic snapshot. Drops saturate
    // at UINT64_MAX. A moved-from handle returns zero counters.
    [[nodiscard]] ChannelStats stats() const noexcept;
    // Exclusive across independently opened handles; released when handle closes.
    void claim_publisher();
    // Releases exclusive publisher ownership; publishing then returns WRONG_ROLE.
    void pause_publisher();
    // New IDs require a paused publisher and start at the next publication.
    // Existing IDs reconnect at their retained ACK cursor, even during publishing.
    void claim_subscriber(std::string_view id = "default");
    // Applies the configured policy. BLOCK sleeps; SPIN_WAIT busy-polls with
    // CPU pause hints; HYBRID spins for spin_duration then sleeps. All wait
    // policies support timeout and cooperative cancellation.
    // try_publish always makes one immediate attempt.
    [[nodiscard]] MessageResult publish(std::span<const std::byte> payload,
                                        std::stop_token stop = {}) noexcept;
    [[nodiscard]] MessageResult try_publish(std::span<const std::byte> payload) noexcept;
    [[nodiscard]] MessageResult try_receive(std::span<std::byte> destination) noexcept;
    [[nodiscard]] MessageStatus acknowledge(std::uint64_t sequence) noexcept;
private:
    Channel() = default;
    void close() noexcept;
    int fd_ = -1;
    void* mapping_ = nullptr;
    std::size_t bytes_ = 0;
    ChannelConfig config_{};
    bool publisher_ = false;
    bool subscriber_ = false;
    std::size_t subscriber_index_ = 0;
    std::uint64_t pending_ack_ = 0;
};
} // namespace swiftring
