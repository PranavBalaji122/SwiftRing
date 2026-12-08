#pragma once
#include <swiftring/config.hpp>
#include <cstddef>
#include <string_view>

namespace swiftring {
// Setup operations throw std::invalid_argument, std::runtime_error, or
// std::system_error. No messaging operations exist in this milestone.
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
    // Exclusive across independently opened handles; released when handle closes.
    void claim_publisher();
private:
    Channel() = default;
    void close() noexcept;
    int fd_ = -1;
    void* mapping_ = nullptr;
    std::size_t bytes_ = 0;
    ChannelConfig config_{};
};
} // namespace swiftring
