#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include <swiftring/channel.hpp>
#include <array>
#include <atomic>
#include <new>
#include <cerrno>
#include <cstdint>
#include <cstring>
#include <fcntl.h>
#include <limits>
#include <stdexcept>
#include <string>
#include <system_error>
#include <utility>
#include <sys/mman.h>
#include <sys/stat.h>
#include <unistd.h>

namespace swiftring {
namespace {
constexpr std::uint64_t magic = 0x535749465452494eULL;
constexpr std::uint64_t version = 2;
// All fields have fixed widths; no std::optional, pointers or size_t in the ABI.
struct Header {
    std::uint64_t signature, abi, header_bytes, total_bytes;
    std::uint64_t capacity, payload_bytes, subscribers, slot_stride;
    std::uint64_t policy, loss_enabled, has_timeout, timeout_ns, spin_ns, ready;
    std::array<std::uint64_t, 2> reserved;
};
static_assert(sizeof(Header) == 128);
struct alignas(64) Cursor { std::atomic<std::uint64_t> value{0}; };
struct Control { Cursor published; Cursor registered; };
struct Subscriber { Cursor ack; Cursor reserved; };
static_assert(sizeof(Control) == 128 && sizeof(Subscriber) == 128);
static_assert(std::atomic<std::uint64_t>::is_always_lock_free);
Control& control(void* mapping) {
    return *reinterpret_cast<Control*>(static_cast<std::byte*>(mapping) + sizeof(Header));
}
Subscriber& subscriber(void* mapping) {
    return *reinterpret_cast<Subscriber*>(static_cast<std::byte*>(mapping) + sizeof(Header) + sizeof(Control));
}
std::byte* slot(void* mapping, const ChannelConfig& c, std::uint64_t sequence) {
    const auto stride = (c.max_payload_bytes + 127) & ~std::size_t{63};
    return static_cast<std::byte*>(mapping) + sizeof(Header) + sizeof(Control) +
        c.max_subscribers * sizeof(Subscriber) + ((sequence - 1) & (c.capacity - 1)) * stride;
}
[[noreturn]] void system_failure(const char* operation) {
    throw std::system_error(errno, std::generic_category(), operation);
}
std::string object_name(std::string_view name) {
    if (name.empty() || name.size() > 200) throw std::invalid_argument("channel name must contain 1..200 characters");
    for (const unsigned char ch : name)
        if (!((ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') ||
              (ch >= '0' && ch <= '9') || ch == '_' || ch == '-'))
            throw std::invalid_argument("channel name must be ASCII letters, digits, underscore or hyphen");
    return "/swiftring_" + std::string(name);
}
void lock(int fd, short type, off_t byte) {
    struct flock request{};
    request.l_type = type; request.l_whence = SEEK_SET;
    request.l_start = byte; request.l_len = 1;
    if (fcntl(fd, F_OFD_SETLK, &request) == -1) system_failure("channel lock");
}
std::size_t add(std::size_t a, std::size_t b) {
    if (b > std::numeric_limits<std::size_t>::max() - a) throw std::invalid_argument("layout overflow");
    return a + b;
}
std::size_t multiply(std::size_t a, std::size_t b) {
    if (b && a > std::numeric_limits<std::size_t>::max() / b) throw std::invalid_argument("layout overflow");
    return a * b;
}
Header header_for(const ChannelConfig& c) {
    if (validate(c) != ConfigError::NONE) throw std::invalid_argument("invalid channel configuration");
    const auto stride = add(add(c.max_payload_bytes, 64), 63) & ~std::size_t{63};
    const auto total = add(add(sizeof(Header) + sizeof(Control), multiply(c.max_subscribers, sizeof(Subscriber))), multiply(c.capacity, stride));
    if (total > static_cast<std::uint64_t>(std::numeric_limits<off_t>::max()))
        throw std::invalid_argument("layout exceeds file size range");
    return {magic, version, sizeof(Header), total, c.capacity, c.max_payload_bytes,
        c.max_subscribers, stride, static_cast<std::uint64_t>(c.backpressure.policy),
        c.backpressure.allow_message_loss, c.backpressure.timeout.has_value(),
        static_cast<std::uint64_t>(c.backpressure.timeout ? c.backpressure.timeout->count() : 0),
        static_cast<std::uint64_t>(c.backpressure.spin_duration.count()), 1, {0, 0}};
}
// Under a lifetime lock, ensure we did not attach to an object already unlinked
// and replaced while waiting between shm_open and lock acquisition.
void verify_name(int fd, const std::string& name) {
    const int current = shm_open(name.c_str(), O_RDONLY, 0);
    if (current == -1) system_failure("verify channel name");
    struct stat a{}, b{};
    const int first = fstat(fd, &a);
    const int second = fstat(current, &b);
    const int saved = errno;
    ::close(current);
    if (first == -1 || second == -1) { errno = saved; system_failure("stat channel"); }
    if (a.st_dev != b.st_dev || a.st_ino != b.st_ino)
        throw std::runtime_error("channel name was replaced");
}
}
Channel::~Channel() { close(); }
void Channel::close() noexcept {
    if (mapping_) munmap(mapping_, bytes_);
    if (fd_ != -1) ::close(fd_);
    mapping_ = nullptr; fd_ = -1; bytes_ = 0;
    publisher_ = false; subscriber_ = false; pending_ack_ = 0;
}
Channel::Channel(Channel&& other) noexcept { *this = std::move(other); }
Channel& Channel::operator=(Channel&& other) noexcept {
    if (this != &other) {
        close(); fd_ = std::exchange(other.fd_, -1);
        mapping_ = std::exchange(other.mapping_, nullptr);
        bytes_ = std::exchange(other.bytes_, 0); config_ = other.config_;
        publisher_ = std::exchange(other.publisher_, false);
        subscriber_ = std::exchange(other.subscriber_, false);
        pending_ack_ = std::exchange(other.pending_ack_, 0);
    }
    return *this;
}
Channel Channel::create(std::string_view name, const ChannelConfig& config) {
    const auto path = object_name(name);
    auto header = header_for(config);
    header.ready = 0;
    Channel channel;
    channel.fd_ = shm_open(path.c_str(), O_RDWR | O_CREAT | O_EXCL, 0600);
    if (channel.fd_ == -1) system_failure("create channel");
    // Failures intentionally leave an incomplete named object for explicit cleanup.
    lock(channel.fd_, F_WRLCK, 0);
    verify_name(channel.fd_, path);
    if (ftruncate(channel.fd_, static_cast<off_t>(header.total_bytes)) == -1) system_failure("size channel");
    // Publish readiness only after shared atomic objects have been initialized.
    if (pwrite(channel.fd_, &header, sizeof(header), 0) != static_cast<ssize_t>(sizeof(header)))
        throw std::runtime_error("incomplete channel header write");
    channel.bytes_ = header.total_bytes;
    void* mapped = mmap(nullptr, channel.bytes_, PROT_READ | PROT_WRITE, MAP_SHARED, channel.fd_, 0);
    if (mapped == MAP_FAILED) system_failure("map channel");
    channel.mapping_ = mapped; channel.config_ = config;
    ::new (static_cast<std::byte*>(mapped) + sizeof(Header)) Control{};
    ::new (static_cast<std::byte*>(mapped) + sizeof(Header) + sizeof(Control)) Subscriber{};
    const std::uint64_t ready = 1;
    if (pwrite(channel.fd_, &ready, sizeof(ready), offsetof(Header, ready)) != static_cast<ssize_t>(sizeof(ready)))
        throw std::runtime_error("could not publish channel readiness");
    lock(channel.fd_, F_RDLCK, 0);
    return channel;
}
Channel Channel::open(std::string_view name) {
    const auto path = object_name(name);
    Channel channel;
    channel.fd_ = shm_open(path.c_str(), O_RDWR, 0);
    if (channel.fd_ == -1) system_failure("open channel");
    lock(channel.fd_, F_RDLCK, 0);
    verify_name(channel.fd_, path);
    Header h{};
    if (pread(channel.fd_, &h, sizeof(h), 0) != static_cast<ssize_t>(sizeof(h)))
        throw std::runtime_error("incomplete channel header");
    if (h.signature != magic || h.abi != version || h.header_bytes != sizeof(Header) || h.ready != 1 ||
        h.loss_enabled > 1 || h.has_timeout > 1 || h.policy > static_cast<std::uint64_t>(BackpressurePolicy::HYBRID) ||
        h.timeout_ns > static_cast<std::uint64_t>(std::numeric_limits<std::int64_t>::max()) ||
        h.spin_ns > static_cast<std::uint64_t>(std::numeric_limits<std::int64_t>::max()))
        throw std::runtime_error("incompatible channel header");
    ChannelConfig c{h.capacity, h.payload_bytes, h.subscribers,
        {static_cast<BackpressurePolicy>(h.policy), std::nullopt,
         std::chrono::nanoseconds{static_cast<std::int64_t>(h.spin_ns)}, h.loss_enabled != 0}};
    if (h.has_timeout) c.backpressure.timeout = std::chrono::nanoseconds{static_cast<std::int64_t>(h.timeout_ns)};
    const auto expected = header_for(c);
    struct stat info{};
    if (fstat(channel.fd_, &info) == -1) system_failure("stat channel");
    if (std::memcmp(&h, &expected, sizeof(h)) != 0 || info.st_size != static_cast<off_t>(expected.total_bytes))
        throw std::runtime_error("channel layout mismatch");
    channel.bytes_ = h.total_bytes;
    void* mapped = mmap(nullptr, channel.bytes_, PROT_READ | PROT_WRITE, MAP_SHARED, channel.fd_, 0);
    if (mapped == MAP_FAILED) system_failure("map channel");
    channel.mapping_ = mapped; channel.config_ = c;
    return channel;
}
void Channel::unlink(std::string_view name) {
    const auto path = object_name(name);
    Channel handle;
    handle.fd_ = shm_open(path.c_str(), O_RDWR, 0);
    if (handle.fd_ == -1) system_failure("open channel for removal");
    lock(handle.fd_, F_WRLCK, 0);
    verify_name(handle.fd_, path);
    if (shm_unlink(path.c_str()) == -1) system_failure("remove channel");
}
void Channel::claim_publisher() {
    if (fd_ == -1) throw std::logic_error("closed channel handle");
    lock(fd_, F_WRLCK, 1);
    publisher_ = true;
}
void Channel::claim_subscriber() {
    if (fd_ == -1) throw std::logic_error("closed channel handle");
    if (config_.max_subscribers != 1 || config_.backpressure.policy != BackpressurePolicy::REJECT)
        throw std::logic_error("only REJECT SPSC messaging is implemented");
    lock(fd_, F_WRLCK, 2);
    subscriber_ = true;
    // The identity is the sole channel subscriber slot. Registration persists
    // across close/crash; reconnecting never resets its ACK cursor.
    control(mapping_).registered.value.store(1, std::memory_order_release);
}
MessageResult Channel::try_publish(std::span<const std::byte> payload) noexcept {
    if (!publisher_) return {MessageStatus::WRONG_ROLE};
    if (config_.max_subscribers != 1 || config_.backpressure.policy != BackpressurePolicy::REJECT)
        return {MessageStatus::UNSUPPORTED};
    if (payload.size() > config_.max_payload_bytes) return {MessageStatus::PAYLOAD_TOO_LARGE};
    auto& state = control(mapping_);
    if (!state.registered.value.load(std::memory_order_acquire)) return {MessageStatus::NO_SUBSCRIBER};
    const auto published = state.published.value.load(std::memory_order_relaxed);
    const auto ack = subscriber(mapping_).ack.value.load(std::memory_order_acquire);
    if (published == std::numeric_limits<std::uint64_t>::max()) return {MessageStatus::SEQUENCE_EXHAUSTED};
    if (published - ack >= config_.capacity) return {MessageStatus::BUFFER_FULL};
    const auto sequence = published + 1;
    auto* target = slot(mapping_, config_, sequence);
    const std::uint64_t size = payload.size();
    std::memcpy(target, &size, sizeof(size));
    if (!payload.empty()) std::memcpy(target + 64, payload.data(), payload.size());
    // The only publication commit point: readers cannot see a partial slot.
    state.published.value.store(sequence, std::memory_order_release);
    return {MessageStatus::PUBLISHED, sequence, payload.size()};
}
MessageResult Channel::try_receive(std::span<std::byte> destination) noexcept {
    if (!subscriber_) return {MessageStatus::WRONG_ROLE};
    const auto ack = subscriber(mapping_).ack.value.load(std::memory_order_relaxed);
    const auto published = control(mapping_).published.value.load(std::memory_order_acquire);
    if (ack == published) return {MessageStatus::EMPTY};
    const auto sequence = ack + 1;
    auto* source = slot(mapping_, config_, sequence);
    std::uint64_t size = 0;
    std::memcpy(&size, source, sizeof(size));
    if (destination.size() < size) return {MessageStatus::DESTINATION_TOO_SMALL, sequence, size};
    if (size != 0) std::memcpy(destination.data(), source + 64, size);
    pending_ack_ = sequence;
    return {MessageStatus::MESSAGE, sequence, size};
}
MessageStatus Channel::acknowledge(std::uint64_t sequence) noexcept {
    if (!subscriber_) return MessageStatus::WRONG_ROLE;
    if (sequence == 0 || sequence != pending_ack_) return MessageStatus::INVALID_ACK;
    // Copy completes before storage may be reused; application processing is
    // complete only when the caller chooses to acknowledge.
    subscriber(mapping_).ack.value.store(sequence, std::memory_order_release);
    pending_ack_ = 0;
    return MessageStatus::ACKNOWLEDGED;
}
} // namespace swiftring
