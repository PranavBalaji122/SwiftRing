#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include <swiftring/channel.hpp>
#include <array>
#include <atomic>
#include <chrono>
#include <new>
#include <cerrno>
#include <cstdint>
#include <cstring>
#include <fcntl.h>
#include <immintrin.h>
#include <limits>
#include <linux/futex.h>
#include <stdexcept>
#include <string>
#include <system_error>
#include <utility>
#include <sys/mman.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <time.h>
#include <unistd.h>

namespace swiftring {
namespace {
constexpr std::uint64_t magic = 0x535749465452494eULL;
constexpr std::uint64_t version = 5;
// All fields have fixed widths; no std::optional, pointers or size_t in the ABI.
struct Header {
    std::uint64_t signature, abi, header_bytes, total_bytes;
    std::uint64_t capacity, payload_bytes, subscribers, slot_stride;
    std::uint64_t policy, loss_enabled, has_timeout, timeout_ns, spin_ns, ready;
    std::array<std::uint64_t, 2> reserved;
};
static_assert(sizeof(Header) == 128);
struct alignas(64) Cursor { std::atomic<std::uint64_t> value{0}; };
struct alignas(64) SpaceEvent { std::atomic<std::uint32_t> value{0}; };
struct Control { Cursor published; Cursor dropped_newest; SpaceEvent space; };
struct alignas(64) Identity {
    std::atomic<std::uint64_t> registered{0};
    std::array<char, 56> name{};
};
struct Subscriber { Cursor ack; Identity identity; };
static_assert(sizeof(Control) == 192 && sizeof(Subscriber) == 128);
static_assert(std::atomic<std::uint64_t>::is_always_lock_free);
static_assert(std::atomic<std::uint32_t>::is_always_lock_free);
static_assert(sizeof(std::atomic<std::uint32_t>) == sizeof(std::uint32_t));
static_assert(alignof(SpaceEvent) >= alignof(std::uint32_t));
Control& control(void* mapping) {
    return *reinterpret_cast<Control*>(static_cast<std::byte*>(mapping) + sizeof(Header));
}
Subscriber& subscriber(void* mapping, std::size_t index) {
    return *reinterpret_cast<Subscriber*>(static_cast<std::byte*>(mapping) + sizeof(Header) + sizeof(Control) + index * sizeof(Subscriber));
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
// Setup-only guard. Polling never acquires a kernel lock.
struct RangeLock {
    int fd;
    off_t byte;
    RangeLock(int descriptor, off_t offset) : fd(descriptor), byte(offset) { lock(fd, F_WRLCK, byte); }
    ~RangeLock() {
        struct flock request{};
        request.l_type = F_UNLCK; request.l_whence = SEEK_SET;
        request.l_start = byte; request.l_len = 1;
        (void)fcntl(fd, F_OFD_SETLK, &request);
    }
    RangeLock(const RangeLock&) = delete;
    RangeLock& operator=(const RangeLock&) = delete;
};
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
        subscriber_index_ = other.subscriber_index_;
        pending_ack_ = std::exchange(other.pending_ack_, 0);
    }
    return *this;
}
ChannelStats Channel::stats() const noexcept {
    if (!mapping_) return {};
    const auto& state = control(mapping_);
    return {state.published.value.load(std::memory_order_relaxed),
            state.dropped_newest.value.load(std::memory_order_relaxed)};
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
    for (std::size_t i = 0; i < config.max_subscribers; ++i)
        ::new (static_cast<std::byte*>(mapped) + sizeof(Header) + sizeof(Control) + i * sizeof(Subscriber)) Subscriber{};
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
void Channel::pause_publisher() {
    if (!publisher_) throw std::logic_error("handle does not own publisher role");
    lock(fd_, F_UNLCK, 1);
    publisher_ = false;
}
void Channel::claim_subscriber(std::string_view id) {
    if (fd_ == -1) throw std::logic_error("closed channel handle");
    if (config_.backpressure.policy != BackpressurePolicy::REJECT &&
        config_.backpressure.policy != BackpressurePolicy::DROP_NEWEST &&
        config_.backpressure.policy != BackpressurePolicy::BLOCK &&
        config_.backpressure.policy != BackpressurePolicy::SPIN_WAIT &&
        config_.backpressure.policy != BackpressurePolicy::HYBRID)
        throw std::logic_error("configured messaging policy is not implemented");
    if (id.empty() || id.size() > 55 || id.find('\0') != std::string_view::npos)
        throw std::invalid_argument("subscriber ID must contain 1..55 non-NUL bytes");
    if (subscriber_) {
        if (id == subscriber(mapping_, subscriber_index_).identity.name.data()) return;
        throw std::logic_error("handle already owns a different subscriber identity");
    }
    // Existing identities are immutable and never removed in this API. Their
    // role locks are independent: reconnecting readers must not contend on
    // the roster lock merely because they start at the same time.
    for (std::size_t i = 0; i < config_.max_subscribers; ++i) {
        auto& entry = subscriber(mapping_, i);
        if (entry.identity.registered.load(std::memory_order_acquire) &&
            id == entry.identity.name.data()) {
            lock(fd_, F_WRLCK, static_cast<off_t>(3 + i));
            subscriber_index_ = i; subscriber_ = true;
            return;
        }
    }
    RangeLock roster(fd_, 2);
    // Recheck under the lock: another creator may have registered this ID
    // after our first scan. New registration remains serialized.
    std::size_t available = config_.max_subscribers;
    for (std::size_t i = 0; i < config_.max_subscribers; ++i) {
        auto& entry = subscriber(mapping_, i);
        if (entry.identity.registered.load(std::memory_order_acquire)) {
            if (id == entry.identity.name.data()) {
                lock(fd_, F_WRLCK, static_cast<off_t>(3 + i));
                subscriber_index_ = i; subscriber_ = true;
                return;
            }
        } else if (available == config_.max_subscribers) available = i;
    }
    if (available == config_.max_subscribers) throw std::runtime_error("subscriber roster is full");
    if (publisher_) throw std::logic_error("pause publisher before adding a subscriber");
    // Exclude publication for the entire admission transaction. Another
    // publisher cannot acquire its role until this guard releases byte 1.
    RangeLock publication(fd_, 1);
    lock(fd_, F_WRLCK, static_cast<off_t>(3 + available));
    auto& entry = subscriber(mapping_, available);
    entry.identity.name.fill('\0');
    std::memcpy(entry.identity.name.data(), id.data(), id.size());
    entry.ack.value.store(control(mapping_).published.value.load(std::memory_order_acquire), std::memory_order_relaxed);
    // The registration commit point. A crash before this leaves a reusable
    // entry; a crash after this preserves this identity and its backlog.
    entry.identity.registered.store(1, std::memory_order_release);
    subscriber_index_ = available; subscriber_ = true;
}
MessageResult Channel::try_publish(std::span<const std::byte> payload) noexcept {
    if (!publisher_) return {MessageStatus::WRONG_ROLE};
    if (config_.backpressure.policy != BackpressurePolicy::REJECT &&
        config_.backpressure.policy != BackpressurePolicy::DROP_NEWEST &&
        config_.backpressure.policy != BackpressurePolicy::BLOCK &&
        config_.backpressure.policy != BackpressurePolicy::SPIN_WAIT &&
        config_.backpressure.policy != BackpressurePolicy::HYBRID)
        return {MessageStatus::UNSUPPORTED};
    if (payload.size() > config_.max_payload_bytes) return {MessageStatus::PAYLOAD_TOO_LARGE};
    auto& state = control(mapping_);
    const auto published = state.published.value.load(std::memory_order_relaxed);
    auto ack = published;
    bool any_subscriber = false;
    for (std::size_t i = 0; i < config_.max_subscribers; ++i) {
        auto& entry = subscriber(mapping_, i);
        if (entry.identity.registered.load(std::memory_order_acquire)) {
            any_subscriber = true;
            const auto progress = entry.ack.value.load(std::memory_order_acquire);
            if (progress < ack) ack = progress;
        }
    }
    if (!any_subscriber) return {MessageStatus::NO_SUBSCRIBER};
    if (published == std::numeric_limits<std::uint64_t>::max()) return {MessageStatus::SEQUENCE_EXHAUSTED};
    if (published - ack >= config_.capacity) {
        if (config_.backpressure.policy != BackpressurePolicy::DROP_NEWEST)
            return {MessageStatus::BUFFER_FULL};
        // The exclusive publisher is the sole counter writer. A bounded
        // load/store suffices; no CAS retry loop is needed. Count the decision
        // before returning: a crash here may leave a counted, unobserved drop.
        const auto dropped = state.dropped_newest.value.load(std::memory_order_relaxed);
        if (dropped != std::numeric_limits<std::uint64_t>::max())
            state.dropped_newest.value.store(dropped + 1, std::memory_order_relaxed);
        return {MessageStatus::DROPPED_NEWEST};
    }
    const auto sequence = published + 1;
    auto* target = slot(mapping_, config_, sequence);
    const std::uint64_t size = payload.size();
    std::memcpy(target, &size, sizeof(size));
    if (!payload.empty()) std::memcpy(target + 64, payload.data(), payload.size());
    // The only publication commit point: readers cannot see a partial slot.
    state.published.value.store(sequence, std::memory_order_release);
    return {MessageStatus::PUBLISHED, sequence, payload.size()};
}
MessageResult Channel::publish(std::span<const std::byte> payload, std::stop_token stop) noexcept {
    if (stop.stop_requested()) return {MessageStatus::CANCELLED};
    const bool spin_wait = config_.backpressure.policy == BackpressurePolicy::SPIN_WAIT;
    const bool hybrid = config_.backpressure.policy == BackpressurePolicy::HYBRID;
    const bool waiting = spin_wait || hybrid || config_.backpressure.policy == BackpressurePolicy::BLOCK;
    if (!waiting || !publisher_)
        return try_publish(payload);

    using Clock = std::chrono::steady_clock;
    const auto timeout = config_.backpressure.timeout;
    // BLOCK and HYBRID need elapsed time for the timeout; HYBRID also times
    // its spin phase. SPIN_WAIT without a deadline needs no clock reads.
    const auto started = (timeout || hybrid) ? Clock::now() : Clock::time_point{};
    const auto spin_duration = config_.backpressure.spin_duration;
    constexpr auto max_sleep = std::chrono::milliseconds{10};
    bool first_attempt = true;
    auto& event = control(mapping_).space.value;
    for (;;) {
        // Permit an initial nonblocking attempt even for a zero timeout. Every
        // retry checks cancellation and elapsed time before touching the ring.
        if (!first_attempt) {
            if (stop.stop_requested()) return {MessageStatus::CANCELLED};
            if (timeout && Clock::now() - started >= *timeout)
                return {MessageStatus::TIMEOUT};
        }
        first_attempt = false;

        const bool spinning = spin_wait ||
            (hybrid && Clock::now() - started < spin_duration);
        // Before sleeping, snapshot the notification word BEFORE the capacity
        // predicate. ACK release-stores progress, then increments this event.
        // A change after the snapshot prevents FUTEX_WAIT missing that wakeup.
        // The active spin phase avoids notification loads and syscalls.
        const auto observed = spinning ? std::uint32_t{0} : event.load(std::memory_order_seq_cst);
        const auto result = try_publish(payload);
        if (result.status != MessageStatus::BUFFER_FULL) return result;
        if (stop.stop_requested()) return {MessageStatus::CANCELLED};

        if (spinning) {
            // A processor hint, not a scheduler yield or a sleep. HYBRID
            // transitions to futex waiting after spin_duration expires.
            _mm_pause();
            continue;
        }

        auto sleep = std::chrono::duration_cast<std::chrono::nanoseconds>(max_sleep);
        if (timeout) {
            const auto elapsed = std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now() - started);
            if (elapsed >= *timeout) return {MessageStatus::TIMEOUT};
            const auto remaining = *timeout - elapsed;
            if (remaining < sleep) sleep = remaining;
        }
        // Relative bounded sleeps avoid overflowing an absolute deadline for a
        // huge timeout. Rechecks also recover from ACK committed before a peer
        // crashes without notifying, and observe cancellation without callbacks.
        const timespec interval{0, static_cast<long>(sleep.count())};
        const auto waited = syscall(SYS_futex, &event, FUTEX_WAIT, observed,
                                    &interval, nullptr, 0);
        if (waited == -1) {
            const int error = errno;
            if (error != EAGAIN && error != EINTR && error != ETIMEDOUT)
                return {MessageStatus::WAIT_ERROR};
        }
    }
}
MessageResult Channel::try_receive(std::span<std::byte> destination) noexcept {
    if (!subscriber_) return {MessageStatus::WRONG_ROLE};
    const auto ack = subscriber(mapping_, subscriber_index_).ack.value.load(std::memory_order_relaxed);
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
    subscriber(mapping_, subscriber_index_).ack.value.store(sequence, std::memory_order_release);
    pending_ack_ = 0;
    if (config_.backpressure.policy == BackpressurePolicy::BLOCK ||
        config_.backpressure.policy == BackpressurePolicy::HYBRID) {
        auto& event = control(mapping_).space.value;
        event.fetch_add(1, std::memory_order_seq_cst);
        // Shared FUTEX_WAKE, never FUTEX_PRIVATE_FLAG: subscribers may live in
        // other processes. The single publisher is the only capacity waiter.
        // ACK is already committed; failed wake is covered by bounded rechecks.
        (void)syscall(SYS_futex, &event, FUTEX_WAKE, 1, nullptr, nullptr, 0);
    }
    return MessageStatus::ACKNOWLEDGED;
}
} // namespace swiftring
