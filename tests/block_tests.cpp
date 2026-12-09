#include <swiftring/channel.hpp>
#include <array>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <iostream>
#include <stdexcept>
#include <stop_token>
#include <string>
#include <string_view>
#include <thread>
#include <sys/mman.h>
#include <sys/wait.h>
#include <unistd.h>

using namespace swiftring;
using namespace std::chrono_literals;
namespace {
void require(bool value, const char* reason) {
    if (!value) throw std::runtime_error(reason);
}
struct Cleanup {
    std::string name;
    explicit Cleanup(std::string_view suffix) : name("block_" + std::to_string(getpid()) + "_" + std::string(suffix)) {}
    ~Cleanup() { shm_unlink(("/swiftring_" + name).c_str()); }
};
struct Payload { std::uint64_t value, inverse; };
Payload payload(std::uint64_t value) { return {value, ~value}; }
auto bytes(const Payload& value) { return std::as_bytes(std::span{&value, 1}); }
ChannelConfig configuration(std::optional<std::chrono::nanoseconds> timeout) {
    ChannelConfig config;
    config.capacity = 2;
    config.max_payload_bytes = sizeof(Payload);
    config.max_subscribers = 2;
    config.backpressure.policy = BackpressurePolicy::BLOCK;
    config.backpressure.timeout = timeout;
    return config;
}
void check_stats(const Channel& channel, std::uint64_t published) {
    const auto stats = channel.stats();
    require(stats.published_messages == published, "BLOCK changed publication count unexpectedly");
    require(stats.dropped_newest == 0, "BLOCK recorded message loss");
}
void fill(Channel& publisher) {
    for (std::uint64_t i = 1; i <= 2; ++i) {
        const auto p = payload(i);
        const auto r = publisher.try_publish(bytes(p));
        require(r.status == MessageStatus::PUBLISHED && r.sequence == i, "initial fill failed");
    }
}
void consume(Channel& reader, std::uint64_t sequence, std::uint64_t expected) {
    Payload value{};
    const auto r = reader.try_receive(std::as_writable_bytes(std::span{&value, 1}));
    require(r.status == MessageStatus::MESSAGE && r.sequence == sequence, "retained sequence changed");
    require(value.value == expected && value.inverse == ~expected, "retained payload changed");
    require(reader.acknowledge(sequence) == MessageStatus::ACKNOWLEDGED, "ACK failed");
}
class Child {
public:
    Child(const char* executable, const char* mode, const std::string& name) {
        pid_ = fork(); require(pid_ >= 0, "fork failed");
        if (pid_ == 0) { execl(executable, executable, mode, name.c_str(), nullptr); _exit(127); }
    }
    ~Child() {
        if (pid_ > 0) {
            kill(pid_, SIGKILL);
            while (waitpid(pid_, nullptr, 0) == -1 && errno == EINTR) {}
        }
    }
    Child(const Child&) = delete;
    Child& operator=(const Child&) = delete;
    void success() {
        const auto deadline = std::chrono::steady_clock::now() + 5s;
        while (std::chrono::steady_clock::now() < deadline) {
            int status = 0;
            const auto result = waitpid(pid_, &status, WNOHANG);
            if (result == pid_) {
                pid_ = -1;
                require(WIFEXITED(status) && WEXITSTATUS(status) == 0, "child failed");
                return;
            }
            if (result == -1 && errno != EINTR) throw std::runtime_error("waitpid failed");
            std::this_thread::sleep_for(1ms);
        }
        throw std::runtime_error("child timed out");
    }
private:
    pid_t pid_ = -1;
};
volatile std::sig_atomic_t signals_seen = 0;
void signal_handler(int) { signals_seen = 1; }
class SignalHandler {
public:
    SignalHandler() {
        struct sigaction action{};
        action.sa_handler = signal_handler;
        sigemptyset(&action.sa_mask);
        require(sigaction(SIGUSR1, &action, &previous_) == 0, "install signal handler failed");
    }
    ~SignalHandler() { sigaction(SIGUSR1, &previous_, nullptr); }
private:
    struct sigaction previous_{};
};
void immediate_outcomes() {
    Cleanup cleanup("immediate");
    auto publisher = Channel::create(cleanup.name, configuration(0ns));
    const auto value = payload(3);
    require(publisher.publish(bytes(value)).status == MessageStatus::WRONG_ROLE, "wrong role unexpectedly blocked");
    publisher.claim_publisher();
    require(publisher.publish(bytes(value)).status == MessageStatus::NO_SUBSCRIBER, "no-subscriber call waited");
    publisher.pause_publisher();
    auto reader = Channel::open(cleanup.name); reader.claim_subscriber("reader");
    publisher.claim_publisher();
    std::stop_source already_stopped; already_stopped.request_stop();
    require(publisher.publish(bytes(value), already_stopped.get_token()).status == MessageStatus::CANCELLED,
            "pre-cancelled publish committed despite available space");
    check_stats(publisher, 0);
    auto first = publisher.publish(bytes(payload(1)));
    require(first.status == MessageStatus::PUBLISHED && first.sequence == 1, "zero timeout rejected available space");
    auto second = publisher.publish(bytes(payload(2)));
    require(second.status == MessageStatus::PUBLISHED && second.sequence == 2, "zero timeout second publication failed");
    require(publisher.try_publish(bytes(value)).status == MessageStatus::BUFFER_FULL, "try_publish waited or returned TIMEOUT");
    auto timeout = publisher.publish(bytes(value));
    require(timeout.status == MessageStatus::TIMEOUT && timeout.sequence == 0 && timeout.size == 0,
            "zero-timeout full attempt did not fail without publication");
    std::array<std::byte, sizeof(Payload) + 1> oversized{};
    require(publisher.publish(oversized).status == MessageStatus::PAYLOAD_TOO_LARGE, "oversized payload blocked");
    check_stats(reader, 2);
    consume(reader, 1, 1); consume(reader, 2, 2);
    require(reader.try_receive({}).status == MessageStatus::EMPTY, "timed-out message became visible");
    std::stop_source after_commit;
    auto committed = publisher.publish(bytes(value), after_commit.get_token());
    after_commit.request_stop();
    require(committed.status == MessageStatus::PUBLISHED && committed.sequence == 3, "commit did not return success");
    consume(reader, 3, 3);
}
void timeout_and_slowest_reader() {
    Cleanup cleanup("broadcast");
    auto publisher = Channel::create(cleanup.name, configuration(25ms));
    auto fast = Channel::open(cleanup.name); fast.claim_subscriber("fast");
    auto slow = Channel::open(cleanup.name); slow.claim_subscriber("slow");
    publisher.claim_publisher(); fill(publisher);
    consume(fast, 1, 1); consume(fast, 2, 2);
    const auto value = payload(3);
    const auto began = std::chrono::steady_clock::now();
    const auto timed_out = publisher.publish(bytes(value));
    const auto elapsed = std::chrono::steady_clock::now() - began;
    require(timed_out.status == MessageStatus::TIMEOUT, "slowest subscriber did not block capacity");
    // Wide lower bound detects immediate failure, not scheduling performance.
    require(elapsed >= 10ms, "nonzero timeout returned immediately");
    require(elapsed < 5s, "timeout was not bounded");
    check_stats(publisher, 2);
    consume(slow, 1, 1);
    const auto committed = publisher.publish(bytes(value));
    require(committed.status == MessageStatus::PUBLISHED && committed.sequence == 3, "ACK did not release capacity");
    consume(slow, 2, 2); consume(slow, 3, 3); consume(fast, 3, 3);
}
void cancellation_and_nonblocking() {
    Cleanup cleanup("cancellation");
    auto publisher = Channel::create(cleanup.name, configuration(std::nullopt));
    auto reader = Channel::open(cleanup.name); reader.claim_subscriber("reader");
    publisher.claim_publisher(); fill(publisher);
    const auto value = payload(3);
    const auto began = std::chrono::steady_clock::now();
    for (int i = 0; i != 100; ++i)
        require(publisher.try_publish(bytes(value)).status == MessageStatus::BUFFER_FULL, "try_publish did not return full");
    require(std::chrono::steady_clock::now() - began < 5s, "try_publish did not remain nonblocking");
    MessageResult result{MessageStatus::WAIT_ERROR};
    std::atomic<bool> entered{false};
    // Only this worker uses the publisher handle while publish is in flight.
    std::jthread worker([publisher = std::move(publisher), &result, &entered, value](std::stop_token stop) mutable {
        entered.store(true, std::memory_order_release);
        result = publisher.publish(bytes(value), stop);
    });
    const auto entry_deadline = std::chrono::steady_clock::now() + 5s;
    while (!entered.load(std::memory_order_acquire) && std::chrono::steady_clock::now() < entry_deadline)
        std::this_thread::yield();
    const bool started = entered.load(std::memory_order_acquire);
    std::this_thread::sleep_for(25ms);
    worker.request_stop();
    worker.join();
    require(started, "publisher worker did not start");
    require(result.status == MessageStatus::CANCELLED && result.sequence == 0 && result.size == 0,
            "indefinite blocked publish ignored cancellation");
    check_stats(reader, 2);
    consume(reader, 1, 1); consume(reader, 2, 2);
}
void cross_process_wakeup(const char* executable, bool interrupt) {
    Cleanup cleanup(interrupt ? "signals" : "wake");
    SignalHandler handler;
    signals_seen = 0;
    auto publisher = Channel::create(cleanup.name, configuration(2s));
    { auto reader = Channel::open(cleanup.name); reader.claim_subscriber("reader"); }
    publisher.claim_publisher(); fill(publisher);
    Child reader(executable, interrupt ? "signal_then_ack" : "ack_later", cleanup.name);
    const auto value = payload(3);
    auto result = publisher.publish(bytes(value));
    require(result.status == MessageStatus::PUBLISHED && result.sequence == 3,
            "cross-process ACK did not release blocked publisher");
    reader.success();
    if (interrupt) require(signals_seen != 0, "wait was not exposed to signals");
    check_stats(publisher, 3);
    auto resumed = Channel::open(cleanup.name); resumed.claim_subscriber("reader");
    consume(resumed, 2, 2); consume(resumed, 3, 3);
}
} // namespace
int main(int argc, char** argv) {
    try {
        if (argc == 3) {
            auto reader = Channel::open(argv[2]); reader.claim_subscriber("reader");
            if (std::string_view(argv[1]) == "signal_then_ack") {
                for (int i = 0; i != 3; ++i) {
                    std::this_thread::sleep_for(15ms);
                    require(kill(getppid(), SIGUSR1) == 0, "signal delivery failed");
                }
            } else {
                require(std::string_view(argv[1]) == "ack_later", "unknown child mode");
                std::this_thread::sleep_for(25ms);
            }
            consume(reader, 1, 1);
            return 0;
        }
        require(argc == 1, "unexpected test arguments");
        immediate_outcomes();
        timeout_and_slowest_reader();
        cancellation_and_nonblocking();
        cross_process_wakeup(argv[0], false);
        cross_process_wakeup(argv[0], true);
        return 0;
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n'; return 1;
    }
}
