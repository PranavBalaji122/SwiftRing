#include <swiftring/channel.hpp>
#include <array>
#include <cerrno>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <iostream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <sys/mman.h>
#include <sys/wait.h>
#include <unistd.h>

using namespace swiftring;
namespace {
void require(bool condition, const char* message) {
    if (!condition) throw std::runtime_error(message);
}
template<class F> void expect_failure(F action, const char* message) {
    bool failed = false;
    try { action(); } catch (const std::exception&) { failed = true; }
    require(failed, message);
}
struct Cleanup {
    std::string name;
    explicit Cleanup(std::string suffix) : name("drop_" + std::to_string(getpid()) + "_" + suffix) {}
    ~Cleanup() { shm_unlink(("/swiftring_" + name).c_str()); }
};
struct Payload { std::uint64_t event, checksum; };
Payload payload(std::uint64_t event) { return {event, ~event}; }
auto bytes(const Payload& value) { return std::as_bytes(std::span{&value, 1}); }
ChannelConfig configuration(BackpressurePolicy policy = BackpressurePolicy::DROP_NEWEST) {
    ChannelConfig config;
    config.capacity = 2;
    config.max_payload_bytes = sizeof(Payload);
    config.max_subscribers = 2;
    config.backpressure.policy = policy;
    config.backpressure.allow_message_loss = policy == BackpressurePolicy::DROP_NEWEST;
    return config;
}
void stats(const Channel& channel, std::uint64_t published, std::uint64_t dropped) {
    const auto snapshot = channel.stats();
    require(snapshot.published_messages == published, "published count differs");
    require(snapshot.dropped_newest == dropped, "drop count differs");
}
void publish(Channel& channel, std::uint64_t event, std::uint64_t sequence) {
    const auto value = payload(event);
    const auto result = channel.try_publish(bytes(value));
    require(result.status == MessageStatus::PUBLISHED, "message was not published");
    require(result.sequence == sequence && result.size == sizeof(value), "publication metadata differs");
}
void drop(Channel& channel, std::uint64_t event) {
    const auto value = payload(event);
    const auto result = channel.try_publish(bytes(value));
    require(result.status == MessageStatus::DROPPED_NEWEST, "full DROP_NEWEST ring did not drop");
    require(result.sequence == 0 && result.size == 0, "dropped attempt claims a committed message");
}
void receive(Channel& reader, std::uint64_t event, std::uint64_t sequence, bool ack = true) {
    Payload value{};
    const auto result = reader.try_receive(std::as_writable_bytes(std::span{&value, 1}));
    require(result.status == MessageStatus::MESSAGE, "retained message is missing");
    require(result.sequence == sequence && result.size == sizeof(value), "receive metadata differs");
    require(value.event == event && value.checksum == ~event, "retained payload was overwritten or torn");
    if (ack) require(reader.acknowledge(sequence) == MessageStatus::ACKNOWLEDGED, "ACK failed");
}
// Every subprocess has its own deadline and is killed/reaped on exceptional exit.
class Child {
public:
    Child(const char* executable, const char* mode, const std::string& name) {
        pid_ = fork();
        require(pid_ >= 0, "fork failed");
        if (pid_ == 0) {
            execl(executable, executable, mode, name.c_str(), nullptr);
            _exit(127);
        }
    }
    ~Child() {
        if (pid_ > 0) {
            kill(pid_, SIGKILL);
            while (waitpid(pid_, nullptr, 0) == -1 && errno == EINTR) {}
        }
    }
    Child(const Child&) = delete;
    Child& operator=(const Child&) = delete;
    int wait() {
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds{10};
        while (std::chrono::steady_clock::now() < deadline) {
            int status = 0;
            const auto result = waitpid(pid_, &status, WNOHANG);
            if (result == pid_) { pid_ = -1; return status; }
            if (result == -1 && errno != EINTR) throw std::runtime_error("waitpid failed");
            usleep(1000);
        }
        throw std::runtime_error("child process timed out");
    }
private:
    pid_t pid_ = -1;
};
void validate_opt_in_and_errors() {
    Cleanup cleanup("validation");
    auto config = configuration();
    config.backpressure.allow_message_loss = false;
    require(validate(config) == ConfigError::LOSS_NOT_ENABLED, "loss opt-in is not required");
    expect_failure([&] { auto channel = Channel::create(cleanup.name, config); }, "create accepted missing loss opt-in");
    config.backpressure.allow_message_loss = true;
    auto publisher = Channel::create(cleanup.name, config);
    const auto value = payload(10);
    require(publisher.try_publish(bytes(value)).status == MessageStatus::WRONG_ROLE, "unclaimed publisher accepted data");
    publisher.claim_publisher();
    require(publisher.try_publish(bytes(value)).status == MessageStatus::NO_SUBSCRIBER, "no subscriber was treated as a drop");
    stats(publisher, 0, 0);
    publisher.pause_publisher();
    auto reader = Channel::open(cleanup.name); reader.claim_subscriber("reader");
    publisher.claim_publisher();
    publish(publisher, 10, 1); publish(publisher, 20, 2);
    std::array<std::byte, sizeof(Payload) + 1> oversized{};
    require(publisher.try_publish(oversized).status == MessageStatus::PAYLOAD_TOO_LARGE, "oversized data counted as overload");
    require(reader.try_publish(bytes(value)).status == MessageStatus::WRONG_ROLE, "subscriber published without ownership");
    stats(publisher, 2, 0);
    drop(publisher, 30); stats(reader, 2, 1);
    receive(reader, 10, 1); receive(reader, 20, 2);
    require(reader.try_receive({}).status == MessageStatus::EMPTY, "dropped data was delivered");
    // Unsupported wait policies must not silently become DROP_NEWEST.
    for (const auto policy : {BackpressurePolicy::BLOCK, BackpressurePolicy::SPIN_WAIT,
                              BackpressurePolicy::HYBRID, BackpressurePolicy::OVERWRITE_OLDEST}) {
        Cleanup unsupported("unsupported_" + std::to_string(static_cast<int>(policy)));
        auto unsupported_config = configuration(policy);
        unsupported_config.backpressure.allow_message_loss = policy == BackpressurePolicy::OVERWRITE_OLDEST;
        auto channel = Channel::create(unsupported.name, unsupported_config);
        channel.claim_publisher();
        require(channel.try_publish(bytes(value)).status == MessageStatus::UNSUPPORTED, "unimplemented policy unexpectedly publishes");
        stats(channel, 0, 0);
    }
}
void broadcast_and_handoff() {
    Cleanup cleanup("broadcast");
    auto publisher = Channel::create(cleanup.name, configuration());
    auto fast = Channel::open(cleanup.name); fast.claim_subscriber("fast");
    { auto slow = Channel::open(cleanup.name); slow.claim_subscriber("slow"); }
    publisher.claim_publisher();
    publish(publisher, 11, 1); publish(publisher, 22, 2);
    receive(fast, 11, 1); receive(fast, 22, 2);
    drop(publisher, 33); drop(publisher, 44);
    stats(publisher, 2, 2);
    {
        auto slow = Channel::open(cleanup.name); slow.claim_subscriber("slow");
        receive(slow, 11, 1, false); // Receiving alone must not free storage.
        drop(publisher, 55);
        require(slow.acknowledge(2) == MessageStatus::INVALID_ACK, "drop changed ACK progress");
    }
    auto resumed = Channel::open(cleanup.name); resumed.claim_subscriber("slow");
    receive(resumed, 11, 1); // Original backlog survives drops and reconnect.
    publish(publisher, 66, 3); // No holes in accepted-message sequence.
    receive(fast, 66, 3);
    drop(publisher, 77);
    stats(resumed, 3, 4);
    publisher.pause_publisher();
    auto replacement = Channel::open(cleanup.name); replacement.claim_publisher();
    drop(replacement, 88); stats(replacement, 3, 5);
    receive(resumed, 22, 2); receive(resumed, 66, 3);
    publish(replacement, 99, 4);
    receive(fast, 99, 4); receive(resumed, 99, 4);
    auto observer = Channel::open(cleanup.name);
    stats(observer, 4, 5);
    auto moved = std::move(observer);
    stats(moved, 4, 5); stats(observer, 0, 0);
}
void reject_is_distinct() {
    Cleanup cleanup("reject");
    auto publisher = Channel::create(cleanup.name, configuration(BackpressurePolicy::REJECT));
    auto reader = Channel::open(cleanup.name); reader.claim_subscriber(); publisher.claim_publisher();
    publish(publisher, 1, 1); publish(publisher, 2, 2);
    for (int i = 0; i != 100; ++i) {
        require(publisher.try_publish({}).status == MessageStatus::BUFFER_FULL, "REJECT unexpectedly drops");
    }
    stats(reader, 2, 0);
    receive(reader, 1, 1); receive(reader, 2, 2);
}
void empty_messages_and_wraparound() {
    Cleanup cleanup("wrap");
    auto config = configuration(); config.max_subscribers = 1;
    auto publisher = Channel::create(cleanup.name, config);
    auto reader = Channel::open(cleanup.name); reader.claim_subscriber(); publisher.claim_publisher();
    std::uint64_t sequence = 0;
    for (std::uint64_t round = 0; round != 1000; ++round) {
        publish(publisher, round, ++sequence);
        const auto empty = publisher.try_publish({});
        require(empty.status == MessageStatus::PUBLISHED && empty.sequence == ++sequence && empty.size == 0,
                "empty publication failed");
        const auto discarded_empty = publisher.try_publish({});
        require(discarded_empty.status == MessageStatus::DROPPED_NEWEST && discarded_empty.sequence == 0,
                "empty incoming message did not drop on full ring");
        receive(reader, round, sequence - 1);
        const auto received_empty = reader.try_receive({});
        require(received_empty.status == MessageStatus::MESSAGE && received_empty.sequence == sequence && received_empty.size == 0,
                "empty retained message changed");
        require(reader.acknowledge(sequence) == MessageStatus::ACKNOWLEDGED, "empty ACK failed");
        stats(reader, sequence, round + 1);
    }
}
void subprocess_recovery(const char* executable) {
    Cleanup cleanup("processes");
    {
        auto publisher = Channel::create(cleanup.name, configuration());
        auto fast = Channel::open(cleanup.name); fast.claim_subscriber("fast");
        { auto slow = Channel::open(cleanup.name); slow.claim_subscriber("slow"); }
        publisher.claim_publisher(); publish(publisher, 101, 1); publish(publisher, 202, 2);
        receive(fast, 101, 1); receive(fast, 202, 2);
        Child victim(executable, "receive_then_die", cleanup.name);
        const int killed = victim.wait();
        require(WIFSIGNALED(killed) && WTERMSIG(killed) == SIGKILL, "subscriber did not die at expected point");
        publisher.pause_publisher();
        Child producer(executable, "drop_many", cleanup.name);
        const int result = producer.wait();
        require(WIFEXITED(result) && WEXITSTATUS(result) == 0, "child publisher failed");
        // These are shared counters read through an independently mapped observer.
        auto observer = Channel::open(cleanup.name); stats(observer, 2, 1000);
        publisher.claim_publisher(); drop(publisher, 303); stats(observer, 2, 1001);
        auto slow = Channel::open(cleanup.name); slow.claim_subscriber("slow");
        receive(slow, 101, 1); receive(slow, 202, 2);
        publish(publisher, 404, 3); receive(fast, 404, 3); receive(slow, 404, 3);
    }
    { auto reopened = Channel::open(cleanup.name); stats(reopened, 3, 1001); }
    Channel::unlink(cleanup.name);
}
} // namespace
int main(int argc, char** argv) {
    try {
        if (argc == 3) {
            auto channel = Channel::open(argv[2]);
            if (std::string_view(argv[1]) == "receive_then_die") {
                channel.claim_subscriber("slow"); receive(channel, 101, 1, false);
                raise(SIGKILL);
                return 2;
            }
            if (std::string_view(argv[1]) == "drop_many") {
                channel.claim_publisher();
                for (std::uint64_t i = 0; i != 1000; ++i) drop(channel, 500 + i);
                stats(channel, 2, 1000);
                return 0;
            }
            throw std::runtime_error("unknown child mode");
        }
        require(argc == 1, "unexpected arguments");
        validate_opt_in_and_errors();
        broadcast_and_handoff();
        reject_is_distinct();
        empty_messages_and_wraparound();
        subprocess_recovery(argv[0]);
        return 0;
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
