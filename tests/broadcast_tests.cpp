#include <swiftring/channel.hpp>
#include <array>
#include <csignal>
#include <cstdint>
#include <iostream>
#include <stdexcept>
#include <string>
#include <sys/mman.h>
#include <sys/wait.h>
#include <unistd.h>
using namespace swiftring;
void require(bool value) { if (!value) throw std::runtime_error("broadcast check failed"); }
template<class F> void fails(F action) {
    bool failed = false;
    try { action(); } catch (const std::exception&) { failed = true; }
    require(failed);
}
struct Payload { std::uint64_t value, inverse; };
auto bytes(const Payload& p) { return std::as_bytes(std::span{&p, 1}); }
void consume(Channel& reader, std::uint64_t sequence, std::uint64_t value) {
    Payload payload{};
    const auto result = reader.try_receive(std::as_writable_bytes(std::span{&payload, 1}));
    require(result.status == MessageStatus::MESSAGE && result.sequence == sequence);
    require(payload.value == value && payload.inverse == ~value);
    require(reader.acknowledge(sequence) == MessageStatus::ACKNOWLEDGED);
}
int main(int argc, char** argv) {
    const std::string name = argc == 4 ? argv[2] : "broadcast_" + std::to_string(getpid());
    try {
        if (argc == 4) {
            auto c = Channel::open(name);
            if (std::string(argv[1]) == "publish") {
                c.claim_publisher();
                for (std::uint64_t i = 0; i < 20000; ++i) {
                    Payload p{i, ~i}; MessageResult r{MessageStatus::BUFFER_FULL};
                    do { r = c.try_publish(bytes(p)); } while (r.status == MessageStatus::BUFFER_FULL);
                    require(r.status == MessageStatus::PUBLISHED);
                }
            } else {
                c.claim_subscriber(argv[3]);
                for (std::uint64_t i = 0; i < 20000; ++i) {
                    Payload p{}; MessageResult r{MessageStatus::EMPTY};
                    do { r = c.try_receive(std::as_writable_bytes(std::span{&p, 1})); } while (r.status == MessageStatus::EMPTY);
                    require(r.status == MessageStatus::MESSAGE && r.sequence == i + 1);
                    require(p.value == i && p.inverse == ~i);
                    require(c.acknowledge(r.sequence) == MessageStatus::ACKNOWLEDGED);
                }
            }
            return 0;
        }
        ChannelConfig config; config.capacity = 2; config.max_subscribers = 3; config.max_payload_bytes = sizeof(Payload);
        {
            auto publisher = Channel::create(name, config);
            auto fast = Channel::open(name); fast.claim_subscriber("fast");
            { auto slow = Channel::open(name); slow.claim_subscriber("slow"); }
            auto late = Channel::open(name);
            fails([&] { late.claim_subscriber(""); });
            fails([&] { late.claim_subscriber(std::string(56, 'x')); });
            fails([&] { late.claim_subscriber("fast"); });
            fast.claim_subscriber("fast"); // Same handle, same ID: idempotent.
            fails([&] { fast.claim_subscriber("different"); });
            publisher.claim_publisher();
            fails([&] { late.claim_subscriber("late"); });
            const Payload p1{1, ~std::uint64_t{1}}, p2{2, ~std::uint64_t{2}}, p3{3, ~std::uint64_t{3}};
            require(publisher.try_publish(bytes(p1)).sequence == 1);
            require(publisher.try_publish(bytes(p2)).sequence == 2);
            consume(fast, 1, 1); consume(fast, 2, 2);
            require(publisher.try_publish(bytes(p3)).status == MessageStatus::BUFFER_FULL);
            {
                auto slow = Channel::open(name); slow.claim_subscriber("slow");
                consume(slow, 1, 1);
                require(publisher.try_publish(bytes(p3)).sequence == 3);
                consume(slow, 2, 2);
                // Leave 3 unacknowledged for reconnect.
            }
            publisher.pause_publisher();
            require(publisher.try_publish(bytes(p1)).status == MessageStatus::WRONG_ROLE);
            late.claim_subscriber("late");
            require(late.try_receive({}).status == MessageStatus::EMPTY); // starts after sequence 3
            publisher.claim_publisher();
            require(publisher.try_publish(bytes(p1)).sequence == 4);
            consume(fast, 3, 3); consume(fast, 4, 1);
            consume(late, 4, 1);
            require(publisher.try_publish(bytes(p2)).status == MessageStatus::BUFFER_FULL);
            auto slow = Channel::open(name); slow.claim_subscriber("slow");
            consume(slow, 3, 3); consume(slow, 4, 1);
            publisher.pause_publisher();
            auto extra = Channel::open(name);
            fails([&] { extra.claim_subscriber("extra"); });
        }
        Channel::unlink(name);
        // Actual consumer death after receive, before ACK. No inherited channel
        // handles: parent opens only after the child signals it owns its identity.
        { auto c = Channel::create(name, config); }
        int ready[2], proceed[2]; require(pipe(ready) == 0 && pipe(proceed) == 0);
        const auto victim = fork(); require(victim >= 0);
        if (victim == 0) {
            close(ready[0]); close(proceed[1]);
            try {
                auto slow = Channel::open(name); slow.claim_subscriber("slow");
                char signal = 'R'; require(write(ready[1], &signal, 1) == 1);
                require(read(proceed[0], &signal, 1) == 1);
                Payload p{};
                require(slow.try_receive(std::as_writable_bytes(std::span{&p, 1})).sequence == 1);
                signal = 'C'; require(write(ready[1], &signal, 1) == 1);
                for (;;) pause();
            } catch (...) { _exit(3); }
        }
        close(ready[1]); close(proceed[0]); char signal = 0;
        require(read(ready[0], &signal, 1) == 1 && signal == 'R');
        {
            auto fast = Channel::open(name); fast.claim_subscriber("fast");
            auto pub = Channel::open(name); pub.claim_publisher();
            const Payload p{9, ~std::uint64_t{9}};
            require(pub.try_publish(bytes(p)).sequence == 1);
            require(pub.try_publish(bytes(p)).sequence == 2);
            consume(fast, 1, 9); consume(fast, 2, 9);
            require(write(proceed[1], &signal, 1) == 1);
            require(read(ready[0], &signal, 1) == 1 && signal == 'C');
            require(kill(victim, SIGKILL) == 0);
            int status = 0; require(waitpid(victim, &status, 0) == victim && WIFSIGNALED(status));
            require(pub.try_publish(bytes(p)).status == MessageStatus::BUFFER_FULL);
            auto resumed = Channel::open(name); resumed.claim_subscriber("slow");
            consume(resumed, 1, 9); consume(resumed, 2, 9);
            require(pub.try_publish(bytes(p)).sequence == 3);
        }
        close(ready[0]); close(proceed[1]);
        Channel::unlink(name);
        // Independent executable stress: all three IDs see the whole stream.
        {
            auto c = Channel::create(name, config);
            for (const auto* id : {"one", "two", "three"}) {
                auto s = Channel::open(name); s.claim_subscriber(id);
            }
        }
        auto launch = [&](const char* role, const char* id) {
            const auto pid = fork(); require(pid >= 0);
            if (pid == 0) { execl(argv[0], argv[0], role, name.c_str(), id, nullptr); _exit(127); }
            return pid;
        };
        const std::array children{launch("publish", "unused"), launch("receive", "one"), launch("receive", "two"), launch("receive", "three")};
        for (auto pid : children) {
            int status = 0; require(waitpid(pid, &status, 0) == pid);
            require(WIFEXITED(status) && WEXITSTATUS(status) == 0);
        }
        Channel::unlink(name);
        return 0;
    } catch (const std::exception& e) {
        if (argc != 4) shm_unlink(("/swiftring_" + name).c_str());
        std::cerr << e.what() << '\n'; return 1;
    }
}
