#include <swiftring/channel.hpp>
#include <array>
#include <cstdint>
#include <cstring>
#include <iostream>
#include <stdexcept>
#include <string>
#include <sys/mman.h>
#include <sys/wait.h>
#include <unistd.h>
using namespace swiftring;
void require(bool value) { if (!value) throw std::runtime_error("messaging check failed"); }
struct Payload { std::uint64_t value, inverse; };
auto bytes(const Payload& p) { return std::as_bytes(std::span{&p, 1}); }
int main(int argc, char** argv) {
    const std::string name = argc == 3 ? argv[2] : "messages_" + std::to_string(getpid());
    try {
        if (argc == 3) {
            auto c = Channel::open(name);
            if (std::string(argv[1]) == "publish") {
                c.claim_publisher();
                for (std::uint64_t i = 0; i < 20000; ++i) {
                    const Payload payload{i, ~i};
                    MessageResult result{MessageStatus::BUFFER_FULL};
                    do { result = c.try_publish(bytes(payload)); } while (result.status == MessageStatus::BUFFER_FULL);
                    require(result.status == MessageStatus::PUBLISHED);
                }
            } else {
                c.claim_subscriber();
                for (std::uint64_t i = 0; i < 20000; ++i) {
                    Payload payload{};
                    MessageResult result{MessageStatus::EMPTY};
                    do { result = c.try_receive(std::as_writable_bytes(std::span{&payload, 1})); } while (result.status == MessageStatus::EMPTY);
                    require(result.status == MessageStatus::MESSAGE && result.size == sizeof(payload));
                    require(payload.value == i && payload.inverse == ~i);
                    require(c.acknowledge(result.sequence) == MessageStatus::ACKNOWLEDGED);
                }
            }
            return 0;
        }
        ChannelConfig config; config.capacity = 2; config.max_payload_bytes = sizeof(Payload); config.max_subscribers = 1;
        {
            auto publisher = Channel::create(name, config); publisher.claim_publisher();
            const Payload first{42, ~std::uint64_t{42}}, second{43, ~std::uint64_t{43}};
            require(publisher.try_publish(bytes(first)).status == MessageStatus::NO_SUBSCRIBER);
            publisher.pause_publisher();
            {
                auto reader = Channel::open(name); reader.claim_subscriber();
                publisher.claim_publisher();
                require(reader.acknowledge(1) == MessageStatus::INVALID_ACK);
                require(reader.try_publish(bytes(first)).status == MessageStatus::WRONG_ROLE);
                std::array<std::byte, sizeof(Payload)> destination{};
                require(reader.try_receive(destination).status == MessageStatus::EMPTY);
                std::array<std::byte, sizeof(Payload) + 1> too_large{};
                require(publisher.try_publish(too_large).status == MessageStatus::PAYLOAD_TOO_LARGE);
                require(publisher.try_publish(bytes(first)).sequence == 1);
                require(publisher.try_publish(bytes(second)).sequence == 2);
                require(publisher.try_publish(bytes(first)).status == MessageStatus::BUFFER_FULL);
                require(reader.try_receive({}).status == MessageStatus::DESTINATION_TOO_SMALL);
                require(reader.acknowledge(1) == MessageStatus::INVALID_ACK);
                auto result = reader.try_receive(destination);
                require(result.sequence == 1 && result.status == MessageStatus::MESSAGE);
                require(std::memcmp(destination.data(), &first, sizeof(first)) == 0);
                require(reader.try_receive(destination).sequence == 1);
                require(reader.acknowledge(2) == MessageStatus::INVALID_ACK);
                require(publisher.try_publish(bytes(first)).status == MessageStatus::BUFFER_FULL);
                // Close without ACK: reconnect must replay sequence 1.
            }
            auto reader = Channel::open(name); reader.claim_subscriber();
            Payload recovered{};
            auto destination = std::as_writable_bytes(std::span{&recovered, 1});
            require(reader.try_receive(destination).sequence == 1 && recovered.value == 42);
            require(reader.acknowledge(1) == MessageStatus::ACKNOWLEDGED);
            require(reader.acknowledge(1) == MessageStatus::INVALID_ACK);
            require(publisher.try_publish(bytes(first)).sequence == 3);
            require(reader.try_receive(destination).sequence == 2 && recovered.value == 43);
            require(reader.acknowledge(2) == MessageStatus::ACKNOWLEDGED);
            require(reader.try_receive(destination).sequence == 3 && recovered.value == 42);
            auto moved = std::move(reader);
            require(reader.acknowledge(3) == MessageStatus::WRONG_ROLE);
            require(moved.acknowledge(3) == MessageStatus::ACKNOWLEDGED);
            require(moved.try_receive(destination).status == MessageStatus::EMPTY);
            require(publisher.try_publish({}).sequence == 4);
            require(moved.try_receive({}).size == 0);
            require(moved.acknowledge(4) == MessageStatus::ACKNOWLEDGED);
        }
        Channel::unlink(name);
        { auto c = Channel::create(name, config); c.claim_subscriber(); }
        auto launch = [&](const char* mode) {
            const auto pid = fork(); require(pid >= 0);
            if (pid == 0) { execl(argv[0], argv[0], mode, name.c_str(), nullptr); _exit(127); }
            return pid;
        };
        const auto producer = launch("publish");
        const auto consumer = launch("receive");
        for (auto pid : {producer, consumer}) {
            int status = 0; require(waitpid(pid, &status, 0) == pid);
            require(WIFEXITED(status) && WEXITSTATUS(status) == 0);
        }
        Channel::unlink(name);
        return 0;
    } catch (const std::exception& e) {
        if (argc != 3) shm_unlink(("/swiftring_" + name).c_str());
        std::cerr << e.what() << '\n'; return 1;
    }
}
