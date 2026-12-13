#include <swiftring/channel.hpp>
#include <array>
#include <cstddef>
#include <iostream>
#include <stdexcept>
#include <string>
#include <unistd.h>

// This project consumes the installed package, not SwiftRing's source tree.
int main() {
    using namespace swiftring;
    const std::string name = "consumer_example_" + std::to_string(getpid());
    bool created = false;
    auto require = [](bool condition) {
        if (!condition) throw std::runtime_error("installed-package messaging check failed");
    };
    try {
        {
            ChannelConfig config;
            config.capacity = 2;
            config.max_subscribers = 1;
            config.backpressure.policy = BackpressurePolicy::DROP_NEWEST;
            config.backpressure.allow_message_loss = true;
            auto publisher = Channel::create(name, config);
            created = true;
            auto receiver = Channel::open(name);
            receiver.claim_subscriber("example-reader");
            publisher.claim_publisher();
            const std::array payload{std::byte{42}};
            require(publisher.try_publish(payload).status == MessageStatus::PUBLISHED);
            require(publisher.try_publish(payload).status == MessageStatus::PUBLISHED);
            require(publisher.try_publish(payload).status == MessageStatus::DROPPED_NEWEST);
            const auto stats = receiver.stats();
            require(stats.published_messages == 2 && stats.dropped_newest == 1);
            for (std::uint64_t sequence = 1; sequence <= 2; ++sequence) {
                std::array<std::byte, 1> received{};
                const auto result = receiver.try_receive(received);
                require(result.status == MessageStatus::MESSAGE && result.sequence == sequence && result.size == payload.size());
                require(received == payload);
                require(receiver.acknowledge(sequence) == MessageStatus::ACKNOWLEDGED);
            }
        }
        Channel::unlink(name);
        created = false;
        for (const auto policy : {BackpressurePolicy::BLOCK, BackpressurePolicy::SPIN_WAIT, BackpressurePolicy::HYBRID}) {
            {
                ChannelConfig config;
                config.capacity = 2;
                config.max_subscribers = 1;
                config.backpressure.policy = policy;
                config.backpressure.timeout = std::chrono::milliseconds{5};
                if (policy == BackpressurePolicy::HYBRID)
                    config.backpressure.spin_duration = std::chrono::microseconds{20};
                auto publisher = Channel::create(name, config);
                created = true;
                auto receiver = Channel::open(name);
                receiver.claim_subscriber("wait-example");
                publisher.claim_publisher();
                const std::array payload{std::byte{7}};
                require(publisher.publish(payload).status == MessageStatus::PUBLISHED);
                require(publisher.publish(payload).status == MessageStatus::PUBLISHED);
                require(publisher.try_publish(payload).status == MessageStatus::BUFFER_FULL);
                require(publisher.publish(payload).status == MessageStatus::TIMEOUT);
                std::array<std::byte, 1> received{};
                const auto result = receiver.try_receive(received);
                require(result.status == MessageStatus::MESSAGE && result.sequence == 1 && result.size == payload.size() && received == payload);
                require(receiver.acknowledge(result.sequence) == MessageStatus::ACKNOWLEDGED);
                const auto resumed = publisher.publish(payload);
                require(resumed.status == MessageStatus::PUBLISHED && resumed.sequence == 3);
                const auto totals = receiver.stats();
                require(totals.published_messages == 3 && totals.dropped_newest == 0);
            }
            Channel::unlink(name);
            created = false;
        }
        std::cout << "Installed SwiftRing: BLOCK, SPIN_WAIT, and HYBRID timeout preserve backlog and ACK permits progress.\n";
        std::cout << "Installed SwiftRing: published 2, dropped 1, received and ACKed 2.\n";
        return 0;
    } catch (const std::exception& error) {
        if (created) {
            try { Channel::unlink(name); } catch (...) { /* Preserve original failure. */ }
        }
        std::cerr << error.what() << '\n';
        return 1;
    }
}
