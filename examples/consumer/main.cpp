#include <swiftring/config.hpp>
#include <iostream>
int main() {
    const swiftring::ChannelConfig config{};
    if (swiftring::validate(config) != swiftring::ConfigError::NONE) return 1;
    std::cout << "SwiftRing linked successfully; default configuration is valid.\n";
}
