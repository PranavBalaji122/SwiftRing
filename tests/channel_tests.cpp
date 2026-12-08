#include <swiftring/channel.hpp>
#include <cerrno>
#include <csignal>
#include <cstdint>
#include <fcntl.h>
#include <iostream>
#include <limits>
#include <stdexcept>
#include <string>
#include <system_error>
#include <sys/mman.h>
#include <sys/wait.h>
#include <unistd.h>
using swiftring::Channel;
void require(bool value) { if (!value) throw std::runtime_error("check failed"); }
template<class F> void fails(F action) {
    bool failed = false;
    try { action(); } catch (const std::exception&) { failed = true; }
    require(failed);
}
int main(int argc, char** argv) {
    if (argc == 3) {
        try {
            auto c = Channel::open(argv[2]);
            require(c.config().capacity == 8);
            if (std::string(argv[1]) == "busy") {
                fails([&] { c.claim_publisher(); });
                fails([&] { Channel::unlink(argv[2]); });
            } else { c.claim_publisher(); }
            return 0;
        } catch (...) { return 1; }
    }
    const std::string name = "test_" + std::to_string(getpid());
    const std::string raw = "/swiftring_" + name;
    auto child = [&](const char* mode) {
        const auto pid = fork(); require(pid >= 0);
        if (pid == 0) { execl(argv[0], argv[0], mode, name.c_str(), nullptr); _exit(127); }
        int status = 0; require(waitpid(pid, &status, 0) == pid);
        require(WIFEXITED(status) && WEXITSTATUS(status) == 0);
    };
    try {
        fails([] { auto c = Channel::create("../bad"); });
        fails([&] { auto c = Channel::open(name); });
        swiftring::ChannelConfig config; config.capacity = 8;
        config.max_payload_bytes = 64; config.max_subscribers = 2;
        {
            auto c = Channel::create(name, config);
            require(c.mapped_bytes() == 128 + 128 + 2 * 128 + 8 * 128);
            c.claim_publisher();
            fails([&] { auto duplicate = Channel::create(name, config); });
            auto attached = Channel::open(name);
            require(attached.config().max_payload_bytes == 64);
            fails([&] { attached.claim_publisher(); });
            fails([&] { Channel::unlink(name); });
            child("busy");
            auto moved = std::move(c);
            fails([&] { c.claim_publisher(); });
            require(moved.config().capacity == 8);
        }
        child("available");
        // Independent child owns the publisher role; SIGKILL releases its locks.
        int signal_pipe[2]; require(pipe(signal_pipe) == 0);
        const auto owner = fork(); require(owner >= 0);
        if (owner == 0) {
            close(signal_pipe[0]);
            try {
                auto c = Channel::open(name); c.claim_publisher();
                const char ready = 'R';
                if (write(signal_pipe[1], &ready, 1) != 1) _exit(2);
                for (;;) pause();
            } catch (...) { _exit(3); }
        }
        close(signal_pipe[1]); char ready = 0;
        require(read(signal_pipe[0], &ready, 1) == 1 && ready == 'R');
        close(signal_pipe[0]);
        {
            auto competitor = Channel::open(name);
            fails([&] { competitor.claim_publisher(); });
        }
        require(kill(owner, SIGKILL) == 0);
        int killed_status = 0;
        require(waitpid(owner, &killed_status, 0) == owner);
        require(WIFSIGNALED(killed_status));
        child("available");
        Channel::unlink(name);
        fails([&] { auto c = Channel::open(name); });
        // Simulate creator death before sizing/header publication.
        int fd = shm_open(raw.c_str(), O_CREAT | O_EXCL | O_RDWR, 0600);
        require(fd >= 0); close(fd);
        fails([&] { auto c = Channel::open(name); });
        Channel::unlink(name);
        // Corrupt an immutable ABI field after all handles close.
        { auto c = Channel::create(name, config); }
        fd = shm_open(raw.c_str(), O_RDWR, 0); require(fd >= 0);
        const std::uint64_t bad_version = 999;
        require(pwrite(fd, &bad_version, sizeof(bad_version), 8) == 8); close(fd);
        fails([&] { auto c = Channel::open(name); });
        Channel::unlink(name);
        // Ensure layout arithmetic rejects overflow before creating any object.
        config.max_subscribers = std::numeric_limits<std::size_t>::max();
        fails([&] { auto c = Channel::create(name, config); });
        require(shm_open(raw.c_str(), O_RDWR, 0) == -1 && errno == ENOENT);
        return 0;
    } catch (const std::exception& e) {
        shm_unlink(raw.c_str());
        std::cerr << e.what() << '\n'; return 1;
    }
}
