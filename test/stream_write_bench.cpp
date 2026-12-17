#include "vexio/net/stream.hpp"
#include <cstddef>
#include <cstdio>
#include <fcntl.h>
#include <stdexcept>
#include <sys/epoll.h>
#include <system_error>
#include <unistd.h>

namespace {
std::size_t poll_count = 0;

using vexio::detail::Stream;

vexio::Task<>
write_messages(Stream &stream, std::size_t count, std::size_t &completed) {
    for (; completed < count; ++completed) {
        const auto result = co_await stream.write("x");
        if (!result) {
            throw std::system_error(result.error(), "Stream::write");
        }

        // Drain the pipe after each write to keep this on the direct-write
        // path.
        char data;
        if (::read(stream.read_fd, &data, 1) != 1 || data != 'x') {
            throw std::runtime_error("wrong benchmark payload");
        }
    }
}
} // namespace

extern "C" int __real_epoll_wait(int, epoll_event *, int, int);

// The target links with --wrap=epoll_wait to count polls without tracing.
extern "C" int
__wrap_epoll_wait(int fd, epoll_event *events, int max_events, int timeout) {
    ++poll_count;
    return __real_epoll_wait(fd, events, max_events, timeout);
}

int main() {
    int fds[2];
    if (::pipe2(fds, O_CLOEXEC | O_NONBLOCK) != 0) {
        std::perror("pipe2");
        return 1;
    }
    auto stream = Stream::create(fds[0], fds[1]);
    if (!stream) {
        const auto message = stream.error().message();
        std::fprintf(stderr, "create stream: %s\n", message.c_str());
        ::close(fds[0]);
        ::close(fds[1]);
        return 1;
    }

    constexpr std::size_t count = 10000;
    std::size_t completed = 0;
    auto &loop = vexio::Loop::current();
    try {
        if (auto submitted =
                vexio::spawn(loop, write_messages(*stream, count, completed));
            !submitted) {
            std::fprintf(
                stderr, "spawn: %s\n", submitted.error().message().c_str());
            return 1;
        }
        if (auto result = loop.run(); !result) {
            std::fprintf(
                stderr, "Loop::run: %s\n", result.error().message().c_str());
            return 1;
        }
    } catch (const std::exception &error) {
        std::fprintf(stderr, "benchmark failed: %s\n", error.what());
        return 1;
    }

    std::printf("writes=%zu epoll_waits=%zu\n", completed, poll_count);
    return completed != count;
}
