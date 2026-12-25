#include "nexio/async/io.hpp"
#include "nexio/async/loop.hpp"
#include "nexio/util/expected.hpp"
#include <chrono>
#include <cstdio>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>

using namespace std::chrono_literals;

nexio::async::Task<>
reader(int fd, char *buf, size_t n, nexio::util::Expected<size_t> &result) {
    result = co_await nexio::async::read(fd, buf, n);
}

int main() {
    int sv[2];
    if (::socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK, 0, sv) == -1) {
        std::perror("socketpair");
        return 1;
    }

    char buf[128]{};
    nexio::util::Expected<size_t> result;
    auto &loop = nexio::async::detail::Loop::current();
    if (auto submitted =
            nexio::async::spawn(reader(sv[0], buf, sizeof(buf) - 1, result));
        !submitted) {
        std::fprintf(
            stderr, "spawn: %s\n", submitted.error().message().c_str());
        ::close(sv[0]);
        ::close(sv[1]);
        return 1;
    }

    nexio::util::Expected<> writer_result;
    auto th = std::thread{[&]() {
        std::this_thread::sleep_for(3s);
        auto &writer_loop = nexio::async::detail::Loop::current();
        auto submitted =
            nexio::async::spawn(nexio::async::write(sv[1], "hello nexio!", 12));
        writer_result = submitted ? writer_loop.run_until_idle()
                                  : nexio::util::Unexpected{submitted.error()};
        if (!writer_result) {
            ::shutdown(sv[1], SHUT_WR);
        }
    }};

    auto reader_result = loop.run_until_idle();
    th.join();
    ::close(sv[0]);
    ::close(sv[1]);

    if (!writer_result || !reader_result) {
        const auto &error = !writer_result ? writer_result : reader_result;
        std::fprintf(stderr,
                     "Loop::run_until_idle: %s\n",
                     error.error().message().c_str());
        return 1;
    }
    if (!result) {
        std::fprintf(stderr, "read: %s\n", result.error().message().c_str());
        return 1;
    }
    std::printf("buf=[%s] len=%zu\n", buf, *result);
}
