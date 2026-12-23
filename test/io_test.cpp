#include "vexio/async/io.hpp"
#include "vexio/async/loop.hpp"
#include "vexio/util/expected.hpp"
#include <chrono>
#include <cstdio>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>

using namespace std::chrono_literals;

vexio::async::Task<>
reader(int fd, char *buf, size_t n, vexio::util::Expected<size_t> &result) {
    result = co_await vexio::async::read(fd, buf, n);
}

int main() {
    int sv[2];
    if (::socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK, 0, sv) == -1) {
        std::perror("socketpair");
        return 1;
    }

    char buf[128]{};
    vexio::util::Expected<size_t> result;
    auto &loop = vexio::async::Loop::current();
    if (auto submitted =
            vexio::async::spawn(reader(sv[0], buf, sizeof(buf) - 1, result));
        !submitted) {
        std::fprintf(
            stderr, "spawn: %s\n", submitted.error().message().c_str());
        ::close(sv[0]);
        ::close(sv[1]);
        return 1;
    }

    vexio::util::Expected<> writer_result;
    auto th = std::thread{[&]() {
        std::this_thread::sleep_for(3s);
        auto &writer_loop = vexio::async::Loop::current();
        auto submitted =
            vexio::async::spawn(vexio::async::write(sv[1], "hello vexio!", 12));
        writer_result = submitted ? writer_loop.run_until_idle()
                                  : vexio::util::Unexpected{submitted.error()};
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
