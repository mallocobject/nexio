#include "vexio/async/io.hpp"
#include "vexio/async/sleep.hpp"
#include "vexio/net/stream.hpp"
#include <array>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <cstdio>
#include <fcntl.h>
#include <iterator>
#include <optional>
#include <poll.h>
#include <stdexcept>
#include <string>
#include <string_view>
#include <sys/socket.h>
#include <system_error>
#include <unistd.h>
#include <utility>

namespace {
using vexio::Expected;
using vexio::Loop;
using vexio::Task;
using vexio::detail::Address;
using vexio::detail::Socket;
using vexio::detail::Stream;
using namespace std::chrono_literals;
using namespace std::string_view_literals;

void check(bool condition, const char *message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

template <typename T>
T require(Expected<T> result, const char *operation) {
    if (!result) {
        throw std::system_error(result.error(), operation);
    }
    return std::move(result).value();
}

class Fd {
  public:
    explicit Fd(int fd) : fd_(fd) {
    }

    Fd(const Fd &) = delete;
    Fd &operator=(const Fd &) = delete;

    ~Fd() {
        if (fd_ >= 0) {
            (void)Socket::close(fd_);
        }
    }

    int get() const {
        return fd_;
    }

    int release() {
        return std::exchange(fd_, -1);
    }

  private:
    int fd_;
};

std::array<Fd, 2> socket_pair() {
    int fds[2];
    check(::socketpair(
              AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0, fds) == 0,
          "socketpair failed");
    return {Fd{fds[0]}, Fd{fds[1]}};
}

Stream create_stream(Fd &fd) {
    auto stream = require(Stream::create(fd.get()), "create stream");
    (void)fd.release();
    return stream;
}

template <typename T>
Task<> capture(Task<Expected<T>> task, std::optional<Expected<T>> &result) {
    result.emplace(co_await std::move(task));
}

template <typename T>
Expected<T> run(Task<Expected<T>> task) {
    auto &loop = Loop::current();
    std::optional<Expected<T>> result;
    require(vexio::spawn(loop, capture(std::move(task), result)), "spawn");
    require(loop.run(), "Loop::run");
    return std::move(result.value());
}

Task<> cancel_if_pending(vexio::TaskId id,
                         const std::optional<Expected<>> &result,
                         bool &cancelled) {
    require(co_await vexio::sleep_for(100ms), "stream test timer");
    if (!result) {
        cancelled = Loop::current().cancel(id);
    }
}

Expected<> run_with_cancellation(Task<Expected<>> task, bool &cancelled) {
    auto &loop = Loop::current();
    std::optional<Expected<>> result;
    const auto id = require(vexio::spawn(loop, capture(std::move(task), result)), "spawn");
    require(vexio::spawn(loop, cancel_if_pending(id, result, cancelled)), "spawn");
    require(loop.run(), "Loop::run");
    return std::move(result.value());
}

void send_exact(int fd, std::string_view data) {
    const auto count = ::send(fd, data.data(), data.size(), MSG_NOSIGNAL);
    check(count == static_cast<ssize_t>(data.size()), "short peer send");
}

std::string recv_available(int fd) {
    std::string result;
    std::array<char, 8192> bytes;
    for (;;) {
        const auto count = ::recv(fd, bytes.data(), bytes.size(), MSG_DONTWAIT);
        if (count == 0 || (count < 0 && errno == EAGAIN)) {
            return result;
        }
        check(count > 0, "peer receive failed");
        result.append(bytes.data(), static_cast<std::size_t>(count));
    }
}

void expect_eof(int fd) {
    char byte;
    check(::recv(fd, &byte, 1, MSG_DONTWAIT) == 0, "peer did not receive EOF");
}

bool fd_closed(int fd) {
    return ::fcntl(fd, F_GETFD) == -1 && errno == EBADF;
}

bool was_cancelled(const Expected<> &result) {
    return !result &&
           result.error() == vexio::make_error_code(vexio::Error::Cancelled);
}

void test_close() {
    check(!Stream::create(-1), "create accepted invalid fd");
    auto sockets = socket_pair();
    const int fd = sockets[0].get();
    auto stream = create_stream(sockets[0]);
    const int duplicate = stream.write_fd;
    check(fd == stream.read_fd && fd != duplicate, "wrong fd ownership");
    const int flags = ::fcntl(fd, F_GETFL);
    check(flags >= 0 && (flags & O_NONBLOCK) != 0, "fd is blocking");

    auto moved = std::move(stream);
    require(stream.close(), "close moved-from stream");
    check(!fd_closed(fd) && !fd_closed(duplicate),
          "move did not transfer fd ownership");
    require(moved.close(), "close stream");
    check(fd_closed(fd) && fd_closed(duplicate), "close leaked an fd");
    require(moved.close(), "repeat close");
}

void test_shared_fd() {
    auto sockets = socket_pair();
    const int fd = sockets[0].get();
    {
        auto stream = require(Stream::create(fd, fd), "create with shared fd");
        (void)sockets[0].release();
    }
    check(fd_closed(fd), "destructor did not close shared fd");
}

void test_read_immediate() {
    auto sockets = socket_pair();
    auto stream = create_stream(sockets[0]);
    constexpr auto data = "a\0b"sv;
    send_exact(sockets[1].get(), data);
    check(require(run(stream.read()), "read") == data.size() &&
              stream.read_buf.peek_string() == data,
          "wrong incoming bytes");
}

void test_read_wait_and_reuse() {
    auto sockets = socket_pair();
    auto stream = create_stream(sockets[0]);
    auto &loop = Loop::current();
    for (const auto text : {"first"sv, "second"sv}) {
        std::optional<Expected<std::size_t>> result;
        require(vexio::spawn(loop, capture(stream.read(), result)), "spawn");
        require(loop.run_once(), "Loop::run_once"); // Submit Stream::read().
        require(loop.run_once(), "Loop::run_once"); // Let it register its fd wait.
        const bool waited = !result;
        send_exact(sockets[1].get(), text);
        require(loop.run(), "Loop::run");
        check(waited, "read finished before the peer provided data");
        check(require(std::move(result.value()), "read after wait") ==
                      text.size() &&
                  stream.read_buf.retrieve_string(text.size()) == text,
              "wrong bytes after waiting");
    }
}

void test_read_orderly_eof() {
    auto sockets = socket_pair();
    auto stream = create_stream(sockets[0]);
    send_exact(sockets[1].get(), "tail");
    require(Socket::shutdown(sockets[1].get()), "peer half-close");
    check(require(run(stream.read()), "read before EOF") == 4,
          "tail bytes missing before EOF");
    check(require(run(stream.read()), "read orderly EOF") == 0,
          "EOF should return zero");
    check(stream.read_buf.retrieve_string(4) == "tail",
          "EOF changed buffered bytes");
}

void test_small_writes() {
    auto sockets = socket_pair();
    auto stream = create_stream(sockets[0]);
    require(run(stream.write("a\0b"sv)), "write");
    const std::array short_parts = {"one"sv, ""sv, "two"sv};
    require(run(stream.write_many(short_parts)), "write_many direct");
    const std::array long_parts = {
        "0"sv, "1"sv, "2"sv, "3"sv, "4"sv, "5"sv, "6"sv, "7"sv, "8"sv};
    require(run(stream.write_many(long_parts)), "write_many buffered");
    check(recv_available(sockets[1].get()) == "a\0bonetwo012345678"sv,
          "write bytes or order changed");
    check(stream.write_buf.readable_bytes() == 0, "pending output");
}

void shrink_send_queue(const Stream &stream) {
    const int size = 4096;
    check(::setsockopt(
              stream.write_fd, SOL_SOCKET, SO_SNDBUF, &size, sizeof(size)) == 0,
          "set SO_SNDBUF failed");
}

Task<> drain_exact(int fd, std::string &output) {
    std::size_t used = 0;
    while (used < output.size()) {
        const auto count =
            require(co_await vexio::read(
                        fd, output.data() + used, output.size() - used),
                    "peer async read");
        check(count > 0, "peer got early EOF");
        used += count;
    }
}

void test_large_write(bool vectored) {
    auto sockets = socket_pair();
    auto stream = create_stream(sockets[0]);
    shrink_send_queue(stream);
    const std::string first(65536, 'a');
    const std::string second(65536, 'b');
    const std::string expected = first + second;
    const std::array parts = {std::string_view(first),
                              std::string_view(second)};
    std::string output(expected.size(), '\0');
    std::optional<Expected<>> result;
    auto &loop = Loop::current();
    auto task = vectored ? stream.write_many(parts) : stream.write(expected);
    require(vexio::spawn(loop, capture(std::move(task), result)), "spawn");
    require(vexio::spawn(loop, drain_exact(sockets[1].get(), output)), "spawn");
    require(loop.run(), "Loop::run");
    require(std::move(result.value()), "write with backpressure");
    check(output == expected && stream.write_buf.readable_bytes() == 0,
          "backpressure changed or lost data");
}

void test_cancel_write(bool vectored) {
    auto sockets = socket_pair();
    auto stream = create_stream(sockets[0]);
    shrink_send_queue(stream);
    const std::string data(262144, 'a');
    const std::array parts = {std::string_view(data)};
    bool cancelled = false;
    auto task = vectored ? stream.write_many(parts) : stream.write(data);
    auto result = run_with_cancellation(std::move(task), cancelled);
    check(cancelled, "test did not get a blocked write to cancel");
    check(was_cancelled(result), "blocked write did not return Cancelled");
    check(stream.write_buf.readable_bytes() > 0,
          "cancelled write lost the remaining bytes");
}

void test_half_close() {
    auto sockets = socket_pair();
    auto stream = create_stream(sockets[0]);
    require(run(stream.write("request")), "write before half-close");
    require(run(stream.shutdown()), "shutdown");
    check(recv_available(sockets[1].get()) == "request",
          "payload missing before EOF");
    expect_eof(sockets[1].get());
    send_exact(sockets[1].get(), "reply");
    check(require(run(stream.read()), "read after half-close") == 5 &&
              stream.read_buf.peek_string() == "reply",
          "read direction stopped after half-close");
}

void test_half_close_full_kernel_queue() {
    auto sockets = socket_pair();
    auto stream = create_stream(sockets[0]);
    shrink_send_queue(stream);
    const std::string block(262144, 'k');
    std::size_t sent = 0;
    for (;;) {
        const auto count =
            ::send(stream.write_fd, block.data(), block.size(), MSG_NOSIGNAL);
        if (count < 0 && errno == EAGAIN) {
            break;
        }
        check(count > 0, "failed to fill the kernel send queue");
        sent += static_cast<std::size_t>(count);
    }
    check(sent > 0 && stream.write_buf.readable_bytes() == 0,
          "test did not fill just the kernel send queue");
    bool cancelled = false;
    const auto result = run_with_cancellation(stream.shutdown(), cancelled);
    check(!cancelled,
          "shutdown waited for EPOLLOUT with an empty write buffer");
    require(result, "shutdown with full kernel queue");
    check(recv_available(sockets[1].get()) == std::string(sent, 'k'),
          "half-close lost queued data");
    expect_eof(sockets[1].get());
}

void test_half_close_flushes_pending_data() {
    auto sockets = socket_pair();
    auto stream = create_stream(sockets[0]);
    shrink_send_queue(stream);
    const std::string expected(131072, 'x');
    stream.write_buf.append(expected);
    std::string output(expected.size(), '\0');
    std::optional<Expected<>> result;
    auto &loop = Loop::current();
    require(vexio::spawn(loop, capture(stream.shutdown(), result)), "spawn");
    require(vexio::spawn(loop, drain_exact(sockets[1].get(), output)), "spawn");
    require(loop.run(), "Loop::run");
    require(std::move(result.value()), "flush and half-close");
    check(output == expected, "peer did not receive all data before EOF");
    expect_eof(sockets[1].get());
    require(run(stream.shutdown()), "repeat half-close");
}

void test_cancel_pending_half_close() {
    auto sockets = socket_pair();
    auto stream = create_stream(sockets[0]);
    shrink_send_queue(stream);
    const int fd = stream.write_fd;
    stream.write_buf.append(std::string(262144, 'a'));
    bool cancelled = false;
    const auto result = run_with_cancellation(stream.shutdown(), cancelled);
    check(cancelled && was_cancelled(result),
          "half-close did not propagate flush cancellation");
    check(stream.write_fd == fd && !fd_closed(fd),
          "cancelled half-close closed the write fd");
}

void wait_ready(int fd, short events) {
    pollfd ready{fd, events, 0};
    check(::poll(&ready, 1, 2000) == 1, "TCP readiness wait failed");
}

void test_tcp_loopback() {
    Fd listener{require(Socket::socket(), "create listener")};
    require(Socket::bind(listener.get(), Address{0}), "bind to loopback");
    require(Socket::listen(listener.get()), "listen");
    const auto address =
        require(Socket::get_socket_name(listener.get()), "listener address");

    Fd client{require(Socket::socket(), "create client")};
    require(Socket::connect(client.get(), address), "connect");
    wait_ready(client.get(), POLLOUT);
    require(Socket::check_socket_error(client.get()), "complete connect");
    wait_ready(listener.get(), POLLIN);
    Fd server{require(Socket::accept(listener.get()), "accept")};
    auto stream = create_stream(server);

    send_exact(client.get(), "request");
    while (stream.read_buf.readable_bytes() < 7) {
        check(require(run(stream.read()), "TCP read") > 0,
              "TCP request ended early");
    }
    check(stream.read_buf.peek_string() == "request", "bad TCP request");
    require(run(stream.write("reply")), "TCP write");
    require(run(stream.shutdown()), "TCP half-close");

    std::string reply(5, '\0');
    auto &loop = Loop::current();
    require(vexio::spawn(loop, drain_exact(client.get(), reply)), "spawn");
    require(loop.run(), "Loop::run");
    check(reply == "reply", "bad TCP reply");
    wait_ready(client.get(), POLLIN);
    expect_eof(client.get());

    require(Socket::shutdown(client.get()), "TCP peer half-close");
    check(require(run(stream.read()), "TCP orderly EOF") == 0,
          "TCP Stream did not return EOF");
}
} // namespace

int main() {
    const struct {
        const char *name;
        void (*run)();
    } cases[]{
        {"create, move, close, repeated close", test_close},
        {"shared fd and destructor", test_shared_fd},
        {"immediate read with embedded NUL", test_read_immediate},
        {"read after epoll wait and reuse", test_read_wait_and_reuse},
        {"orderly EOF returns zero", test_read_orderly_eof},
        {"write and both write_many paths", test_small_writes},
        {"large write under backpressure", [] { test_large_write(false); }},
        {"large write_many under backpressure", [] { test_large_write(true); }},
        {"write propagates cancellation", [] { test_cancel_write(false); }},
        {"write_many propagates cancellation", [] { test_cancel_write(true); }},
        {"half-close preserves read direction", test_half_close},
        {"half-close with a full kernel send queue",
         test_half_close_full_kernel_queue},
        {"half-close flushes pending data and is repeatable",
         test_half_close_flushes_pending_data},
        {"cancelled half-close leaves write fd open",
         test_cancel_pending_half_close},
        {"TCP loopback", test_tcp_loopback},
    };

    int failures = 0;
    for (const auto &test : cases) {
        try {
            test.run();
            std::printf("PASS %s\n", test.name);
        } catch (const std::exception &error) {
            std::printf("FAIL %s: %s\n", test.name, error.what());
            ++failures;
        }
        std::fflush(stdout);
    }
    std::printf(
        "%zu passed, %d failed\n", std::size(cases) - failures, failures);
    return failures != 0;
}
