#include "vexio/async/io.hpp"
#include "vexio/async/sleep.hpp"
#include "vexio/net/stream.hpp"
#include "vexio/util/expected.hpp"
#include "vexio/util/unique_fd.hpp"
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
#include <sys/mman.h>
#include <sys/socket.h>
#include <system_error>
#include <unistd.h>
#include <utility>

namespace {
using vexio::async::Loop;
using vexio::async::Task;
using vexio::net::Stream;
using vexio::tcp::Address;
using vexio::tcp::Socket;
using vexio::util::Expected;
using vexio::util::UniqueFd;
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

std::array<UniqueFd, 2> socket_pair() {
    int fds[2];
    check(::socketpair(
              AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0, fds) == 0,
          "socketpair failed");
    return {UniqueFd{fds[0]}, UniqueFd{fds[1]}};
}

Stream create_stream(UniqueFd &fd) {
    return require(Stream::create(std::move(fd)), "create stream");
}

template <typename T>
Task<> capture(Task<Expected<T>> task, std::optional<Expected<T>> &result) {
    result.emplace(co_await std::move(task));
}

template <typename T>
Expected<T> run(Task<Expected<T>> task) {
    auto &loop = Loop::current();
    std::optional<Expected<T>> result;
    require(vexio::async::spawn(loop, capture(std::move(task), result)),
            "spawn");
    require(loop.run(), "Loop::run");
    return std::move(result.value());
}

Task<> cancel_if_pending(vexio::async::TaskId id,
                         const std::optional<Expected<>> &result,
                         bool &cancelled) {
    require(co_await vexio::async::sleep_for(100ms), "stream test timer");
    if (!result) {
        cancelled = Loop::current().cancel(id);
    }
}

Expected<> run_with_cancellation(Task<Expected<>> task, bool &cancelled) {
    auto &loop = Loop::current();
    std::optional<Expected<>> result;
    const auto id = require(
        vexio::async::spawn(loop, capture(std::move(task), result)), "spawn");
    require(vexio::async::spawn(loop, cancel_if_pending(id, result, cancelled)),
            "spawn");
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
    return !result && result.error() == vexio::util::make_error_code(
                                            vexio::util::Error::Cancelled);
}

void test_close() {
    check(!Stream::create(UniqueFd{}), "create accepted invalid fd");
    auto sockets = socket_pair();
    const int fd = sockets[0].get();
    auto stream = create_stream(sockets[0]);
    const int duplicate = stream.write_fd;
    check(fd == stream.read_fd && fd != duplicate, "wrong fd ownership");
    const int flags = ::fcntl(fd, F_GETFL);
    check(flags >= 0 && (flags & O_NONBLOCK) != 0, "fd is blocking");

    {
        auto moved = std::move(stream);
        check(moved.read_fd == fd && moved.write_fd == duplicate &&
                  !fd_closed(fd) && !fd_closed(duplicate),
              "move did not transfer fd ownership");
    }
    check(fd_closed(fd) && fd_closed(duplicate), "destructor leaked an fd");
}

void test_two_fds() {
    auto sockets = socket_pair();
    const int reader = sockets[0].get();
    UniqueFd writer{::fcntl(reader, F_DUPFD_CLOEXEC, 0)};
    const int duplicate = writer.get();
    check(duplicate >= 0, "failed to duplicate socket");
    {
        auto stream = Stream::create(std::move(sockets[0]), std::move(writer));
        check(stream.read_fd == reader && stream.write_fd == duplicate,
              "stream did not adopt both descriptors");
    }
    check(fd_closed(reader) && fd_closed(duplicate),
          "destructor did not close both descriptors");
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
        require(vexio::async::spawn(loop, capture(stream.read(), result)),
                "spawn");
        require(loop.run_once(), "Loop::run_once"); // Submit Stream::read().
        require(loop.run_once(),
                "Loop::run_once"); // Let it register its fd wait.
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
            require(co_await vexio::async::read(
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
    require(vexio::async::spawn(loop, capture(std::move(task), result)),
            "spawn");
    require(vexio::async::spawn(loop, drain_exact(sockets[1].get(), output)),
            "spawn");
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

UniqueFd make_file(std::string_view data) {
    UniqueFd file{::memfd_create("stream_test", MFD_CLOEXEC)};
    check(file >= 0, "memfd_create failed");
    check(::write(file, data.data(), data.size()) ==
              static_cast<ssize_t>(data.size()),
          "file write failed");
    return file;
}

void test_send_file() {
    auto sockets = socket_pair();
    auto stream = create_stream(sockets[0]);
    shrink_send_queue(stream);
    std::string data(512 * 1024 + 17, '\0');
    for (std::size_t i = 0; i < data.size(); ++i) {
        data[i] = static_cast<char>(i % 251);
    }
    auto file = make_file(data);
    const int fd = file.get();
    stream.write_buf.append("head"sv);
    // 文件后续增长的部分不得超过已承诺的发送长度。
    data.pop_back();
    std::string output(4 + data.size(), '\0');
    std::optional<Expected<>> result;
    auto &loop = Loop::current();
    auto task = stream.send_file(std::move(file), data.size());
    require(vexio::async::spawn(loop, capture(std::move(task), result)),
            "spawn");
    require(vexio::async::spawn(loop, drain_exact(sockets[1], output)),
            "spawn");
    require(loop.run(), "Loop::run");
    require(std::move(result.value()), "send_file with backpressure");
    check(output == "head" + data && recv_available(sockets[1]).empty(),
          "send_file sent incorrect bytes");
    check(fd_closed(fd), "send_file leaked its source fd");
}

void test_send_file_short_source() {
    auto sockets = socket_pair();
    auto stream = create_stream(sockets[0]);
    auto file = make_file("abc");
    const int fd = file.get();
    auto result = run(stream.send_file(std::move(file), 4));
    check(!result &&
              result.error() == vexio::util::make_error_code(
                                    vexio::util::Error::InsufficientData),
          "short source did not report early EOF");
    check(recv_available(sockets[1]) == "abc" && fd_closed(fd),
          "short source leaked fd or corrupted bytes");
}

void test_cancel_send_file() {
    auto sockets = socket_pair();
    auto stream = create_stream(sockets[0]);
    shrink_send_queue(stream);
    constexpr std::size_t size = 512 * 1024;
    auto file = make_file(std::string(size, 'a'));
    const int fd = file.get();
    bool cancelled = false;
    auto result = run_with_cancellation(stream.send_file(std::move(file), size),
                                        cancelled);
    check(cancelled && was_cancelled(result), "send_file ignored cancellation");
    check(fd_closed(fd), "cancelled send_file leaked its source fd");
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
    require(vexio::async::spawn(loop, capture(stream.shutdown(), result)),
            "spawn");
    require(vexio::async::spawn(loop, drain_exact(sockets[1].get(), output)),
            "spawn");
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
    UniqueFd listener{require(Socket::socket(), "create listener")};
    require(Socket::bind(listener.get(), Address{0}), "bind to loopback");
    require(Socket::listen(listener.get()), "listen");
    const auto address =
        require(Socket::get_socket_name(listener.get()), "listener address");

    UniqueFd client{require(Socket::socket(), "create client")};
    require(Socket::connect(client.get(), address), "connect");
    wait_ready(client.get(), POLLOUT);
    require(Socket::check_socket_error(client.get()), "complete connect");
    wait_ready(listener.get(), POLLIN);
    UniqueFd server{require(Socket::accept(listener.get()), "accept")};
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
    require(vexio::async::spawn(loop, drain_exact(client.get(), reply)),
            "spawn");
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
        {"create, move and destruction", test_close},
        {"adopt two descriptors", test_two_fds},
        {"immediate read with embedded NUL", test_read_immediate},
        {"read after epoll wait and reuse", test_read_wait_and_reuse},
        {"orderly EOF returns zero", test_read_orderly_eof},
        {"write and both write_many paths", test_small_writes},
        {"large write under backpressure", [] { test_large_write(false); }},
        {"large write_many under backpressure", [] { test_large_write(true); }},
        {"write propagates cancellation", [] { test_cancel_write(false); }},
        {"write_many propagates cancellation", [] { test_cancel_write(true); }},
        {"send_file under backpressure", test_send_file},
        {"send_file reports early EOF", test_send_file_short_source},
        {"send_file propagates cancellation", test_cancel_send_file},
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
