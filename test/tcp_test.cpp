#include "nexio/async/io.hpp"
#include "nexio/async/loop.hpp"
#include "nexio/tcp/socket.hpp"
#include "nexio/util/expected.hpp"
#include <arpa/inet.h>
#include <array>
#include <cerrno>
#include <cstddef>
#include <cstdio>
#include <format>
#include <poll.h>
#include <stdexcept>
#include <string_view>
#include <system_error>
#include <utility>

namespace {
using nexio::tcp::Address;
using nexio::tcp::Socket;

void check(bool condition, const char *message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

template <typename T>
T require(nexio::util::Expected<T> result, const char *operation) {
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
            Socket{}.close(fd_);
        }
    }

    int get() const {
        return fd_;
    }

    void close() {
        require(Socket{}.close(std::exchange(fd_, -1)), "close");
    }

  private:
    int fd_;
};

void test_address() {
    const Address loopback{8080};
    const Address wildcard{0, false};
    check(Address::parse("127.0.0.1", 8080) == loopback,
          "wrong loopback address");
    check(Address::parse("0.0.0.0", 0) == wildcard, "wrong wildcard address");

    const auto parsed = Address::parse("1.2.128.255", 65535);
    check(parsed.has_value(), "could not parse a valid IPv4 address");
    const auto native = parsed->to_sockaddr_in();
    in_addr expected_ip{};
    check(::inet_pton(AF_INET, "1.2.128.255", &expected_ip) == 1,
          "inet_pton failed");
    check(native.sin_family == AF_INET && native.sin_port == htons(65535) &&
              native.sin_addr.s_addr == expected_ip.s_addr,
          "sockaddr_in has incorrect network byte order or family");
    check(Address{native} == *parsed && parsed->port() == 65535 &&
              parsed->ip() == "1.2.128.255",
          "IPv4 address did not round-trip through sockaddr_in");
    check(Address{loopback.to_sockaddr_in()}.port() == 8080 &&
              loopback.to_sockaddr_in().sin_port == htons(8080),
          "port did not round-trip in network byte order");
    check(parsed->to_formatted_string() == "1.2.128.255:65535" &&
              std::format("{}", *parsed) == "1.2.128.255:65535",
          "unexpected IPv4 endpoint formatting");

    for (std::string_view ip : {"",
                                "127.0.1",
                                "127.0.0.1.2",
                                "127..0.1",
                                "256.0.0.1",
                                "127.0.0.256",
                                "127.00.0.1",
                                "+1.0.0.1",
                                " 1.0.0.1",
                                "127.0.0.1 ",
                                "::1"}) {
        const auto result = Address::parse(ip, 80);
        check(!result &&
                  result.error() == nexio::util::make_error_code(
                                        nexio::util::Error::InvalidAddress),
              "invalid IPv4 did not return InvalidAddress");
    }
}

bool has_fd_flag(int fd, int command, int flag) {
    const int flags = ::fcntl(fd, command);
    check(flags != -1, "fcntl failed");
    return (flags & flag) != 0;
}

void check_fd_flags(int fd) {
    check(has_fd_flag(fd, F_GETFL, O_NONBLOCK), "socket is blocking");
    check(has_fd_flag(fd, F_GETFD, FD_CLOEXEC), "socket lacks close-on-exec");
}

void test_socket_options() {
    Socket socket;
    Fd fd{require(socket.socket(), "socket")};
    check_fd_flags(fd.get());
    require(socket.set_non_blocking(fd.get(), false), "clear O_NONBLOCK");
    check(!has_fd_flag(fd.get(), F_GETFL, O_NONBLOCK), "O_NONBLOCK still set");
    require(socket.set_non_blocking(fd.get()), "set O_NONBLOCK");
    check_fd_flags(fd.get());

    struct Option {
        nexio::util::Expected<> (*set)(int, bool);
        int level;
        int name;
        const char *label;
    };
    for (const auto &option : {
             Option{&Socket::set_reuse_addr,
                    SOL_SOCKET,
                    SO_REUSEADDR,
                    "SO_REUSEADDR"},
             Option{&Socket::set_keep_alive,
                    SOL_SOCKET,
                    SO_KEEPALIVE,
                    "SO_KEEPALIVE"},
             Option{&Socket::set_no_delay,
                    IPPROTO_TCP,
                    TCP_NODELAY,
                    "TCP_NODELAY"},
         }) {
        for (const bool on : {true, false}) {
            require(option.set(fd.get(), on), option.label);
            int value = -1;
            socklen_t size = sizeof(value);
            check(::getsockopt(
                      fd.get(), option.level, option.name, &value, &size) == 0,
                  "getsockopt failed");
            check(value == static_cast<int>(on), option.label);
        }
    }

    const int closed_fd = fd.get();
    fd.close();
    check(::fcntl(closed_fd, F_GETFD) == -1 && errno == EBADF,
          "close did not release the descriptor");
    const auto result = socket.check_socket_error(closed_fd);
    check(!result &&
              result.error() == nexio::util::make_error_code(
                                    nexio::util::Error::InvalidOperation),
          "bad descriptor did not report InvalidOperation");
}

void wait_ready(int fd, short events) {
    pollfd ready{fd, events, 0};
    check(::poll(&ready, 1, 2000) == 1,
          "TCP readiness wait failed or timed out");
    check(ready.revents & (events | POLLERR | POLLHUP),
          "unexpected TCP readiness event");
}

nexio::async::Task<> receive(int fd, std::string_view expected) {
    std::array<char, 16> bytes{};
    std::size_t received = 0;
    while (received < expected.size()) {
        const auto count =
            require(co_await nexio::async::read(
                        fd, bytes.data() + received, bytes.size() - received),
                    "async TCP read");
        check(count != 0, "TCP stream ended in the middle of a message");
        received += count;
    }
    check(std::string_view(bytes.data(), received) == expected,
          "wrong TCP payload");
}

nexio::async::Task<> exchange_data(int client, int server) {
    const std::string_view request{"nexio\0tcp", 9};
    const std::string_view response{"reply"};
    check(require(co_await nexio::async::write(
                      client, request.data(), request.size()),
                  "async TCP request write") == request.size(),
          "incomplete TCP request write");
    co_awaits receive(server, request);

    require(Socket{}.shutdown(client), "shutdown(SHUT_WR)");
    char byte{};
    check(require(co_await nexio::async::read(server, &byte, 1),
                  "async TCP EOF read") == 0,
          "peer did not receive EOF after half-close");
    check(require(co_await nexio::async::write(
                      server, response.data(), response.size()),
                  "async TCP response write") == response.size(),
          "incomplete TCP response write");
    co_awaits receive(client, response);
}

void test_loopback() {
    Socket socket;
    Fd listener{require(socket.socket(), "listener socket")};
    require(socket.bind(listener.get(), Address{0}),
            "bind listener to loopback");
    require(socket.listen(listener.get()), "listen");
    const auto endpoint =
        require(socket.get_socket_name(listener.get()), "getsockname");
    check(endpoint.ip() == "127.0.0.1" && endpoint.port() != 0,
          "listener did not get an ephemeral loopback port");

    Address accepted_peer;
    const auto pending = socket.accept(listener.get(), &accepted_peer);
    check(!pending && pending.error() == std::errc::operation_would_block,
          "accept without queued connections did not report EAGAIN");

    Fd client{require(socket.socket(), "client socket")};
    require(socket.connect(client.get(), endpoint),
            "initiate loopback connect");
    wait_ready(client.get(), POLLOUT);
    require(socket.check_socket_error(client.get()),
            "complete loopback connect");

    wait_ready(listener.get(), POLLIN);
    Fd server{require(socket.accept(listener.get(), &accepted_peer), "accept")};
    check_fd_flags(server.get());

    const auto client_local =
        require(socket.get_socket_name(client.get()), "client local");
    check(client_local.ip() == "127.0.0.1" && client_local.port() != 0,
          "client did not get an ephemeral loopback port");
    check(accepted_peer == client_local &&
              require(socket.get_peer_name(server.get()), "server peer") ==
                  client_local,
          "accepted peer address disagrees with client local address");
    check(require(socket.get_peer_name(client.get()), "client peer") ==
                  endpoint &&
              require(socket.get_socket_name(server.get()), "server local") ==
                  endpoint,
          "connected endpoints disagree with listener address");

    auto &loop = nexio::async::detail::Loop::current();
    require(nexio::async::spawn(exchange_data(client.get(), server.get())),
            "spawn");
    require(loop.run_until_idle(), "Loop::run_until_idle");
}

void test_connection_refused() {
    Socket socket;
    Fd bound{require(socket.socket(), "bound socket")};
    require(socket.bind(bound.get(), Address{0}), "reserve non-listening port");
    const auto endpoint =
        require(socket.get_socket_name(bound.get()), "getsockname");

    Fd client{require(socket.socket(), "client socket")};
    const auto started = socket.connect(client.get(), endpoint);
    check(started.has_value(), "non-blocking connect failed before SO_ERROR");
    wait_ready(client.get(), POLLOUT);
    const auto result = socket.check_socket_error(client.get());
    check(!result && result.error() == std::errc::connection_refused,
          "SO_ERROR did not report ECONNREFUSED");
}
} // namespace

int main(int argc, char **argv) {
    try {
        const std::string_view suite = argc == 2 ? argv[1] : "all";
        if (argc > 2 ||
            (suite != "all" && suite != "address" && suite != "socket")) {
            std::fprintf(stderr, "usage: tcp_test [address|socket]\n");
            return 2;
        }
        if (suite == "all" || suite == "address") {
            test_address();
        }
        if (suite == "all" || suite == "socket") {
            test_socket_options();
            test_loopback();
            test_connection_refused();
        }
    } catch (const std::exception &error) {
        std::fprintf(stderr, "%s\n", error.what());
        return 1;
    }
}
