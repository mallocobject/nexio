#include "vexio/async/when_any.hpp"
#include "vexio/net/server.hpp"
#include "vexio/util/expected.hpp"
#include <array>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstdio>
#include <filesystem>
#include <iterator>
#include <mutex>
#include <poll.h>
#include <set>
#include <stdexcept>
#include <stop_token>
#include <sys/resource.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <thread>
#include <unistd.h>

namespace {
using vexio::async::Loop;
using vexio::async::Task;
using vexio::net::Server;
using vexio::net::Stream;
using vexio::tcp::Address;
using vexio::tcp::Socket;
using vexio::util::Expected;
using vexio::util::UniqueFd;
using namespace std::chrono_literals;

thread_local int accept_error = 0;
thread_local int accepted_count = 0;
std::atomic<bool> fail_epoll{false};
thread_local int polls_before_failure = -1;

void check(bool condition, const char *message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

template <typename T>
T require(Expected<T> result) {
    if (!result) {
        throw std::system_error(result.error());
    }
    return std::move(result).value();
}

auto fd_count() {
    return std::distance(std::filesystem::directory_iterator("/proc/self/fd"),
                         std::filesystem::directory_iterator{});
}

UniqueFd connect_to(int listener) {
    auto address = require(Socket::get_socket_name(listener)).to_sockaddr_in();
    UniqueFd client{::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0)};
    check(::connect(client.get(),
                    reinterpret_cast<sockaddr *>(&address),
                    sizeof(address)) == 0,
          "loopback connect failed");
    require(Socket::set_non_blocking(client.get()));
    return client;
}

ssize_t receive(int fd, char &byte) {
    pollfd pfd{fd, POLLIN, 0};
    check(::poll(&pfd, 1, 2000) == 1, "timed out waiting for data or FIN");
    return ::recv(fd, &byte, 1, 0);
}

struct Listener {
    UniqueFd fd{require(Socket::socket())};

    std::stop_source done{std::nostopstate};

    void start(Task<Expected<>> listener) {
        done = std::stop_source{};
        auto &loop = Loop::current();
        require(
            vexio::async::spawn(loop, std::move(listener), done.get_token()));
        require(loop.run_once());
    }

    void stop() {
        check(done.request_stop(), "listener was already stopped");
        require(Loop::current().run());
    }

    Listener() {
        require(Socket::bind(fd.get(), Address{0}));
        require(Socket::listen(fd.get()));
    }
};

struct TestServer : Server {
    using Server::server_loop;
    int handled = 0;
    bool throw_once = false;
    int hold_until = 0;

    Task<Expected<>> handle_client(Stream &stream) {
        ++handled;
        if (std::exchange(throw_once, false)) {
            while (accepted_count < hold_until) {
                co_awaits vexio::async::sleep_for(1ms);
            }
            throw std::runtime_error("test handler exception");
        }
        co_return co_await stream.write("x");
    }
};

void test_configuration() {
    TestServer server;
    check(!server.start(), "started without listen");
    const auto invalid_loop =
        server.listen(0).loop(0).listen("bad", 80).start();
    check(!invalid_loop &&
              invalid_loop.error() == vexio::util::make_error_code(
                                          vexio::util::Error::InvalidOperation),
          "invalid address overwrote an earlier configuration error");
    TestServer invalid;
    const auto invalid_ip = invalid.listen("127.0.0.256", 80).listen(0).start();
    check(!invalid_ip &&
              invalid_ip.error() == vexio::util::make_error_code(
                                        vexio::util::Error::InvalidAddress),
          "invalid address did not reach start");
    Listener occupied;
    TestServer conflict;
    const auto addr = require(Socket::get_socket_name(occupied.fd.get()));
    auto result = conflict.listen(addr).loop(2).start();
    check(!result && result.error() == std::errc::address_in_use,
          "bind failure did not reach start");
}

void test_loop_failure() {
    TestServer server;
    fail_epoll = true;
    auto result = server.loop(3).listen(0).start();
    check(!result &&
              result.error() == vexio::util::make_error_code(
                                    vexio::util::Error::ResourceExhausted),
          "worker epoll failure did not reach start");
}

Task<> mark_started(bool &started) {
    started = true;
    co_return;
}

void test_prepare_retry() {
    // 使用尚未初始化的线程本地 Loop，主线程的 Loop 已在 main 中准备好。
    std::jthread worker([] {
        auto &loop = Loop::current();
        bool started = false;
        require(vexio::async::spawn(loop, mark_started(started)));
        fail_epoll = true;
        const auto first = loop.run_once();
        check(!first && first.error() == vexio::util::from_errno(EMFILE) &&
                  !started && !loop.is_running(),
              "initialization failure lost the error or consumed the task");
        require(loop.run_once());
        check(started && loop.empty(), "could not retry loop initialization");
    });
}

Task<> check_reentry(Loop &loop) {
    const auto error =
        vexio::util::make_error_code(vexio::util::Error::InvalidOperation);
    const auto once = loop.run_once();
    const auto run = loop.run();
    check(!once && once.error() == error && !run && run.error() == error &&
              loop.is_running(),
          "nested drive changed the running loop");
    co_return;
}

void test_loop_reentry() {
    auto &loop = Loop::current();
    require(vexio::async::spawn(loop, check_reentry(loop)));
    require(loop.run());
    check(loop.empty() && !loop.is_running(), "loop did not finish normally");
}

void test_busy_loop() {
    auto &loop = Loop::current();
    bool started = false;
    require(vexio::async::spawn(loop, mark_started(started)));
    TestServer server;
    auto result = server.listen(0).start();
    check(!result &&
              result.error() == vexio::util::make_error_code(
                                    vexio::util::Error::InvalidOperation),
          "server took over a loop with pending tasks");
    check(!started, "server ran an unrelated task");
    require(loop.run());
    check(started, "server discarded an unrelated task");
}

void test_poll_failure() {
    auto &loop = Loop::current();
    bool started = false;
    require(vexio::async::spawn(loop, mark_started(started)));
    polls_before_failure = 0;
    auto once = loop.run_once();
    check(!once && once.error() == std::errc::io_error && !loop.is_running(),
          "run_once lost the poll error or the running flag");
    polls_before_failure = 0;
    auto run = loop.run();
    check(!run && run.error() == std::errc::io_error && !started,
          "run consumed a ready task after poll failure");
    require(loop.run());
    check(started && loop.empty(), "could not retry a failed poll");
}

void test_server_poll_failure() {
    auto &loop = Loop::current();
    TestServer server;
    // First run the listener wrapper, then register the actual accept wait.
    polls_before_failure = 2;
    auto result = server.listen(0).start();
    check(!result && result.error() == std::errc::io_error,
          "Server::start lost the poll error");
    check(loop.empty() && !loop.is_running(), "server left a live listener");
    require(loop.run());
}

void test_wait_id_exhaustion() {
    using vexio::async::detail::WaitId;
    auto next = static_cast<WaitId>(UINT64_MAX);
    check(require(vexio::async::detail::allocate_wait_id(next)) ==
              static_cast<WaitId>(UINT64_MAX),
          "last wait ID was not usable");
    auto result = vexio::async::detail::allocate_wait_id(next);
    check(!result &&
              result.error() == vexio::util::make_error_code(
                                    vexio::util::Error::ResourceExhausted) &&
              next == WaitId::null,
          "wait ID exhaustion was not reported");
}

// Run a real accept task on each listener. Each test client releases its
// listener only after all replies arrive, regardless of reuseport routing.
struct MultiServer : Server {
    static constexpr int clients_per_loop = 32;
    explicit MultiServer(int loops) : count(loops) {
    }
    const int count;
    std::mutex mutex;
    std::set<std::thread::id> threads;
    std::set<int> listeners;
    std::set<uint16_t> ports;
    std::atomic<int> replies{0};

    Task<Expected<>> handle_client(Stream &stream) {
        struct stat read_info {
        }, write_info{};
        check(stream.read_fd != stream.write_fd &&
                  ::fstat(stream.read_fd, &read_info) == 0 &&
                  ::fstat(stream.write_fd, &write_info) == 0 &&
                  S_ISSOCK(read_info.st_mode) &&
                  read_info.st_dev == write_info.st_dev &&
                  read_info.st_ino == write_info.st_ino,
              "expected two descriptors for the same socket");
        for (int fd : {stream.read_fd.get(), stream.write_fd.get()}) {
            check((::fcntl(fd, F_GETFD) & FD_CLOEXEC) != 0 &&
                      (::fcntl(fd, F_GETFL) & O_NONBLOCK) != 0,
                  "missing CLOEXEC or NONBLOCK");
        }
        auto n = co_awaits stream.read();
        check(n == 1, "missing client token");
        co_return co_await stream.write(stream.read_buf.peek_string());
    }

    Task<Expected<>> exchange(int fd, int first_token) {
        std::array<UniqueFd, clients_per_loop> clients;
        for (int i = 0; i < clients_per_loop; ++i) {
            clients[i] = connect_to(fd);
            const auto token = static_cast<unsigned char>(first_token + i);
            check(require(
                      co_await vexio::async::write(clients[i], &token, 1)) == 1,
                  "short token write");
        }
        for (int i = 0; i < clients_per_loop; ++i) {
            unsigned char byte{};
            auto n = co_await vexio::async::read(clients[i], &byte, 1);
            check(require(n) == 1 && byte == first_token + i, "bad reply");
            ++replies;
        }
        while (replies < count * clients_per_loop) {
            co_awaits vexio::async::sleep_for(1ms);
        }
        co_return Expected<>{};
    }

    Task<Expected<>> server_loop(int fd) {
        int first_token;
        {
            std::lock_guard lock(mutex);
            first_token = static_cast<int>(threads.size()) * clients_per_loop;
            threads.insert(std::this_thread::get_id());
            listeners.insert(fd);
            ports.insert(require(Socket::get_socket_name(fd)).port());
        }
        auto result = co_await vexio::async::when_any(
            this->Server::server_loop(fd), exchange(fd, first_token));
        check(require(result).index() == 1, "accept exited before client");
        co_return Expected<>{};
    }
};

void test_multi_loop() {
    for (int count : {2, 4, 8}) {
        const auto before = fd_count();
        MultiServer server(count);
        require(server.listen("127.0.0.1", 0).loop(count).start());
        check(std::ssize(server.threads) == count &&
                  std::ssize(server.listeners) == count &&
                  server.ports.size() == 1 && *server.ports.begin() != 0,
              "expected distinct loops and listeners on one ephemeral port");
        check(server.replies == count * MultiServer::clients_per_loop,
              "missing client replies");
        check(Loop::current().empty() && fd_count() == before,
              "multi-loop server leaked tasks or descriptors");
    }
}

void test_batch() {
    Listener listener;
    TestServer server;
    int accepted = 0;
    server.on_accept([&](int, const Address &) { ++accepted; });
    auto &loop = Loop::current();
    listener.start(server.server_loop(listener.fd.get()));
    std::vector<UniqueFd> clients;
    for (int i = 0; i < 70; ++i) {
        clients.push_back(connect_to(listener.fd.get()));
    }
    require(loop.run_once());
    check(accepted == 64, "accept batch did not yield after 64 attempts");
    while (accepted < 70) {
        require(loop.run_once());
    }
    check(accepted == 70, "remaining connections did not wake the listener");
    listener.stop();
    check(server.handled == 70, "missing handlers after cancelling listener");
}

void test_slots() {
    Listener listener;
    TestServer server;
    int callbacks = 0;
    server.throw_once = true;
    server.hold_until = accepted_count + 3;
    server.set_max_num_connections(1).on_accept([&](int, const Address &) {
        if (++callbacks == 1) {
            throw std::runtime_error("test accept exception");
        }
    });
    auto &loop = Loop::current();
    listener.start(server.server_loop(listener.fd.get()));
    auto failed_callback = connect_to(listener.fd.get());
    auto failed_handler = connect_to(listener.fd.get());
    auto rejected = connect_to(listener.fd.get());
    // A completed connect() need not be visible to accept4 in the same poll.
    while (accepted_count < server.hold_until) {
        require(loop.run_once());
    }
    check(callbacks == 2, "slot leaked after callback or limit exceeded");
    listener.stop();
    check(server.handled == 1, "unexpected handler count");
    char byte{};
    for (int fd :
         {failed_callback.get(), failed_handler.get(), rejected.get()}) {
        check(receive(fd, byte) == 0, "connection not closed");
    }

    auto next = connect_to(listener.fd.get());
    listener.start(server.server_loop(listener.fd.get()));
    require(loop.run_once());
    listener.stop();
    check(server.handled == 2 && receive(next.get(), byte) == 1 && byte == 'x',
          "slot leaked after handler exception");
}

void test_emfile() {
    Listener listener;
    TestServer server;
    auto &loop = Loop::current();
    const auto before = fd_count();
    listener.start(server.server_loop(listener.fd.get()));
    check(fd_count() == before + 2, "listener did not reserve two fds");
    auto dropped = connect_to(listener.fd.get());
    auto next = connect_to(listener.fd.get());
    accept_error = EMFILE;
    require(loop.run_once());
    check(fd_count() == before + 4, "listener did not restore both reserves");
    char byte{};
    check(receive(dropped.get(), byte) == 0,
          "reserve fd did not allow shedding one connection");
    require(loop.run_once()); // async retry timer
    require(loop.run_once()); // next accept
    listener.stop();
    check(server.handled == 1 && receive(next.get(), byte) == 1,
          "listener did not recover from EMFILE");
}

void test_dup_failure() {
    Listener listener;
    TestServer server;
    server.set_max_num_connections(1);
    auto &loop = Loop::current();
    listener.start(server.server_loop(listener.fd.get()));
    auto dropped = connect_to(listener.fd.get());
    auto next = connect_to(listener.fd.get());

    // Leave room for accept4, but not the write descriptor.
    UniqueFd probe{::open("/dev/null", O_RDONLY | O_CLOEXEC)};
    rlimit original{};
    check(probe.get() >= 0 && ::getrlimit(RLIMIT_NOFILE, &original) == 0,
          "cannot query fd limit");
    auto limited = original;
    limited.rlim_cur = static_cast<rlim_t>(probe.get()) + 1;
    probe.reset();
    check(::setrlimit(RLIMIT_NOFILE, &limited) == 0, "cannot limit fds");
    require(loop.run_once());
    check(::setrlimit(RLIMIT_NOFILE, &original) == 0,
          "cannot restore fd limit");

    char byte{};
    check(receive(dropped.get(), byte) == 0,
          "read fd leaked after dup failure");
    while (server.handled == 0) {
        require(loop.run_once());
    }
    listener.stop();
    check(server.handled == 1 && receive(next.get(), byte) == 1 && byte == 'x',
          "connection slot not recovered after dup failure");
}
} // namespace

extern "C" int __real_epoll_create1(int);
extern "C" int __wrap_epoll_create1(int flags) {
    if (fail_epoll.exchange(false)) {
        errno = EMFILE;
        return -1;
    }
    return __real_epoll_create1(flags);
}

extern "C" int __real_epoll_wait(int, epoll_event *, int, int);
extern "C" int
__wrap_epoll_wait(int fd, epoll_event *events, int count, int timeout) {
    if (polls_before_failure >= 0 && polls_before_failure-- == 0) {
        errno = EIO;
        return -1;
    }
    return __real_epoll_wait(fd, events, count, timeout);
}

extern "C" int __real_accept4(int, sockaddr *, socklen_t *, int);
extern "C" int
__wrap_accept4(int fd, sockaddr *addr, socklen_t *len, int flags) {
    if (accept_error) {
        errno = std::exchange(accept_error, 0);
        return -1;
    }
    int result = __real_accept4(fd, addr, len, flags);
    if (result >= 0) {
        ++accepted_count;
    }
    return result;
}

int main() {
    ::alarm(15);
    require(Loop::current().prepare());
    const struct {
        const char *name;
        void (*run)();
    } cases[]{
        {"configuration and bind errors", test_configuration},
        {"partial loop startup failure", test_loop_failure},
        {"loop initialization retry", test_prepare_retry},
        {"reject nested loop execution", test_loop_reentry},
        {"preserve unrelated tasks", test_busy_loop},
        {"poll failure and retry", test_poll_failure},
        {"server poll failure and cleanup", test_server_poll_failure},
        {"wait ID exhaustion", test_wait_id_exhaustion},
        {"multi-loop TCP and ephemeral port", test_multi_loop},
        {"accept fairness", test_batch},
        {"connection limit and exceptions", test_slots},
        {"EMFILE recovery", test_emfile},
        {"write fd duplication failure", test_dup_failure},
    };
    for (const auto &test : cases) {
        try {
            const auto before = fd_count();
            test.run();
            check(fd_count() == before, "descriptor leak");
            std::printf("PASS %s\n", test.name);
        } catch (const std::exception &e) {
            std::fprintf(stderr, "FAIL %s: %s\n", test.name, e.what());
            return 1;
        }
    }
}
