#include "nexio/async/loop.hpp"
#include "nexio/async/poller.hpp"
#include "nexio/async/runtime.hpp"
#include "nexio/async/when_any.hpp"
#include "nexio/net/server.hpp"
#include "nexio/util/expected.hpp"
#include <array>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <fcntl.h>
#include <filesystem>
#include <iterator>
#include <mutex>
#include <netinet/tcp.h>
#include <poll.h>
#include <set>
#include <stdexcept>
#include <stop_token>
#include <sys/resource.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <system_error>
#include <thread>
#include <unistd.h>
#include <utility>
#include <vector>

namespace {
using nexio::async::Runtime;
using nexio::async::Task;
using nexio::async::detail::Loop;
using nexio::net::Server;
using nexio::net::Stream;
using nexio::tcp::Address;
using nexio::tcp::Socket;
using nexio::util::Error;
using nexio::util::Expected;
using nexio::util::make_error_code;
using nexio::util::UniqueFd;
using namespace std::chrono_literals;

thread_local int accept_error = 0;
thread_local int accepted_count = 0;
std::atomic<bool> fail_epoll{false};
thread_local int polls_before_failure = -1;
thread_local bool repeat_poll_failure = false;
thread_local int last_poll_timeout = 0;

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

    void launch(auto &server) {
        done = std::stop_source{};
        auto &loop = Loop::current();
        require(nexio::async::spawn(server.server_loop(fd.get()),
                                    done.get_token()));
        require(loop.run_once());
    }

    void stop() {
        check(done.request_stop(), "listener was already stopped");
        require(Loop::current().run_until_idle());
    }

    void wait_for_pending(unsigned count) const {
        // connect() can return before the listener receives the final ACK.
        const auto deadline = std::chrono::steady_clock::now() + 2s;
        for (;;) {
            tcp_info info{};
            socklen_t len = sizeof(info);
            check(::getsockopt(fd.get(), IPPROTO_TCP, TCP_INFO, &info, &len) ==
                      0,
                  "cannot inspect the accept queue");
            if (info.tcpi_unacked >= count) {
                return;
            }
            check(std::chrono::steady_clock::now() < deadline,
                  "timed out waiting for queued connections");
            std::this_thread::sleep_for(1ms);
        }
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
                co_awaits nexio::async::sleep_for(1ms);
            }
            throw std::runtime_error("test handler exception");
        }
        co_return co_await stream.write("x");
    }
};

Task<Expected<>> check_serve_errors() {
    TestServer server;
    auto result = co_await server.serve();
    check(!result && result.error() == make_error_code(Error::InvalidOperation),
          "serve accepted missing listen address");

    TestServer invalid;
    const auto invalid_ip =
        co_await invalid.listen("127.0.0.256", 80).listen(0).serve();
    check(!invalid_ip &&
              invalid_ip.error() == make_error_code(Error::InvalidAddress),
          "invalid address did not reach serve");

    Listener occupied;
    const auto addr = require(Socket::get_socket_name(occupied.fd.get()));
    result = co_await server.listen(addr).serve();
    check(!result && result.error() == std::errc::address_in_use,
          "bind failure did not reach serve");
    co_return {};
}

struct ComposedServer : Server {
    std::atomic<int> listener{-1};
    bool cancelled = false;

    Task<Expected<>> server_loop(int fd) {
        listener.store(fd, std::memory_order_release);
        return Server::server_loop(fd);
    }

    Task<Expected<>> handle_client(Stream &stream) {
        co_awaits stream.write("x");
        auto result = co_await stream.read();
        cancelled =
            !result && result.error() == make_error_code(Error::Cancelled);
        co_return {};
    }

    Task<Expected<>> exchange(UniqueFd &client) {
        int fd;
        while ((fd = listener.load(std::memory_order_acquire)) < 0) {
            co_awaits nexio::async::sleep_for(1ms);
        }
        auto duplicate = co_await serve();
        check(!duplicate &&
                  duplicate.error() == make_error_code(Error::AlreadyStarted),
              "concurrent serve was not rejected");
        client = connect_to(fd);
        char byte{};
        auto n = co_awaits nexio::async::read(client.get(), &byte, 1);
        check(n == 1 && byte == 'x', "serve did not dispatch the client");
        co_return {};
    }
};

Task<Expected<>> run_composed(ComposedServer &server, UniqueFd &client) {
    auto listener = server.serve();
    check(server.listener == -1, "serve was not lazy");
    auto winner = co_awaits nexio::async::when_any(std::move(listener),
                                                   server.exchange(client));
    check(winner.index() == 1, "listener exited before client");
    co_return {};
}

void test_serve() {
    auto &runtime = Runtime::instance();
    for (auto workers : {1, 4}) {
        // 连接任务借用 server，等 Runtime 排空后再检查取消结果。
        ComposedServer server;
        server.listen(0).set_max_num_connections(1);
        UniqueFd client;
        require(runtime.run(run_composed(server, client), workers));
        check(server.cancelled,
              "connection did not inherit listener cancellation");
        char byte{};
        check(receive(client.get(), byte) == 0,
              "client connection remained open");
    }
}

void test_loop_failure() {
    TestServer server;
    fail_epoll = true;
    auto result = Runtime::instance().run(server.listen(0).serve(), 3);
    check(!result &&
              result.error() == make_error_code(Error::ResourceExhausted),
          "worker epoll failure did not reach Runtime::run");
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
        require(nexio::async::spawn(mark_started(started)));
        fail_epoll = true;
        const auto first = loop.run_once();
        check(!first && first.error() == nexio::util::from_errno(EMFILE) &&
                  !started && !loop.is_running(),
              "initialization failure lost the error or consumed the task");
        require(loop.run_once());
        check(started && loop.empty(), "could not retry loop initialization");
    });
}

Task<> check_reentry(Loop &loop) {
    const auto error = make_error_code(Error::InvalidOperation);
    const auto once = loop.run_once();
    const auto run = loop.run();
    const auto idle = loop.run_until_idle();
    check(!once && once.error() == error && !run && run.error() == error &&
              !idle && idle.error() == error && loop.is_running(),
          "nested drive changed the running loop");
    co_return;
}

void test_loop_reentry() {
    auto &loop = Loop::current();
    require(nexio::async::spawn(check_reentry(loop)));
    require(loop.run_until_idle());
    check(loop.empty() && !loop.is_running(), "loop did not finish normally");
}

void test_busy_loop() {
    auto &loop = Loop::current();
    bool started = false;
    require(nexio::async::spawn(mark_started(started)));
    TestServer server;
    auto result = Runtime::instance().run(server.listen(0).serve());
    check(!result && result.error() == make_error_code(Error::InvalidOperation),
          "server took over a loop with pending tasks");
    check(!started, "server ran an unrelated task");
    require(loop.run_until_idle());
    check(started, "server discarded an unrelated task");
}

void test_poll_failure() {
    auto &loop = Loop::current();
    polls_before_failure = 0;
    auto idle = loop.run();
    check(!idle && idle.error() == std::errc::io_error &&
              last_poll_timeout == -1 && !loop.is_running(),
          "empty resident loop did not block in epoll_wait");
    bool started = false;
    require(nexio::async::spawn(mark_started(started)));
    polls_before_failure = 0;
    auto once = loop.run_once();
    check(!once && once.error() == std::errc::io_error && !loop.is_running(),
          "run_once lost the poll error or the running flag");
    polls_before_failure = 0;
    auto run = loop.run();
    check(!run && run.error() == std::errc::io_error && !started,
          "run consumed a ready task after poll failure");
    require(loop.run_until_idle());
    check(started && loop.empty(), "could not retry a failed poll");
}

void test_server_poll_failure() {
    auto &loop = Loop::current();
    // Fail before the first dispatch and after registration, including peers
    // that may already be blocked in epoll_wait on another thread.
    for (int count : {1, 3}) {
        for (int round : {0, 1}) {
            TestServer server;
            // Fail again during cleanup while the entry is still pending.
            repeat_poll_failure = true;
            polls_before_failure = round;
            auto result =
                Runtime::instance().run(server.listen(0).serve(), count);
            repeat_poll_failure = false;
            polls_before_failure = -1;
            check(!result && result.error() == std::errc::io_error,
                  "Runtime::run lost the server poll error");
            check(loop.empty() && !loop.is_running(),
                  "server left a live listener");
            require(loop.run_until_idle());
        }
    }
}

void test_wait_id_exhaustion() {
    using nexio::async::detail::WaitId;
    auto next = static_cast<WaitId>(UINT64_MAX);
    check(require(nexio::async::detail::allocate_wait_id(next)) ==
              static_cast<WaitId>(UINT64_MAX),
          "last wait ID was not usable");
    auto result = nexio::async::detail::allocate_wait_id(next);
    check(!result &&
              result.error() == make_error_code(Error::ResourceExhausted) &&
              next == WaitId::null,
          "wait ID exhaustion was not reported");
}

struct PollTrace {
    std::mutex mutex;
    std::set<std::thread::id> threads;

    int count() {
        std::lock_guard lock(mutex);
        return static_cast<int>(threads.size());
    }
};

PollTrace *poll_trace = nullptr;

struct MultiServer : Server {
    static constexpr int batch_size = 32;
    explicit MultiServer(int loops) : count(loops) {
    }
    const int count;
    const std::thread::id main_thread = std::this_thread::get_id();
    int listeners = 0;
    int replies = 0;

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

    Task<Expected<>> exchange(int fd) {
        while (poll_trace->count() < count) {
            co_awaits nexio::async::sleep_for(1ms);
        }
        for (int batch = 0; batch < count; ++batch) {
            std::array<UniqueFd, batch_size> clients;
            for (int i = 0; i < batch_size; ++i) {
                clients[i] = connect_to(fd);
                const auto token =
                    static_cast<unsigned char>(batch * batch_size + i);
                check(require(co_await nexio::async::write(
                          clients[i], &token, 1)) == 1,
                      "short token write");
            }
            for (int i = 0; i < batch_size; ++i) {
                unsigned char byte{};
                auto n = co_await nexio::async::read(clients[i], &byte, 1);
                check(require(n) == 1 && byte == batch * batch_size + i,
                      "bad reply");
                ++replies;
            }
        }
        co_return {};
    }

    Task<Expected<>> server_loop(int fd) {
        check(std::this_thread::get_id() == main_thread,
              "listener submitted outside the main thread");
        check(++listeners == 1 &&
                  require(Socket::get_socket_name(fd)).port() != 0,
              "expected one bound listener");
        return listen_and_exchange(fd);
    }

    Task<Expected<>> listen_and_exchange(int fd) {
        auto winner = co_awaits nexio::async::when_any(Server::server_loop(fd),
                                                       exchange(fd));
        check(winner.index() == 1, "accept exited before client");
        co_return {};
    }
};

void test_multi_loop() {
    for (int count : {2, 4, 8}) {
        const auto before = fd_count();
        MultiServer server(count);
        PollTrace trace;
        poll_trace = &trace;
        auto result = Runtime::instance().run(
            server.listen("127.0.0.1", 0).serve(), count);
        poll_trace = nullptr;
        require(result);
        check(trace.count() == count && server.listeners == 1,
              "expected one listener and all worker loops");
        check(server.replies == count * MultiServer::batch_size,
              "missing client replies");
        check(Loop::current().empty() && fd_count() == before,
              "multi-loop server leaked tasks or descriptors");
    }
}

void test_accept_drain() {
    Listener listener;
    TestServer server;
    int accepted = 0;
    server.on_accept([&](int, const Address &) { ++accepted; });
    auto &loop = Loop::current();
    listener.launch(server);
    std::vector<UniqueFd> clients;
    for (int i = 0; i < 70; ++i) {
        clients.push_back(connect_to(listener.fd.get()));
    }
    listener.wait_for_pending(70);
    require(loop.run_once());
    check(accepted == 70,
          "listener did not drain the accept queue in one poll");
    auto next = connect_to(listener.fd.get());
    listener.wait_for_pending(1);
    require(loop.run_once());
    check(accepted == 71, "listener did not rearm after draining the queue");
    listener.stop();
    check(server.handled == 71, "missing handlers after cancelling listener");
}

void test_cancel_during_accept() {
    Listener listener;
    TestServer server;
    int accepted = 0;
    server.on_accept([&](int, const Address &) {
        ++accepted;
        listener.done.request_stop();
    });
    listener.launch(server);
    auto first = connect_to(listener.fd.get());
    auto second = connect_to(listener.fd.get());
    listener.wait_for_pending(2);
    require(Loop::current().run_until_idle());
    check(accepted == 1, "listener kept accepting after cancellation");
    UniqueFd pending{require(Socket::accept(listener.fd.get()))};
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
    listener.launch(server);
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
    listener.launch(server);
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
    listener.launch(server);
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
    listener.launch(server);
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
    last_poll_timeout = timeout;
    if (poll_trace && timeout != 0) {
        std::lock_guard lock(poll_trace->mutex);
        poll_trace->threads.insert(std::this_thread::get_id());
    }
    if (polls_before_failure >= 0 && polls_before_failure-- == 0) {
        if (repeat_poll_failure) {
            polls_before_failure = 0;
        }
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
        {"configuration and bind errors",
         [] { require(Runtime::instance().run(check_serve_errors())); }},
        {"composable serve and connection cleanup", test_serve},
        {"partial loop startup failure", test_loop_failure},
        {"loop initialization retry", test_prepare_retry},
        {"reject nested loop execution", test_loop_reentry},
        {"preserve unrelated tasks", test_busy_loop},
        {"poll failure and retry", test_poll_failure},
        {"server poll failure and cleanup", test_server_poll_failure},
        {"wait ID exhaustion", test_wait_id_exhaustion},
        {"multi-loop TCP and ephemeral port", test_multi_loop},
        {"drain accept queue", test_accept_drain},
        {"cancel during accept", test_cancel_during_accept},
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
