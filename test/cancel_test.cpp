#include "vexio/async/io.hpp"
#include "vexio/async/loop.hpp"
#include "vexio/async/scheduler.hpp"
#include "vexio/async/sleep.hpp"
#include "vexio/async/task.hpp"
#include "vexio/async/when_any.hpp"
#include "vexio/util/expected.hpp"
#include <array>
#include <barrier>
#include <cerrno>
#include <chrono>
#include <concepts>
#include <cstddef>
#include <stdexcept>
#include <stop_token>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>
#include <utility>

using namespace std::chrono_literals;

namespace {
namespace async = vexio::async;

static_assert(std::same_as<decltype(async::spawn(async::Loop::current(),
                                                 async::Task<>{})),
                           vexio::util::Expected<>>);

void check(bool condition, const char *message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

template <typename T>
void require_spawn(vexio::async::Loop &loop,
                   vexio::async::Task<T> task,
                   std::stop_token token = {}) {
    auto result = vexio::async::spawn(loop, std::move(task), std::move(token));
    check(result.has_value(), "spawn failed");
}

template <typename T>
bool cancelled(const vexio::util::Expected<T> &result) {
    return !result && result.error() == vexio::util::make_error_code(
                                            vexio::util::Error::Cancelled);
}

struct SocketPair {
    int fds[2];

    SocketPair() {
        check(::socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK, 0, fds) == 0,
              "socketpair failed");
    }

    ~SocketPair() {
        ::close(fds[0]);
        ::close(fds[1]);
    }
};

vexio::async::Task<int> mark_started(bool &started) {
    started = true;
    co_return 42;
}

async::Task<> check_child(std::size_t &completed) {
    bool started = false;
    auto result = co_await mark_started(started);
    check(started && result && *result == 42, "child result lost");
    ++completed;
}

void test_independent_loops() {
    constexpr std::size_t thread_count = 4;
    constexpr std::size_t tasks_per_thread = 256;
    std::barrier start{static_cast<std::ptrdiff_t>(thread_count)};
    std::array<std::jthread, thread_count> threads;
    for (auto &thread : threads) {
        thread = std::jthread([&start] {
            auto &loop = async::Loop::current();
            std::size_t completed = 0;
            start.arrive_and_wait();
            for (std::size_t i = 0; i < tasks_per_thread; ++i) {
                require_spawn(loop, check_child(completed));
            }
            check(loop.run().has_value() && loop.empty() &&
                      completed == tasks_per_thread,
                  "loop did not resume every parent exactly once");
        });
    }
}

vexio::async::Task<>
read_branch(int fd, char &byte, vexio::util::Expected<size_t> &result) {
    result = co_await vexio::async::read(fd, &byte, 1);
}

vexio::async::Task<> write_branch(int fd,
                                  vexio::util::Expected<size_t> &result) {
    result = co_await vexio::async::write(fd, "v", 1);
}

void test_large_first_ready_batch(vexio::async::Loop &loop) {
    constexpr std::size_t count = 65;
    std::array<SocketPair, count> sockets;
    std::array<char, count> bytes{};
    std::array<vexio::util::Expected<size_t>, count> results;
    for (std::size_t i = 0; i < count; ++i) {
        require_spawn(loop,
                      read_branch(sockets[i].fds[0], bytes[i], results[i]));
    }
    check(loop.run_once() && !loop.empty(), "could not register fd waits");

    for (auto &pair : sockets) {
        check(::write(pair.fds[1], "v", 1) == 1, "socket write failed");
    }
    check(loop.run().has_value(), "Loop::run failed");
    for (std::size_t i = 0; i < count; ++i) {
        check(results[i] && *results[i] == 1 && bytes[i] == 'v',
              "large ready batch lost a read");
    }
}

async::Task<> await_queued_child(bool &started, bool &skipped) {
    skipped = cancelled(co_await mark_started(started));
}

async::Task<> check_scope_token(std::stop_token expected, bool &observed) {
    const auto token = co_await async::detail::CurrentStopToken{};
    observed = token == expected && cancelled(co_await async::sleep_for(1h));
}

async::Task<> nested_wait(bool &observed) {
    const auto token = co_await async::detail::CurrentStopToken{};
    check(token.stop_possible(), "missing when_any scope");
    co_awaits check_scope_token(token, observed);
}

void test_external_stop(async::Loop &loop) {
    std::stop_source source;
    bool started = false;
    require_spawn(loop, mark_started(started), source.get_token());
    check(source.request_stop(), "first stop failed");
    check(loop.run().has_value() && !started, "stopped task was started");
    require_spawn(loop, mark_started(started), source.get_token());
    check(loop.run().has_value() && !started, "pre-stopped token was ignored");

    source = std::stop_source{};
    SocketPair pair;
    char byte{};
    vexio::util::Expected<size_t> result;
    require_spawn(
        loop, read_branch(pair.fds[0], byte, result), source.get_token());
    check(loop.run_once() && !loop.empty(), "could not register child wait");
    check(::write(pair.fds[1], "x", 1) == 1, "socket write failed");
    check(source.request_stop() && !source.request_stop(),
          "stop was not idempotent");
    check(loop.run().has_value() && cancelled(result),
          "child read ignored stop");
    require_spawn(loop, read_branch(pair.fds[0], byte, result));
    check(loop.run().has_value() && result && *result == 1 && byte == 'x',
          "stopped read consumed data or retained its fd registration");
}

async::Task<> wait_for_scope_stop(bool &observed) {
    auto race = co_await async::when_any(
        async::when_any(async::sleep_for(1h), async::sleep_for(1h)),
        async::sleep_for(1h));
    observed = cancelled(race);
}

void test_remote_stop() {
    std::stop_source source;
    std::barrier ready{3};
    auto worker = [&] {
        auto &loop = async::Loop::current();
        SocketPair pair;
        char byte{};
        vexio::util::Expected<size_t> result;
        bool timer = false;
        bool nested = false;
        auto token = source.get_token();
        require_spawn(loop, read_branch(pair.fds[0], byte, result), token);
        require_spawn(loop, check_scope_token(token, timer), token);
        require_spawn(loop, wait_for_scope_stop(nested), token);
        // Register the read, the timer and the inner when_any waits.
        check(loop.run_once() && !loop.empty(), "could not register waits");
        ready.arrive_and_wait();
        check(loop.run().has_value() && loop.empty(),
              "remote stop leaked tasks");
        check(cancelled(result) && timer && nested,
              "remote stop missed a child, timer or nested scope");
    };
    std::jthread first(worker);
    std::jthread second(worker);
    ready.arrive_and_wait();
    std::this_thread::sleep_for(10ms);
    check(source.request_stop(), "remote stop failed");
}

async::Task<> test_scope_inheritance() {
    const auto root = co_await async::detail::CurrentStopToken{};
    check(!root.stop_possible(), "spawn created a cancellation scope");

    bool started = false;
    bool skipped = false;
    bool winner = false;
    auto queued = co_await async::when_any(await_queued_child(started, skipped),
                                           mark_started(winner));
    check(queued && queued->index() == 1 && winner && skipped && !started,
          "losing branch ran its queued child");

    bool observed = false;
    auto timer =
        co_await async::when_any(nested_wait(observed), async::sleep_for(0ns));
    check(timer && timer->index() == 1 && observed,
          "nested timer did not inherit the branch token");
}

async::Task<> consecutive_timers(bool &first_finished,
                                 vexio::util::Expected<> &second) {
    first_finished = (co_await async::sleep_for(0ns)).has_value();
    second = co_await async::sleep_for(1h);
}

async::Task<> test_cancel_second_wait() {
    bool first_finished = false;
    vexio::util::Expected<> second;
    auto race = co_await async::when_any(
        consecutive_timers(first_finished, second), async::sleep_for(0ns));
    check(race && race->index() == 1 && first_finished && cancelled(second),
          "cancellation did not target the second wait");
}

enum class SignalState { Initial, Written, Won };

async::Task<> send_byte(int fd, SignalState &state) {
    check(::write(fd, "v", 1) == 1, "socket write failed");
    state = SignalState::Written;
    co_return;
}

async::Task<> signal_reader(int fd, SignalState &state) {
    co_awaits send_byte(fd, state);
    state = SignalState::Won;
}

async::Task<> race_read(SignalState &state) {
    SocketPair sockets;
    vexio::util::Expected<size_t> result;
    char byte{};
    auto race =
        co_await async::when_any(read_branch(sockets.fds[0], byte, result),
                                 signal_reader(sockets.fds[1], state));
    check(race && race->index() == 1 && cancelled(result),
          "reader did not observe scope cancellation");
    auto retry = co_await async::read(sockets.fds[0], &byte, 1);
    check(retry && *retry == 1 && byte == 'v',
          "cancelled read consumed data or retained its registration");
}

void test_read_cancellation(async::Loop &loop, bool poll_before_win) {
    bool started = false;
    if (poll_before_win) {
        // Reserve the last five dispatches for the race, its two branches,
        // read registration and the write. The winner resumes after epoll.
        for (std::size_t i = 5; i < async::detail::Scheduler::budget; ++i) {
            require_spawn(loop, mark_started(started));
        }
    }
    auto state = SignalState::Initial;
    require_spawn(loop, race_read(state));
    const auto expected =
        poll_before_win ? SignalState::Written : SignalState::Won;
    check(loop.run_once() && state == expected,
          "wrong read cancellation timing");
    check(loop.run() && loop.empty() && state == SignalState::Won,
          "read cancellation did not finish");
}

async::Task<> test_write_cancellation() {
    SocketPair sockets;
    std::array<char, 8192> fill{};
    while (::write(sockets.fds[0], fill.data(), fill.size()) > 0) {
    }
    check(errno == EAGAIN || errno == EWOULDBLOCK,
          "socket send buffer did not fill");

    vexio::util::Expected<size_t> result;
    auto race = co_await async::when_any(write_branch(sockets.fds[0], result),
                                         async::sleep_for(0ns));
    check(race && race->index() == 1 && cancelled(result),
          "blocked writer did not return cancellation");
}
} // namespace

int main() {
    ::alarm(15);
    test_independent_loops();
    auto &loop = async::Loop::current();
    test_large_first_ready_batch(loop);
    test_external_stop(loop);
    test_remote_stop();
    test_read_cancellation(loop, false);
    test_read_cancellation(loop, true);
    require_spawn(loop, test_scope_inheritance());
    require_spawn(loop, test_cancel_second_wait());
    require_spawn(loop, test_write_cancellation());
    check(loop.run().has_value() && loop.empty(),
          "scope cancellation leaked tasks");
}
