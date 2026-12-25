#include "nexio/async/io.hpp"
#include "nexio/async/loop.hpp"
#include "nexio/async/scheduler.hpp"
#include "nexio/async/sleep.hpp"
#include "nexio/async/task.hpp"
#include "nexio/async/when_any.hpp"
#include "nexio/util/expected.hpp"
#include <array>
#include <atomic>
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
namespace async = nexio::async;

static_assert(std::same_as<decltype(async::spawn(async::Task<>{})),
                           nexio::util::Expected<>>);

void check(bool condition, const char *message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

template <typename T>
void require_spawn(nexio::async::Task<T> task, std::stop_token token = {}) {
    auto result = nexio::async::spawn(std::move(task), std::move(token));
    check(result.has_value(), "spawn failed");
}

template <typename T>
bool cancelled(const nexio::util::Expected<T> &result) {
    return !result && result.error() == nexio::util::make_error_code(
                                            nexio::util::Error::Cancelled);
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

nexio::async::Task<nexio::util::Expected<int>> mark_started(bool &started) {
    started = true;
    co_return 42;
}

async::Task<> check_child(std::atomic<std::size_t> &completed) {
    bool started = false;
    auto result = co_await mark_started(started);
    check(started && result && *result == 42, "child result lost");
    ++completed;
}

void test_concurrent_loops() {
    constexpr std::size_t thread_count = 4;
    constexpr std::size_t tasks_per_thread = 256;
    std::barrier start{static_cast<std::ptrdiff_t>(thread_count)};
    std::array<std::atomic<std::size_t>, thread_count> completed{};
    std::array<std::jthread, thread_count> threads;
    for (std::size_t index = 0; index < thread_count; ++index) {
        threads[index] = std::jthread([&, index] {
            auto &loop = async::detail::Loop::current();
            start.arrive_and_wait();
            for (std::size_t i = 0; i < tasks_per_thread; ++i) {
                require_spawn(check_child(completed[index]));
            }
            check(loop.run_until_idle() && loop.empty(),
                  "loop failed to drain");
        });
    }
    for (auto &thread : threads) {
        thread.join();
    }
    for (auto &count : completed) {
        check(count == tasks_per_thread, "lost or duplicated parent");
    }
}

nexio::async::Task<>
read_branch(int fd, char &byte, nexio::util::Expected<size_t> &result) {
    result = co_await nexio::async::read(fd, &byte, 1);
}

nexio::async::Task<> write_branch(int fd,
                                  nexio::util::Expected<size_t> &result) {
    result = co_await nexio::async::write(fd, "v", 1);
}

void test_large_first_ready_batch(async::detail::Loop &loop) {
    constexpr std::size_t count = 65;
    std::array<SocketPair, count> sockets;
    std::array<char, count> bytes{};
    std::array<nexio::util::Expected<size_t>, count> results;
    for (std::size_t i = 0; i < count; ++i) {
        require_spawn(read_branch(sockets[i].fds[0], bytes[i], results[i]));
    }
    check(loop.run_once() && !loop.empty(), "could not register fd waits");

    for (auto &pair : sockets) {
        check(::write(pair.fds[1], "v", 1) == 1, "socket write failed");
    }
    check(loop.run_until_idle().has_value(), "Loop::run_until_idle failed");
    for (std::size_t i = 0; i < count; ++i) {
        check(results[i] && *results[i] == 1 && bytes[i] == 'v',
              "large ready batch lost a read");
    }
}

async::Task<nexio::util::Expected<>> await_queued_child(
    bool &started,
    bool &skipped,
    std::size_t depth = async::detail::Scheduler::run_next_limit) {
    // Use up the continuation budget so the sibling can win before the leaf
    // runs.
    if (depth) {
        co_awaits await_queued_child(started, skipped, depth - 1);
        co_return {};
    }
    skipped = cancelled(co_await mark_started(started));
    co_return {};
}

async::Task<> check_scope_token(std::stop_token expected, bool &observed) {
    const auto token = co_await async::current_stop_token();
    observed = token == expected && cancelled(co_await async::sleep_for(1h));
}

async::Task<> nested_wait(bool &observed) {
    const auto token = co_await async::current_stop_token();
    check(token.stop_possible(), "missing when_any scope");
    co_await check_scope_token(token, observed);
}

void test_external_stop(async::detail::Loop &loop) {
    std::stop_source source;
    bool started = false;
    require_spawn(mark_started(started), source.get_token());
    check(source.request_stop(), "first stop failed");
    check(loop.run_until_idle().has_value() && !started,
          "stopped task was started");
    require_spawn(mark_started(started), source.get_token());
    check(loop.run_until_idle().has_value() && !started,
          "pre-stopped token was ignored");

    source = std::stop_source{};
    SocketPair pair;
    char byte{};
    nexio::util::Expected<size_t> result;
    require_spawn(read_branch(pair.fds[0], byte, result), source.get_token());
    check(loop.run_once() && !loop.empty(), "could not register child wait");
    check(::write(pair.fds[1], "x", 1) == 1, "socket write failed");
    check(source.request_stop() && !source.request_stop(),
          "stop was not idempotent");
    check(loop.run_until_idle().has_value() && cancelled(result),
          "child read ignored stop");
    require_spawn(read_branch(pair.fds[0], byte, result));
    check(loop.run_until_idle().has_value() && result && *result == 1 &&
              byte == 'x',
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
    struct State {
        SocketPair pair;
        char byte{};
        nexio::util::Expected<size_t> result;
        bool timer = false;
        bool nested = false;
    };
    std::array<State, 2> states;
    auto worker = [&](std::size_t index) {
        auto &loop = async::detail::Loop::current();
        auto &[pair, byte, result, timer, nested] = states[index];
        auto token = source.get_token();
        require_spawn(read_branch(pair.fds[0], byte, result), token);
        require_spawn(check_scope_token(token, timer), token);
        require_spawn(wait_for_scope_stop(nested), token);
        // Register the read, the timer and the inner when_any waits.
        check(loop.run_once().has_value(), "could not register waits");
        ready.arrive_and_wait();
        check(loop.run_until_idle().has_value() && loop.empty(),
              "remote stop leaked tasks");
    };
    std::jthread first(worker, 0);
    std::jthread second(worker, 1);
    ready.arrive_and_wait();
    std::this_thread::sleep_for(10ms);
    check(source.request_stop(), "remote stop failed");
    first.join();
    second.join();
    for (auto &state : states) {
        check(cancelled(state.result) && state.timer && state.nested,
              "remote stop missed a child, timer or nested scope");
    }
}

async::Task<> test_scope_inheritance() {
    const auto root = co_await async::current_stop_token();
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
                                 nexio::util::Expected<> &second) {
    first_finished = (co_await async::sleep_for(0ns)).has_value();
    second = co_await async::sleep_for(1h);
}

async::Task<> test_cancel_second_wait() {
    bool first_finished = false;
    nexio::util::Expected<> second;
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
    co_await send_byte(fd, state);
    state = SignalState::Won;
}

async::Task<> race_read(SignalState &state) {
    SocketPair sockets;
    nexio::util::Expected<size_t> result;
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

void test_read_cancellation(async::detail::Loop &loop, bool poll_before_win) {
    bool started = false;
    if (poll_before_win) {
        // Reserve the last five dispatches for the race, its two branches,
        // read registration and the write. The winner resumes after epoll.
        for (std::size_t i = 5; i < async::detail::Scheduler::budget; ++i) {
            require_spawn(mark_started(started));
        }
    }
    auto state = SignalState::Initial;
    require_spawn(race_read(state));
    const auto expected =
        poll_before_win ? SignalState::Written : SignalState::Won;
    check(loop.run_once() && state == expected,
          "wrong read cancellation timing");
    check(loop.run_until_idle() && loop.empty() && state == SignalState::Won,
          "read cancellation did not finish");
}

async::Task<> test_write_cancellation() {
    SocketPair sockets;
    std::array<char, 8192> fill{};
    while (::write(sockets.fds[0], fill.data(), fill.size()) > 0) {
    }
    check(errno == EAGAIN || errno == EWOULDBLOCK,
          "socket send buffer did not fill");

    nexio::util::Expected<size_t> result;
    auto race = co_await async::when_any(write_branch(sockets.fds[0], result),
                                         async::sleep_for(0ns));
    check(race && race->index() == 1 && cancelled(result),
          "blocked writer did not return cancellation");
}
} // namespace

int main() {
    ::alarm(15);
    test_concurrent_loops();
    auto &loop = async::detail::Loop::current();
    test_large_first_ready_batch(loop);
    test_external_stop(loop);
    test_remote_stop();
    test_read_cancellation(loop, false);
    test_read_cancellation(loop, true);
    require_spawn(test_scope_inheritance());
    require_spawn(test_cancel_second_wait());
    require_spawn(test_write_cancellation());
    check(loop.run_until_idle().has_value() && loop.empty(),
          "scope cancellation leaked tasks");
}
