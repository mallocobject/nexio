#include "nexio/async/awaitable.hpp"
#include "nexio/async/io.hpp"
#include "nexio/async/loop.hpp"
#include "nexio/async/sleep.hpp"
#include "nexio/nexio.hpp"
#include "nexio/util/expected.hpp"
#include <chrono>
#include <concepts>
#include <coroutine>
#include <memory>
#include <stdexcept>
#include <stop_token>
#include <string_view>
#include <sys/socket.h>
#include <unistd.h>
#include <utility>
#include <variant>

using namespace std::chrono_literals;

namespace {
namespace async = nexio::async;

struct MissingSuspend {
    bool await_ready();
    void await_resume();
};

struct InvalidSuspend : MissingSuspend {
    int await_suspend(std::coroutine_handle<>);
};

struct TypedAwaiter {
    struct Ready {
        explicit operator bool() const;
    };
    Ready await_ready() &;
    std::coroutine_handle<> await_suspend(std::coroutine_handle<int>);
    const int &await_resume() &;
};

struct FreeAwaitable {};

std::suspend_never operator co_await(FreeAwaitable &&) {
    return {};
}

static_assert(!async::detail::Awaiter<MissingSuspend>);
static_assert(!async::detail::Awaiter<InvalidSuspend>);
static_assert(async::detail::Awaiter<TypedAwaiter, int>);
static_assert(!async::detail::Awaiter<TypedAwaiter>);
static_assert(std::same_as<async::detail::AwaitValue<TypedAwaiter>, int>);
static_assert(async::detail::Awaitable<FreeAwaitable>);
static_assert(async::detail::Awaitable<async::Task<int>>);
static_assert(!async::detail::Awaitable<async::Task<int> &>);
static_assert(async::detail::Awaitable<decltype(async::sleep_for(1ms))>);
static_assert(
    std::same_as<async::detail::AwaitValue<decltype(async::sleep_for(1ms))>,
                 nexio::util::Expected<>>);

void check(bool condition, const char *message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

struct FrameGuard {
    explicit FrameGuard(bool &destroyed) : destroyed_(&destroyed) {
    }

    FrameGuard(FrameGuard &&other) noexcept
        : destroyed_(std::exchange(other.destroyed_, nullptr)) {
    }

    ~FrameGuard() {
        if (destroyed_) {
            *destroyed_ = true;
        }
    }

  private:
    bool *destroyed_;
};

nexio::async::Task<std::unique_ptr<int>>
immediate(int value, bool &started, FrameGuard) {
    started = true;
    co_return std::make_unique<int>(value);
}

nexio::async::Task<nexio::util::Expected<>>
delay(std::chrono::milliseconds duration, FrameGuard) {
    co_return co_await nexio::async::sleep_for(duration);
}

nexio::async::Task<nexio::util::Expected<std::size_t>>
read_loser(int fd, char &byte, bool &cancelled, FrameGuard) {
    auto result = co_await nexio::async::read(fd, &byte, 1);
    cancelled = !result && result.error() == nexio::util::make_error_code(
                                                 nexio::util::Error::Cancelled);
    if (cancelled) {
        throw std::runtime_error("loser exception");
    }
    co_return result;
}

async::Task<> pending_scope(int fd, bool &destroyed) {
    // Both guards refer into the parent frame and must run before its
    // destructor.
    bool reader = false;
    bool timer = false;
    struct CheckOrder {
        bool &reader;
        bool &timer;
        bool &destroyed;

        ~CheckOrder() {
            destroyed = reader && timer;
        }
    } guard{reader, timer, destroyed};
    char byte{};
    bool cancelled = false;
    auto result = co_await async::when_any(
        read_loser(fd, byte, cancelled, FrameGuard{reader}),
        delay(1h, FrameGuard{timer}));
    check(cancelled && !result &&
              result.error() ==
                  nexio::util::make_error_code(nexio::util::Error::Cancelled),
          "cancelled scope did not resume normally");
}

void test_cancel_pending(async::detail::Loop &loop, int fd) {
    bool scope_destroyed = false;
    bool queued_destroyed = false;
    std::stop_source source;
    check(async::spawn(pending_scope(fd, scope_destroyed), source.get_token())
              .has_value(),
          "scope submission failed");
    // Start the parent, the branches and the nested read.
    check(loop.run_once() && !scope_destroyed && !loop.empty(),
          "wait registration failed");
    check(async::spawn(delay(1h, FrameGuard{queued_destroyed}),
                       source.get_token())
              .has_value(),
          "queued task submission failed");
    source.request_stop();
    check(loop.run_until_idle() && scope_destroyed && queued_destroyed &&
              loop.empty(),
          "cancellation lost a frame or released a parent before its children");
}

nexio::async::Task<> test_immediate_winner() {
    bool first_started = false;
    bool second_started = false;
    bool first_destroyed = false;
    bool second_destroyed = false;
    auto race = nexio::async::when_any(
        immediate(7, first_started, FrameGuard{first_destroyed}),
        immediate(9, second_started, FrameGuard{second_destroyed}));
    check(!first_started && !second_started, "when_any did not start lazily");
    auto result = co_await std::move(race);
    check(result && result->index() == 0 && *std::get<0>(*result) == 7,
          "first move-only result did not win");
    check(first_started && !second_started, "ready loser ran after the win");
    check(first_destroyed && second_destroyed,
          "when_any returned before the child frames were destroyed");
}

nexio::async::Task<> test_timer_wins(int read_fd, int write_fd) {
    char byte{};
    bool cancelled = false;
    bool read_destroyed = false;
    bool timer_destroyed = false;
    auto result = co_await nexio::async::when_any(
        read_loser(read_fd, byte, cancelled, FrameGuard{read_destroyed}),
        delay(1ms, FrameGuard{timer_destroyed}));
    check(result && result->index() == 1, "timer did not win the race");
    check(
        cancelled && read_destroyed && timer_destroyed,
        "when_any returned before the loser observed cancellation and exited");

    check(::write(write_fd, "v", 1) == 1, "socket write failed");
    auto read = co_await nexio::async::read(read_fd, &byte, 1);
    check(read && *read == 1 && byte == 'v',
          "caller could not reuse the fd after when_any returned");
}

async::Task<> test_mixed_awaitables(int read_fd, int write_fd) {
    char byte{};
    auto race =
        async::when_any(async::read(read_fd, &byte, 1), async::sleep_for(1ms));
    using Result =
        nexio::util::Expected<std::variant<std::size_t, std::monostate>>;
    static_assert(
        std::same_as<async::detail::AwaitValue<decltype(race)>, Result>);
    auto timeout = co_await std::move(race);
    check(timeout && timeout->index() == 1, "direct timer did not win");

    check(::write(write_fd, "x", 1) == 1, "socket write failed");
    auto read = co_await async::when_any(async::sleep_for(1h),
                                         async::read(read_fd, &byte, 1));
    check(read && read->index() == 1 && std::get<1>(*read) == 1 && byte == 'x',
          "read did not win after cancelling the previous fd wait");

    auto ready =
        co_await async::when_any(FreeAwaitable{}, async::sleep_for(1h));
    check(ready && ready->index() == 0, "free operator co_await failed");
}

async::Task<> test_nested_winner() {
    bool started = false;
    bool destroyed = false;
    auto inner = async::when_any(async::sleep_for(1h),
                                 immediate(42, started, FrameGuard{destroyed}));
    static_assert(std::move_constructible<decltype(inner)>);
    static_assert(!std::move_constructible<
                  decltype(std::move(inner).operator co_await())>);

    auto outer =
        async::when_any(async::when_any(async::sleep_for(1h), std::move(inner)),
                        async::sleep_for(1h));
    check(!started, "nested when_any started before co_await");
    auto result = co_await std::move(outer);
    check(result && result->index() == 0 && std::get<0>(*result).index() == 1,
          "wrong winning branch in nested when_any");
    const auto &winner = std::get<1>(std::get<0>(*result));
    check(winner.index() == 1 && *std::get<1>(winner) == 42 && destroyed,
          "nested move-only result or frame cleanup failed");
}

async::Task<> test_outer_timeout() {
    bool first_destroyed = false;
    bool second_destroyed = false;
    auto result = co_await async::when_any(
        async::when_any(delay(1h, FrameGuard{first_destroyed}),
                        delay(1h, FrameGuard{second_destroyed})),
        async::sleep_for(1ms));
    check(result && result->index() == 1, "outer timer did not win");
    check(first_destroyed && second_destroyed,
          "outer timeout returned before nested branches were destroyed");
}

nexio::async::Task<nexio::util::Expected<int>> return_error() {
    co_return nexio::util::Unexpected{
        nexio::util::make_error_code(nexio::util::Error::Timeout)};
}

nexio::async::Task<int> throw_error() {
    throw std::runtime_error("winner exception");
    co_return 0;
}

nexio::async::Task<> test_winner_failure() {
    bool destroyed = false;
    auto result = co_await nexio::async::when_any(
        return_error(), delay(1h, FrameGuard{destroyed}));
    check(!result &&
              result.error() ==
                  nexio::util::make_error_code(nexio::util::Error::Timeout) &&
              destroyed,
          "winning error was not returned after cleanup");

    destroyed = false;
    try {
        // Start the timer first so the winner must cancel a suspended branch.
        (void)co_await nexio::async::when_any(delay(1h, FrameGuard{destroyed}),
                                              throw_error());
    } catch (const std::runtime_error &e) {
        check(destroyed && std::string_view(e.what()) == "winner exception",
              "winning exception did not reach the caller after cleanup");
        co_return;
    }
    throw std::runtime_error("winning exception was not rethrown");
}

nexio::async::Task<> test_partial_submission() {
    bool started = false;
    bool destroyed = false;
    const auto result = co_await nexio::async::when_any(
        immediate(7, started, FrameGuard{destroyed}),
        nexio::async::Task<nexio::util::Expected<>>{});
    check(!result && result.error() == nexio::util::make_error_code(
                                           nexio::util::Error::EmptyTask),
          "when_any did not report an empty branch");
    check(!started && destroyed,
          "partial submission left an outstanding branch");

    const auto empty = co_await nexio::async::when_any(
        nexio::async::Task<nexio::util::Expected<>>{});
    check(!empty && empty.error() == nexio::util::make_error_code(
                                         nexio::util::Error::EmptyTask),
          "when_any did not report a failure before submitting any branch");
}

nexio::async::Task<> test_await_empty_task() {
    const auto result =
        co_await nexio::async::Task<nexio::util::Expected<int>>{};
    check(!result && result.error() == nexio::util::make_error_code(
                                           nexio::util::Error::EmptyTask),
          "awaiting an empty fallible task did not return its error");

    const auto empty = co_await nexio::async::Task<>{};
    check(!empty && empty.error() == nexio::util::make_error_code(
                                         nexio::util::Error::EmptyTask),
          "awaiting an empty Task<> did not return EmptyTask");
}

nexio::async::Task<> observe_parent_stop(bool &observed) {
    bool first_destroyed = false;
    bool second_destroyed = false;
    auto result = co_await nexio::async::when_any(
        delay(1h, FrameGuard{first_destroyed}),
        delay(1h, FrameGuard{second_destroyed}));
    check(!result && result.error() == nexio::util::make_error_code(
                                           nexio::util::Error::Cancelled),
          "parent stop did not cancel the group");
    check(first_destroyed && second_destroyed,
          "parent stop returned with outstanding branches");
    observed = true;
}

async::Task<> observe_nested_stop(bool &observed) {
    bool inner_destroyed = false;
    bool outer_destroyed = false;
    auto result = co_await async::when_any(
        async::when_any(delay(1h, FrameGuard{inner_destroyed}),
                        async::sleep_for(1h)),
        delay(1h, FrameGuard{outer_destroyed}));
    check(!result && result.error() == nexio::util::make_error_code(
                                           nexio::util::Error::Cancelled),
          "parent stop did not cancel the nested group");
    check(inner_destroyed && outer_destroyed,
          "parent stop returned before nested branches were destroyed");
    observed = true;
}

async::Task<> test_scope_stop() {
    bool parent = false;
    bool nested = false;
    auto result = co_await async::when_any(observe_parent_stop(parent),
                                           observe_nested_stop(nested),
                                           async::sleep_for(1ms));
    check(result && result->index() == 2 && parent && nested,
          "outer winner did not drain both scopes");
    check((co_await async::sleep_for(0ms)).has_value(),
          "branch cancellation escaped into the caller");
}
} // namespace

int main() {
    auto &loop = nexio::async::detail::Loop::current();
    const auto empty = nexio::async::spawn(nexio::async::Task<>{});
    check(!empty && empty.error() == nexio::util::make_error_code(
                                         nexio::util::Error::EmptyTask),
          "spawn did not report an empty task");
    const auto submitted = nexio::async::spawn(test_await_empty_task());
    check(submitted.has_value(), "spawn failed");
    check(nexio::async::spawn(test_immediate_winner()).has_value(),
          "spawn failed");
    check(nexio::async::spawn(test_winner_failure()).has_value(),
          "spawn failed");
    check(nexio::async::spawn(test_partial_submission()).has_value(),
          "spawn failed");
    check(async::spawn(test_nested_winner()).has_value(), "spawn failed");
    check(async::spawn(test_outer_timeout()).has_value(), "spawn failed");
    check(loop.run_until_idle().has_value(), "Loop::run_until_idle failed");

    int fds[2];
    check(::socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK, 0, fds) == 0,
          "socketpair failed");
    test_cancel_pending(loop, fds[0]);
    check(nexio::async::spawn(test_timer_wins(fds[0], fds[1])).has_value(),
          "spawn failed");
    check(loop.run_until_idle().has_value(), "Loop::run_until_idle failed");
    check(async::spawn(test_mixed_awaitables(fds[0], fds[1])).has_value(),
          "spawn failed");
    check(loop.run_until_idle().has_value() && loop.empty(),
          "mixed race did not finish");
    ::close(fds[0]);
    ::close(fds[1]);

    check(async::spawn(test_scope_stop()).has_value(), "spawn failed");
    check(loop.run_until_idle().has_value() && loop.empty(),
          "nested cancellation leaked tasks");
}
