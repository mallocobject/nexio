#include "nexio/async/loop.hpp"
#include "nexio/async/sleep.hpp"
#include "nexio/nexio.hpp"
#include "nexio/util/expected.hpp"
#include <chrono>
#include <concepts>
#include <coroutine>
#include <exception>
#include <memory>
#include <stdexcept>
#include <string_view>
#include <sys/wait.h>
#include <system_error>
#include <type_traits>
#include <unistd.h>
#include <utility>

using namespace std::chrono_literals;

namespace {
using nexio::async::Task;

struct ThrowingMove {
    ThrowingMove() = default;
    ThrowingMove(ThrowingMove &&) noexcept(false);
};

template <typename T>
struct ReadyValue : std::suspend_never {
    T await_resume() const {
        return {};
    }
};

template <typename T>
concept ValidTask = requires { typename Task<T>; };

template <typename T>
concept ValidBranch = requires { nexio::async::when_any(ReadyValue<T>{}); };

static_assert(ValidTask<void>);
static_assert(ValidTask<nexio::util::Expected<>>);
static_assert(ValidTask<std::unique_ptr<int>>);
static_assert(ValidTask<nexio::util::Expected<std::unique_ptr<int>>>);
static_assert(!ValidTask<ThrowingMove>);
static_assert(!ValidTask<nexio::util::Expected<ThrowingMove>>);
static_assert(ValidBranch<std::unique_ptr<int>>);
static_assert(!ValidBranch<ThrowingMove>);
static_assert(!ValidBranch<nexio::util::Expected<ThrowingMove>>);

static_assert(!std::is_copy_constructible_v<Task<>>);
static_assert(!std::is_copy_constructible_v<Task<int>>);
static_assert(!std::is_copy_assignable_v<Task<>>);
static_assert(!std::is_copy_assignable_v<Task<int>>);

static_assert(std::movable<Task<>>);
static_assert(std::movable<Task<int>>);

static_assert(std::same_as<nexio::async::Task<int>::result_type, int>);
static_assert(std::same_as<nexio::async::Task<>::result_type, void>);
static_assert(
    std::same_as<nexio::async::Task<nexio::util::Expected<int>>::result_type,
                 nexio::util::Expected<int>>);

void check(bool condition, const char *message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

struct FrameGuard {
    bool &destroyed;

    ~FrameGuard() {
        destroyed = true;
    }
};

struct BranchState {
    bool continued{false};
    bool destroyed{false};
};

nexio::async::Task<nexio::util::Expected<>> await_ready_values(bool &finished) {
    nexio::util::Expected<int> value{7};
    auto &reference = co_await value;
    reference = 9;
    const auto &const_reference = co_await std::as_const(value);
    check(&reference == &const_reference && const_reference == 9,
          "co_await did not preserve the Expected lvalue");
    co_await nexio::util::Expected<>{};
    finished = true;
    co_return nexio::util::Expected<>{};
}

nexio::async::Task<std::unique_ptr<int>> make_value() {
    co_return std::make_unique<int>(42);
}

nexio::async::Task<int> await_child_value() {
    auto value = co_await make_value();
    co_return *value;
}

nexio::async::Task<nexio::util::Expected<std::unique_ptr<int>>>
make_expected_value() {
    co_return std::make_unique<int>(42);
}

nexio::async::Task<nexio::util::Expected<int>> await_expected_child_value() {
    auto value = co_awaits make_expected_value();
    co_return *value;
}

nexio::async::Task<nexio::util::Expected<int>> fail(BranchState &state,
                                                    std::error_code error) {
    const FrameGuard guard{state.destroyed};
    co_await nexio::util::Expected<>{nexio::util::Unexpected{error}};
    state.continued = true;
    co_return 0;
}

nexio::async::Task<nexio::util::Expected<int>>
return_failure(std::error_code error) {
    co_return nexio::util::Unexpected{error};
}

nexio::async::Task<> throw_in_task(bool &destroyed) {
    const FrameGuard guard{destroyed};
    throw std::runtime_error("task exception");
    co_return;
}

nexio::async::Task<int> forward_exception(bool &destroyed) {
    co_await throw_in_task(destroyed);
    co_return 0;
}

nexio::async::Task<> check_child_exception() {
    bool destroyed = false;
    try {
        (void)co_await forward_exception(destroyed);
    } catch (const std::runtime_error &e) {
        check(destroyed && std::string_view(e.what()) == "task exception",
              "nested task lost the original exception or skipped cleanup");
        co_return;
    }
    throw std::runtime_error("child exception did not reach its parent");
}

void test_detached_exception() {
    // Isolate termination from the test runner and distinguish it from an
    // exception escaping Loop::run_until_idle().
    const auto child = ::fork();
    check(child >= 0, "fork failed");
    if (child == 0) {
        auto &loop = nexio::async::detail::Loop::current();
        bool destroyed = false;
        if (!nexio::async::spawn(throw_in_task(destroyed))) {
            ::_exit(1);
        }
        std::set_terminate([] { ::_exit(86); });
        try {
            (void)loop.run_until_idle();
        } catch (...) {
            ::_exit(2);
        }
        ::_exit(3);
    }
    int status = 0;
    check(::waitpid(child, &status, 0) == child && WIFEXITED(status) &&
              WEXITSTATUS(status) == 86,
          "detached exception did not invoke std::terminate");
}

void test_detached_errors(nexio::async::detail::Loop &loop) {
    bool continued = false;
    auto error = std::make_error_code(std::errc::permission_denied);
    check(nexio::async::spawn(return_failure(error)).has_value(),
          "fallible task submission failed");
    check(nexio::async::spawn(await_ready_values(continued)).has_value(),
          "second submission failed");
    auto result = loop.run_until_idle();
    check(!result && result.error() == error && !loop.is_running() &&
              !continued,
          "detached task error did not reach run");
    check(loop.run_until_idle().has_value() && continued && loop.empty(),
          "failed task lost the rest of the ready queue");
}

nexio::async::Task<nexio::util::Expected<>>
forward_failure(BranchState &parent,
                nexio::async::Task<nexio::util::Expected<int>> child) {
    const FrameGuard guard{parent.destroyed};
    (void)co_await co_await std::move(child);
    parent.continued = true;
    co_return {};
}

nexio::async::Task<nexio::util::Expected<>>
wait_indefinitely(BranchState &state) {
    const FrameGuard guard{state.destroyed};
    co_await co_await nexio::async::sleep_for(1h);
    state.continued = true;
    co_return nexio::util::Expected<>{};
}

struct NonDefaultValue {
    int code;
    explicit NonDefaultValue(int code) : code(code) {
    }
};

nexio::async::Task<NonDefaultValue>
infallible_under_stop(bool &inner_cancelled) {
    const auto sleep_res = co_await nexio::async::sleep_for(1h);
    inner_cancelled =
        !sleep_res && sleep_res.error() == nexio::util::make_error_code(
                                               nexio::util::Error::Cancelled);
    co_return NonDefaultValue{77};
}

nexio::async::Task<> await_queued_infallible(
    bool &inner_cancelled,
    int &observed_code,
    std::size_t depth = nexio::async::detail::Scheduler::run_next_limit) {
    if (depth) {
        co_await await_queued_infallible(
            inner_cancelled, observed_code, depth - 1);
        co_return;
    }
    const auto val = co_await infallible_under_stop(inner_cancelled);
    observed_code = val.code;
}

nexio::async::Task<> test_short_circuit() {
    const int plain_value = co_await await_child_value();
    check(plain_value == 42, "single co_await lost an infallible result");

    const auto value = co_await await_expected_child_value();
    check(value && *value == 42, "double co_await lost a move-only result");

    bool inner_cancelled = false;
    int observed_code = 0;
    const auto infallible_race = co_await nexio::async::when_any(
        await_queued_infallible(inner_cancelled, observed_code),
        nexio::async::sleep_for(0ns));
    check(
        infallible_race && infallible_race->index() == 1 && inner_cancelled &&
            observed_code == 77,
        "queued infallible child failed to construct value or lost stop_token");

    const auto error = std::make_error_code(std::errc::permission_denied);
    BranchState ordinary_return;
    const auto forwarded =
        co_await forward_failure(ordinary_return, return_failure(error));
    check(!forwarded && forwarded.error() == error &&
              !ordinary_return.continued && ordinary_return.destroyed,
          "double co_await did not short circuit after a normal error return");

    BranchState child;
    BranchState parent;
    const auto result = co_await forward_failure(parent, fail(child, error));
    check(!result && result.error() == error,
          "short circuit changed the error");
    check(!child.continued && !parent.continued,
          "a short-circuited task continued executing");
    check(child.destroyed && parent.destroyed,
          "short-circuited frames outlived their awaiting task");

    BranchState winner;
    BranchState loser;
    const auto race = co_await nexio::async::when_any(wait_indefinitely(loser),
                                                      fail(winner, error));
    check(!race && race.error() == error && !winner.continued,
          "when_any did not collect the short-circuited winner's error");
    check(winner.destroyed && loser.destroyed && !loser.continued,
          "when_any did not clean up both short-circuited branches");
}
} // namespace

int main() {
    test_detached_exception();
    auto &loop = nexio::async::detail::Loop::current();
    bool finished = false;
    check(nexio::async::spawn(await_ready_values(finished)).has_value(),
          "spawn failed");
    check(loop.run_once().has_value(), "Loop::run_once failed");
    check(finished, "awaiting a successful Expected suspended the task");
    test_detached_errors(loop);
    check(nexio::async::spawn(check_child_exception()).has_value(),
          "spawn failed");
    check(nexio::async::spawn(test_short_circuit()).has_value(),
          "spawn failed");
    check(loop.run_until_idle().has_value(), "Loop::run_until_idle failed");
}
