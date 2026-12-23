#include "vexio/async/sleep.hpp"
#include "vexio/util/expected.hpp"
#include "vexio/vexio.hpp"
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
using vexio::async::Task;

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
concept ValidBranch = requires { vexio::async::when_any(ReadyValue<T>{}); };

static_assert(ValidTask<void>);
static_assert(ValidTask<vexio::util::Expected<>>);
static_assert(ValidTask<std::unique_ptr<int>>);
static_assert(ValidTask<vexio::util::Expected<std::unique_ptr<int>>>);
static_assert(!ValidTask<ThrowingMove>);
static_assert(!ValidTask<vexio::util::Expected<ThrowingMove>>);
static_assert(ValidBranch<std::unique_ptr<int>>);
static_assert(!ValidBranch<ThrowingMove>);
static_assert(!ValidBranch<vexio::util::Expected<ThrowingMove>>);

static_assert(!std::is_copy_constructible_v<Task<>>);
static_assert(!std::is_copy_constructible_v<Task<int>>);
static_assert(!std::is_copy_assignable_v<Task<>>);
static_assert(!std::is_copy_assignable_v<Task<int>>);

static_assert(std::movable<Task<>>);
static_assert(std::movable<Task<int>>);

static_assert(std::same_as<vexio::async::Task<int>::result_type,
                           vexio::util::Expected<int>>);
static_assert(
    std::same_as<vexio::async::Task<>::result_type, vexio::util::Expected<>>);
static_assert(
    std::same_as<vexio::async::Task<vexio::util::Expected<int>>::result_type,
                 vexio::util::Expected<int>>);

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

vexio::async::Task<vexio::util::Expected<>> await_ready_values(bool &finished) {
    vexio::util::Expected<int> value{7};
    auto &reference = co_await value;
    reference = 9;
    const auto &const_reference = co_await std::as_const(value);
    check(&reference == &const_reference && const_reference == 9,
          "co_await did not preserve the Expected lvalue");
    co_await vexio::util::Expected<>{};
    finished = true;
    co_return vexio::util::Expected<>{};
}

vexio::async::Task<std::unique_ptr<int>> make_value() {
    co_return std::make_unique<int>(42);
}

vexio::async::Task<int> await_child_value() {
    auto value = co_awaits make_value();
    co_return *value;
}

vexio::async::Task<int> fail(BranchState &state, std::error_code error) {
    const FrameGuard guard{state.destroyed};
    co_await vexio::util::Expected<>{vexio::util::Unexpected{error}};
    state.continued = true;
    co_return 0;
}

vexio::async::Task<int> return_failure(std::error_code error) {
    co_return vexio::util::Unexpected{error};
}

vexio::async::Task<> throw_in_task(bool &destroyed) {
    const FrameGuard guard{destroyed};
    throw std::runtime_error("task exception");
    co_return;
}

vexio::async::Task<int> forward_exception(bool &destroyed) {
    co_awaits throw_in_task(destroyed);
    co_return 0;
}

vexio::async::Task<> check_child_exception() {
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
        auto &loop = vexio::async::Loop::current();
        bool destroyed = false;
        if (!vexio::async::spawn(throw_in_task(destroyed))) {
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

void test_detached_errors(vexio::async::Loop &loop) {
    bool continued = false;
    auto error = std::make_error_code(std::errc::permission_denied);
    check(vexio::async::spawn(return_failure(error)).has_value(),
          "fallible task submission failed");
    check(vexio::async::spawn(await_ready_values(continued)).has_value(),
          "second submission failed");
    auto result = loop.run_until_idle();
    check(!result && result.error() == error && !loop.is_running() &&
              !continued,
          "detached task error did not reach run");
    check(loop.run_until_idle().has_value() && continued && loop.empty(),
          "failed task lost the rest of the ready queue");
}

vexio::async::Task<> forward_failure(BranchState &parent,
                                     vexio::async::Task<int> child) {
    const FrameGuard guard{parent.destroyed};
    (void)co_await co_await std::move(child);
    parent.continued = true;
}

vexio::async::Task<vexio::util::Expected<>>
wait_indefinitely(BranchState &state) {
    const FrameGuard guard{state.destroyed};
    co_await co_await vexio::async::sleep_for(1h);
    state.continued = true;
    co_return vexio::util::Expected<>{};
}

vexio::async::Task<> test_short_circuit() {
    const auto value = co_await await_child_value();
    check(value && *value == 42, "double co_await lost a move-only result");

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
    const auto race = co_await vexio::async::when_any(wait_indefinitely(loser),
                                                      fail(winner, error));
    check(!race && race.error() == error && !winner.continued,
          "when_any did not collect the short-circuited winner's error");
    check(winner.destroyed && loser.destroyed && !loser.continued,
          "when_any did not clean up both short-circuited branches");
}
} // namespace

int main() {
    test_detached_exception();
    auto &loop = vexio::async::Loop::current();
    bool finished = false;
    check(vexio::async::spawn(await_ready_values(finished)).has_value(),
          "spawn failed");
    check(loop.run_once().has_value(), "Loop::run_once failed");
    check(finished, "awaiting a successful Expected suspended the task");
    test_detached_errors(loop);
    check(vexio::async::spawn(check_child_exception()).has_value(),
          "spawn failed");
    check(vexio::async::spawn(test_short_circuit()).has_value(),
          "spawn failed");
    check(loop.run_until_idle().has_value(), "Loop::run_until_idle failed");
}
