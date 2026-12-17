#include "vexio/async/io.hpp"
#include "vexio/async/sleep.hpp"
#include "vexio/util/expected.hpp"
#include "vexio/vexio.hpp"
#include <chrono>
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

vexio::async::Task<std::unique_ptr<int>>
immediate(int value, bool &started, FrameGuard) {
    started = true;
    co_return std::make_unique<int>(value);
}

vexio::async::Task<vexio::util::Expected<>>
delay(std::chrono::milliseconds duration, FrameGuard) {
    co_return co_await vexio::async::sleep_for(duration);
}

vexio::async::Task<vexio::util::Expected<std::size_t>>
read_loser(int fd, char &byte, bool &cancelled, FrameGuard) {
    auto result = co_await vexio::async::read(fd, &byte, 1);
    cancelled = !result && result.error() == vexio::util::make_error_code(
                                                 vexio::util::Error::Cancelled);
    if (cancelled) {
        throw std::runtime_error("loser exception");
    }
    co_return result;
}

vexio::async::Task<> test_immediate_winner() {
    bool first_started = false;
    bool second_started = false;
    bool first_destroyed = false;
    bool second_destroyed = false;
    auto race = vexio::async::when_any(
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

vexio::async::Task<> test_timer_wins(int read_fd, int write_fd) {
    char byte{};
    bool cancelled = false;
    bool read_destroyed = false;
    bool timer_destroyed = false;
    auto result = co_await vexio::async::when_any(
        read_loser(read_fd, byte, cancelled, FrameGuard{read_destroyed}),
        delay(1ms, FrameGuard{timer_destroyed}));
    check(result && result->index() == 1, "timer did not win the race");
    check(
        cancelled && read_destroyed && timer_destroyed,
        "when_any returned before the loser observed cancellation and exited");

    check(::write(write_fd, "v", 1) == 1, "socket write failed");
    auto read = co_await vexio::async::read(read_fd, &byte, 1);
    check(read && *read == 1 && byte == 'v',
          "caller could not reuse the fd after when_any returned");
}

vexio::async::Task<vexio::util::Expected<int>> return_error() {
    co_return vexio::util::Unexpected{
        vexio::util::make_error_code(vexio::util::Error::Timeout)};
}

vexio::async::Task<int> throw_error() {
    throw std::runtime_error("winner exception");
    co_return 0;
}

vexio::async::Task<> test_winner_failure() {
    bool destroyed = false;
    auto result = co_await vexio::async::when_any(
        return_error(), delay(1h, FrameGuard{destroyed}));
    check(!result &&
              result.error() ==
                  vexio::util::make_error_code(vexio::util::Error::Timeout) &&
              destroyed,
          "winning error was not returned after cleanup");

    destroyed = false;
    try {
        // Start the timer first so the winner must cancel a suspended branch.
        (void)co_await vexio::async::when_any(delay(1h, FrameGuard{destroyed}),
                                              throw_error());
    } catch (const std::runtime_error &e) {
        check(destroyed && std::string_view(e.what()) == "winner exception",
              "winning exception did not reach the caller after cleanup");
        co_return;
    }
    throw std::runtime_error("winning exception was not rethrown");
}

vexio::async::Task<> test_partial_submission() {
    bool started = false;
    bool destroyed = false;
    const auto result = co_await vexio::async::when_any(
        immediate(7, started, FrameGuard{destroyed}),
        vexio::async::Task<vexio::util::Expected<>>{});
    check(!result && result.error() == vexio::util::make_error_code(
                                           vexio::util::Error::EmptyTask),
          "when_any did not report an empty branch");
    check(!started && destroyed,
          "partial submission left an outstanding branch");

    const auto empty = co_await vexio::async::when_any(
        vexio::async::Task<vexio::util::Expected<>>{});
    check(!empty && empty.error() == vexio::util::make_error_code(
                                         vexio::util::Error::EmptyTask),
          "when_any did not report a failure before submitting any branch");
}

vexio::async::Task<> test_await_empty_task() {
    const auto result =
        co_await vexio::async::Task<vexio::util::Expected<int>>{};
    check(!result && result.error() == vexio::util::make_error_code(
                                           vexio::util::Error::EmptyTask),
          "awaiting an empty fallible task did not return its error");

    const auto empty = co_await vexio::async::Task<>{};
    check(!empty && empty.error() == vexio::util::make_error_code(
                                         vexio::util::Error::EmptyTask),
          "awaiting an empty Task<> did not return EmptyTask");
}

vexio::async::Task<> observe_parent_stop() {
    bool first_destroyed = false;
    bool second_destroyed = false;
    auto result = co_await vexio::async::when_any(
        delay(1h, FrameGuard{first_destroyed}),
        delay(1h, FrameGuard{second_destroyed}));
    check(!result && result.error() == vexio::util::make_error_code(
                                           vexio::util::Error::Cancelled),
          "parent stop did not cancel the group");
    check(first_destroyed && second_destroyed,
          "parent stop returned with outstanding branches");
}
} // namespace

int main() {
    auto &loop = vexio::async::Loop::current();
    const auto empty = vexio::async::spawn(loop, vexio::async::Task<>{});
    check(!empty && empty.error() == vexio::util::make_error_code(
                                         vexio::util::Error::EmptyTask),
          "spawn did not report an empty task");
    const auto submitted = vexio::async::spawn(loop, test_await_empty_task());
    check(submitted && *submitted != vexio::async::TaskId::null,
          "spawn did not return a task ID");
    check(vexio::async::spawn(loop, test_immediate_winner()).has_value(),
          "spawn failed");
    check(vexio::async::spawn(loop, test_winner_failure()).has_value(),
          "spawn failed");
    check(vexio::async::spawn(loop, test_partial_submission()).has_value(),
          "spawn failed");
    check(loop.run().has_value(), "Loop::run failed");

    int fds[2];
    check(::socketpair(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK, 0, fds) == 0,
          "socketpair failed");
    check(
        vexio::async::spawn(loop, test_timer_wins(fds[0], fds[1])).has_value(),
        "spawn failed");
    check(loop.run().has_value(), "Loop::run failed");
    ::close(fds[0]);
    ::close(fds[1]);

    std::stop_source source;
    check(vexio::async::spawn(loop, observe_parent_stop(), source.get_token())
              .has_value(),
          "spawn failed");
    check(loop.run_once().has_value(),
          "Loop::run_once failed"); // Start the parent.
    check(loop.run_once().has_value(),
          "Loop::run_once failed"); // Submit the branches.
    check(loop.run_once().has_value(),
          "Loop::run_once failed"); // Register the timers.
    check(source.request_stop(), "could not request parent stop");
    check(loop.run().has_value(), "Loop::run failed");
}
