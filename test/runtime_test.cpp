#include "nexio/async/runtime.hpp"
#include "nexio/async/sleep.hpp"
#include "nexio/async/when_any.hpp"
#include <atomic>
#include <chrono>
#include <cstddef>
#include <latch>
#include <limits>
#include <stdexcept>
#include <stop_token>
#include <system_error>
#include <thread>
#include <type_traits>
#include <unistd.h>
#include <utility>

namespace {
namespace async = nexio::async;
using async::Runtime;
using async::Task;
using async::detail::Loop;
using nexio::util::Error;
using nexio::util::Expected;
using nexio::util::Unexpected;
using namespace std::chrono_literals;

static_assert(!std::is_default_constructible_v<Runtime>);
static_assert(!std::is_copy_constructible_v<Runtime>);
static_assert(!std::is_move_constructible_v<Runtime>);

void check(bool condition, const char *message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

Task<> mark(bool &called) {
    called = true;
    co_return;
}

Task<Expected<int>> entry(std::thread::id owner, std::stop_token &token) {
    check(std::this_thread::get_id() == owner,
          "entry started on another worker");
    check(Loop::current().is_running(), "entry outside loop");
    token = co_await async::current_stop_token();
    check(token.stop_possible() && !token.stop_requested(),
          "invalid entry token");
    co_awaits async::sleep_for(1ms);
    co_return 42;
}

void test_restart() {
    auto &runtime = Runtime::instance();
    for (auto count : {1, 4, 2, 1}) {
        std::stop_token token;
        auto result =
            runtime.run(entry(std::this_thread::get_id(), token), count);
        check(result && token.stop_requested(), "entry did not stop workers");
        check(Loop::current().empty() && !Loop::current().is_running(),
              "caller loop still busy");
        check(async::detail::Coordinator::shared().workers().size() == 0,
              "worker still registered after run");
    }
}

Task<> hold(std::latch &started, std::latch &release, bool &nested_rejected) {
    bool called = false;
    auto result = Runtime::instance().run(mark(called));
    nested_rejected =
        !result && result.error() == make_error_code(Error::InvalidOperation) &&
        !called;
    started.count_down();
    release.wait();
    co_return;
}

void test_exclusive_run() {
    auto &runtime = Runtime::instance();
    std::latch started{1}, release{1};
    bool nested_rejected = false;
    Expected<> first;
    std::jthread owner([&] {
        first =
            Runtime::instance().run(hold(started, release, nested_rejected), 2);
    });
    started.wait();
    bool called = false;
    auto second = runtime.run(mark(called), 2);
    release.count_down();
    owner.join();
    check(first && nested_rejected, "reentrant run accepted");
    check(!second &&
              second.error() == make_error_code(Error::InvalidOperation) &&
              !called,
          "concurrent run accepted");
    check(runtime.run(mark(called)) && called, "runtime remained locked");
}

Task<Expected<>> fail(Error error = Error::Timeout) {
    co_return Unexpected{make_error_code(error)};
}

Task<Expected<>> wait_for_failure(bool &cancelled) {
    auto token = co_await async::current_stop_token();
    co_await async::spawn(fail(), token);
    auto result = co_await async::sleep_for(1h);
    cancelled = !result && result.error() == make_error_code(Error::Cancelled);
    co_return {};
}

Task<Expected<>> consecutive_failures(bool &cancelled) {
    // Errors during cleanup must not replace the original timeout.
    for (auto error :
         {Error::Timeout, Error::BrokenPipe, Error::ConnectionReset}) {
        co_await async::spawn(fail(error));
    }
    auto result = co_await async::sleep_for(1h);
    cancelled = !result && result.error() == make_error_code(Error::Cancelled);
    co_return {};
}

struct DestroyCounter {
    explicit DestroyCounter(std::atomic<std::size_t> &count) : count_(&count) {
    }

    DestroyCounter(DestroyCounter &&other) noexcept
        : count_(std::exchange(other.count_, nullptr)) {
    }

    ~DestroyCounter() {
        if (count_) {
            count_->fetch_add(1, std::memory_order_relaxed);
        }
    }

  private:
    std::atomic<std::size_t> *count_;
};

Task<> hold_until_run(DestroyCounter, std::atomic<std::size_t> &ran) {
    ran.fetch_add(1, std::memory_order_relaxed);
    co_return;
}

Task<Expected<>> overflow_then_fail(std::atomic<std::size_t> &destroyed,
                                    std::atomic<std::size_t> &ran) {
    auto token = co_await async::current_stop_token();
    // Fill the local queue so fail() spills half of the tasks into GlobalQueue
    // and later runs when the local queue is empty.
    for (std::size_t i = 0; i < async::detail::LocalQueue::capacity; ++i) {
        co_await async::spawn(hold_until_run(DestroyCounter{destroyed}, ran),
                              token);
    }
    co_await async::spawn(fail(Error::Timeout));
    co_return {};
}

Task<> throw_error() {
    throw std::system_error(std::make_error_code(std::errc::io_error));
    co_return;
}

Task<> release_peer(std::latch &release) {
    release.count_down();
    co_return;
}

struct Handoff {
    std::thread::id owner{std::this_thread::get_id()};
    std::latch both{2};
    std::latch release{1};
};

Task<Expected<>> branch(Handoff &handoff) {
    handoff.both.arrive_and_wait();
    if (std::this_thread::get_id() == handoff.owner) {
        // Only the owner can run this task, after completing its branch.
        co_await async::spawn(release_peer(handoff.release));
    } else {
        handoff.release.wait();
    }
    co_return {};
}

struct EntryError {
    std::thread::id worker;
};

Task<Expected<>> throw_after_handoff(Handoff &handoff, std::stop_token &token) {
    token = co_await async::current_stop_token();
    co_awaits async::when_any(branch(handoff), branch(handoff));
    throw EntryError{std::this_thread::get_id()};
}

void test_exceptions() {
    auto &runtime = Runtime::instance();
    for (auto count : {1, 3}) {
        try {
            (void)runtime.run(throw_error(), count);
            check(false, "entry exception was swallowed");
        } catch (const std::system_error &e) {
            check(e.code() == std::errc::io_error, "lost entry exception");
        }
    }

    Handoff handoff;
    std::stop_token token;
    try {
        (void)runtime.run(throw_after_handoff(handoff, token), 2);
        check(false, "lost exception after migration");
    } catch (const EntryError &e) {
        check(e.worker != handoff.owner && token.stop_requested() &&
                  async::detail::Coordinator::shared().workers().size() == 0 &&
                  Loop::current().empty() && !Loop::current().is_running(),
              "exception propagated before worker cleanup");
    }
    bool called = false;
    check(runtime.run(mark(called), 2) && called,
          "could not restart after exception");
}

void test_errors() {
    auto &runtime = Runtime::instance();
    bool called = false;
    for (auto count :
         {std::size_t{0}, std::numeric_limits<std::size_t>::max()}) {
        auto invalid = runtime.run(mark(called), count);
        check(!invalid &&
                  invalid.error() == make_error_code(Error::InvalidOperation) &&
                  !called,
              "invalid worker count accepted");
    }
    auto empty = runtime.run(Task<>{}, 2);
    check(!empty && empty.error() == make_error_code(Error::EmptyTask),
          "empty entry accepted");

    auto &loop = Loop::current();
    check(async::spawn(mark(called)).has_value(), "submit failed");
    bool entry_called = false;
    auto busy = runtime.run(mark(entry_called), 2);
    check(!busy && busy.error() == make_error_code(Error::InvalidOperation) &&
              !called && !entry_called,
          "took over a busy loop");
    check(loop.run_until_idle() && called, "lost pending task");

    auto failed = runtime.run(fail(), 3);
    check(!failed && failed.error() == make_error_code(Error::Timeout),
          "lost entry error");
    bool cancelled = false;
    auto worker_error = runtime.run(wait_for_failure(cancelled), 4);
    check(!worker_error &&
              worker_error.error() == make_error_code(Error::Timeout) &&
              cancelled,
          "worker failure did not cancel waiting entry");
    cancelled = false;
    auto repeated = runtime.run(consecutive_failures(cancelled));
    check(!repeated && repeated.error() == make_error_code(Error::Timeout) &&
              cancelled && loop.empty(),
          "another failed task interrupted cleanup");

    for (std::size_t workers : {std::size_t{1}, std::size_t{2}}) {
        std::atomic<std::size_t> destroyed{0};
        std::atomic<std::size_t> ran{0};
        auto overflowed =
            runtime.run(overflow_then_fail(destroyed, ran), workers);
        check(!overflowed &&
                  overflowed.error() == make_error_code(Error::Timeout),
              "lost failure after global queue overflow");
        check(async::detail::Coordinator::shared().global().empty() &&
                  destroyed.load(std::memory_order_relaxed) ==
                      async::detail::LocalQueue::capacity &&
                  (workers > 1 || ran.load(std::memory_order_relaxed) == 0) &&
                  loop.empty() && !loop.has_work(),
              "worker failure leaked tasks in GlobalQueue");
    }

    check(runtime.run(mark(entry_called), 2) && entry_called,
          "could not restart after failure");
}
} // namespace

int main() {
    ::alarm(15);
    test_restart();
    test_exclusive_run();
    test_errors();
    test_exceptions();
}
