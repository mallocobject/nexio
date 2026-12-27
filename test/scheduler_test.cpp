#include "nexio/async/scheduler.hpp"
#include "ready_queue_test.hpp"
#include <algorithm>
#include <array>
#include <atomic>
#include <barrier>
#include <coroutine>
#include <cstddef>
#include <latch>
#include <memory>
#include <stop_token>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

namespace queue_test {
async::Task<> record(std::size_t id, std::vector<std::size_t> &order) {
    order.push_back(id);
    co_return;
}

void test_global_interval(Loop &loop) {
    // Leave the counter one dispatch into its interval across run_once().
    std::size_t dispatches = 0;
    check(async::spawn(increment(dispatches)) && loop.run_once() &&
              dispatches == 1,
          "initial dispatch failed");
    constexpr auto count = 2 * LocalQueue::capacity;
    std::vector<std::size_t> order;
    order.reserve(count);
    for (std::size_t i = 0; i < count; ++i) {
        check(async::spawn(record(i, order)).has_value(),
              "queue submission failed");
    }

    // Two spills leave [0, 256) global and [256, 512) local. Both stay busy.
    check(loop.run_once() && order.size() == Scheduler::budget,
          "global dispatches exceeded or reduced the budget");
    std::size_t global = 0, local = LocalQueue::capacity;
    for (std::size_t id : order) {
        const bool due = ++dispatches % Scheduler::global_queue_interval == 0;
        check(id == (due ? global++ : local++),
              "wrong global dispatch interval or queue order");
    }
    check(loop.run_until_idle() && order.size() == count && loop.empty(),
          "lost tasks after periodic global dispatch");
    std::ranges::sort(order);
    for (std::size_t i = 0; i < order.size(); ++i) {
        check(order[i] == i, "missing or duplicate dispatch");
    }
}

async::Task<>
parent(std::size_t &started, std::size_t &children, std::size_t &finished) {
    ++started;
    co_await increment(children);
    ++finished;
}

async::Task<> chain(std::vector<std::size_t> &order) {
    for (std::size_t i = 1; i <= 10; ++i) {
        co_await record(i, order);
    }
}

void test_run_next(Loop &loop) {
    std::vector<std::size_t> order;
    check(async::spawn(chain(order)) && async::spawn(record(0, order)) &&
              loop.run_until_idle() && order.size() == 11,
          "lost task in run_next chain");
    check(order.front() == 1 && order[(Scheduler::run_next_limit + 1) / 2] == 0,
          "run_next skipped a continuation or starved the local queue");
}

void test_same_round(Loop &loop) {
    std::size_t started = 0, children = 0, finished = 0;
    check(async::spawn(parent(started, children, finished)) &&
              loop.run_once() && loop.empty() && started == 1 &&
              children == 1 && finished == 1,
          "newly submitted child or woken parent missed the round");
}

struct WaitProbe {
    std::size_t &commits;
    bool notified{};

    bool await_ready() const noexcept {
        return false;
    }

    void await_suspend(std::coroutine_handle<>) noexcept {
        async::detail::current_scheduler().defer_wait(*this);
        // Only the first wait receives a notification before registration.
        notified = commits == 0;
    }

    static async::Task<> notify(TaskPromiseBase &task) {
        async::detail::current_scheduler().wake(task);
        co_return;
    }

    void commit_wait(TaskPromiseBase &task) noexcept {
        check(task.state == async::detail::TaskState::Waiting,
              "registered before suspension");
        ++commits;
        if (notified) {
            async::detail::current_scheduler().wake(task);
            return;
        }

        // Join after the remote worker has resumed and destroyed this frame.
        std::jthread([&task] {
            check(async::spawn(notify(task)) &&
                      Loop::current().run_until_idle(),
                  "remote wake failed");
        }).join();
    }

    void await_resume() const noexcept {
    }
};

async::Task<> wait_sequence(std::size_t &commits, std::size_t &steps) {
    co_await WaitProbe{commits};
    ++steps;
    co_await increment(steps);
    co_await WaitProbe{commits};
    ++steps;
}

void test_deferred_wait(Loop &loop) {
    std::size_t commits = 0, steps = 0;
    check(async::spawn(wait_sequence(commits, steps)) &&
              loop.run_until_idle() && loop.empty() && commits == 2 &&
              steps == 3,
          "lost or repeated deferred wait");
}

void test_budget(Loop &loop) {
    constexpr auto budget = Scheduler::budget;
    static_assert(budget == 256);
    constexpr auto count = 4 * budget + 1;
    std::size_t started = 0, children = 0, finished = 0;
    for (std::size_t i = 0; i < count; ++i) {
        check(async::spawn(parent(started, children, finished)).has_value(),
              "parent submission failed");
    }
    // Each parent takes three dispatches, including the child and wakeup.
    for (std::size_t done = 0; done < count * 3; done += budget) {
        const auto expected = std::min(done + budget, count * 3);
        check(loop.run_once() && started + children + finished == expected,
              "wrong dispatch count across queue refills");
    }
    check(started == count && children == count && finished == count &&
              loop.empty(),
          "lost tasks across rounds");
}

async::Task<nexio::util::Expected<int>> fail() {
    co_return nexio::util::Unexpected{
        std::make_error_code(std::errc::permission_denied)};
}

void test_retry(bool submit_children) {
    // Run on a fresh Loop so the first global tick is deterministic.
    auto &loop = Loop::current();
    std::size_t started = 0, children = 0, finished = 0;
    // Overflow puts the failing task at the global head.
    check(async::spawn(fail()).has_value(), "submit failure");
    for (std::size_t i = 0; i < LocalQueue::capacity; ++i) {
        // Keep a parent in run_next when the periodic global dispatch fails.
        const bool first_local = i + 1 == LocalQueue::capacity / 2;
        auto task = submit_children && !first_local
                        ? parent(started, children, finished)
                        : increment(finished);
        check(async::spawn(std::move(task)).has_value(), "submit task");
    }
    const auto result = loop.run_once();
    check(
        !result && result.error() == std::errc::permission_denied &&
            started + children + finished ==
                Scheduler::global_queue_interval - 1 &&
            (!submit_children || (started == children && children == finished)),
        "unexpected state after error");
    check(loop.run_until_idle() && finished == LocalQueue::capacity &&
              (!submit_children ||
               (started == finished - 1 && children == started)) &&
              loop.empty(),
          "retry lost overflow or newly submitted tasks");
}

async::Task<> hold(std::shared_ptr<int> value) {
    ++*value;
    co_return;
}

void test_cancel_queued(Loop &loop) {
    std::stop_source source;
    auto value = std::make_shared<int>(0);
    for (int i = 0; i < 1024; ++i) {
        check(async::spawn(hold(value), source.get_token()).has_value(),
              "submit held task");
    }
    source.request_stop();
    check(loop.run_until_idle() && loop.empty() && value.use_count() == 1 &&
              *value == 0,
          "cancelled frames retained or executed");
    check(async::spawn(hold(value)) && loop.run_until_idle() && *value == 1,
          "stale tasks after cancellation");
}

struct StealBatch {
    std::latch ready{1};
    std::latch stolen{1};
    std::latch release{1};
    std::vector<std::size_t> order;
    std::size_t global_count{};

    async::Task<> visit(std::size_t id) {
        if (id == 0 && global_count) {
            check(Coordinator::shared().global().size() == global_count / 2,
                  "empty worker did not refill from global first");
        }
        if (id == global_count) {
            check(order.size() == global_count, "stole before global drain");
            // Freeze the first stolen batch until the source unregisters.
            stolen.count_down();
            release.wait();
        }
        order.push_back(id);
        co_return;
    }

    async::Task<> publish(std::size_t count) {
        for (std::size_t i = 0; i < count; ++i) {
            check(async::spawn(visit(i)).has_value(), "submit local batch");
        }
        ready.count_down();
        stolen.wait();
        co_return;
    }
};

void test_steal_order(Loop &loop, std::size_t count) {
    StealBatch batch;
    batch.global_count =
        count > LocalQueue::capacity ? LocalQueue::capacity / 2 : 0;
    std::jthread thief([&] {
        batch.ready.wait();
        check(Loop::current().run_until_idle().has_value(),
              "idle steal failed");
    });
    // Publish on the last dispatch so the owner keeps its half until retry.
    std::size_t done = 0;
    for (std::size_t i = 1; i < Scheduler::budget; ++i) {
        check(async::spawn(increment(done)).has_value(), "fill budget");
    }
    check(async::spawn(batch.publish(count)) && loop.run_once() &&
              done == Scheduler::budget - 1,
          "publish at budget boundary");
    batch.release.count_down();
    thief.join();
    const auto local_count = count - batch.global_count;
    check(batch.order.size() == count - local_count / 2,
          "wrong number of stolen tasks");
    check(loop.run_until_idle() && batch.order.size() == count,
          "lost local tasks");
    // Periodic global dispatches can interleave with a previous refill.
    std::sort(batch.order.begin(), batch.order.begin() + batch.global_count);
    for (std::size_t i = 0; i < count; ++i) {
        check(batch.order[i] == i, "wrong global or local steal order");
    }
}

async::Task<int> child_value() {
    co_return 42;
}

async::Task<> mark_once(std::atomic<unsigned> &seen) {
    const auto value = co_await child_value();
    check(value == 42, "lost child result across loops");
    check(seen.fetch_add(1, std::memory_order_relaxed) == 0,
          "duplicate execution across loops");
    co_return;
}

void test_concurrent_loops() {
    constexpr auto workers = 4u;
    constexpr auto count = 2048u;
    std::vector<std::atomic<unsigned>> seen(workers * count);
    std::barrier start{workers};
    std::array<std::jthread, workers> threads;
    for (std::size_t i = 0; i < workers; ++i) {
        threads[i] = std::jthread([&, i] {
            auto &loop = Loop::current();
            start.arrive_and_wait();
            for (std::size_t n = 0; n < count; ++n) {
                check(async::spawn(mark_once(seen[i * count + n])).has_value(),
                      "concurrent submission failed");
            }
            check(loop.run_until_idle() && loop.empty(),
                  "concurrent loop failed");
        });
    }
    for (auto &thread : threads) {
        thread.join();
    }
    for (auto &item : seen) {
        check(item.load() == 1, "task lost across loops");
    }
}

void test_shared_work(Loop &loop) {
    std::size_t executed = 0;
    for (std::size_t i = 0; i <= LocalQueue::capacity; ++i) {
        check(async::spawn(increment(executed)).has_value(), "submit");
    }
    std::jthread worker([] {
        auto &other = Loop::current();
        check(other.empty(), "unrelated tasks made worker appear busy");
        check(other.run_until_idle() && other.empty(),
              "idle worker failed to take work");
    });
    worker.join();
    check(executed == LocalQueue::capacity / 2, "idle loop missed shared work");
    check(loop.run_until_idle() && executed == LocalQueue::capacity + 1,
          "wrong number of tasks after remote drain");
}

void test_cancel_spilled(Loop &loop) {
    std::stop_source source;
    std::size_t cancelled = 0, live = 0;
    constexpr auto half = LocalQueue::capacity / 2;
    for (std::size_t i = 0; i <= LocalQueue::capacity; ++i) {
        const bool spilled = i < half;
        auto token = spilled ? source.get_token() : std::stop_token{};
        check(async::spawn(increment(spilled ? cancelled : live), token)
                  .has_value(),
              "submit cancellable task");
    }
    source.request_stop();
    check(loop.run_until_idle() && loop.empty() && cancelled == 0 &&
              live == half + 1,
          "cancellation of spilled tasks affected the wrong frames");
}

void run_scheduler_tests() {
    auto &loop = Loop::current();
    test_global_interval(loop);
    test_same_round(loop);
    test_deferred_wait(loop);
    test_run_next(loop);
    test_budget(loop);
    std::jthread(test_retry, false).join();
    std::jthread(test_retry, true).join();
    test_cancel_queued(loop);
    test_cancel_spilled(loop);
    test_steal_order(loop, 1);
    test_steal_order(loop, 9);
    test_steal_order(loop, LocalQueue::capacity + 1);
    test_shared_work(loop);
    test_concurrent_loops();
}
} // namespace queue_test
