#include "vexio/async/ready_queue.hpp"
#include "vexio/async/scheduler.hpp"
#include "vexio/async/task.hpp"
#include <algorithm>
#include <array>
#include <cstddef>
#include <memory>
#include <stdexcept>
#include <stop_token>
#include <system_error>
#include <unistd.h>
#include <utility>
#include <vector>

namespace {
namespace async = vexio::async;
using async::detail::GlobalQueue;
using async::detail::LocalQueue;
using async::detail::Scheduler;
using async::detail::TaskPromiseBase;

void check(bool condition, const char *message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

void test_overflow_and_refill() {
    static_assert(LocalQueue::capacity == 256);
    std::array<TaskPromiseBase, 513> tasks;
    LocalQueue local;
    GlobalQueue global;
    for (std::size_t i = 0; i < 256; ++i) {
        local.push(tasks[i], global);
    }
    check(local.size() == 256 && global.size() == 0, "premature overflow");
    local.push(tasks[256], global);
    check(local.size() == 129 && global.size() == 128, "wrong spill size");

    // Spill twice more before draining either queue.
    for (std::size_t i = 257; i < tasks.size(); ++i) {
        local.push(tasks[i], global);
    }
    check(local.size() == 129 && global.size() == 384,
          "repeated spills lost tasks");
    auto expect_range = [&](std::size_t begin, std::size_t end) {
        for (auto i = begin; i < end; ++i) {
            check(local.pop(global) == &tasks[i], "wrong queue order");
        }
    };
    expect_range(384, 513);
    expect_range(0, 1);
    check(local.size() == 127 && global.size() == 256, "refill exceeded cap");
    expect_range(1, 257);
    check(local.size() == 63 && global.size() == 64, "wrong even refill");
    expect_range(257, 384);
    check(!local.pop(global) && local.empty() && global.empty(),
          "queues did not drain");

    for (std::size_t i = 0; i < 3; ++i) {
        global.push_back(tasks[i]);
    }
    expect_range(0, 1);
    check(local.size() == 1 && global.size() == 1, "wrong odd refill");
    expect_range(1, 3);

    global.push_back(tasks[0]);
    global.push_back(tasks[1]);
    global.clear();
    global.push_back(tasks[0]);
    check(local.pop(global) == &tasks[0] && !local.pop(global),
          "reused task retained a stale link");
    global.push_back(tasks[2]);
    check(local.pop(global) == &tasks[2], "global tail did not reset");
}

async::Task<> increment(std::size_t &count) {
    ++count;
    co_return;
}

async::Task<> record(std::size_t id, std::vector<std::size_t> &order) {
    order.push_back(id);
    co_return;
}

void test_global_interval(async::Loop &loop) {
    // Leave the counter one dispatch into its interval across run_once().
    std::size_t dispatches = 0;
    check(async::spawn(loop, increment(dispatches)) && loop.run_once() &&
              dispatches == 1,
          "initial dispatch failed");
    constexpr auto count = 2 * LocalQueue::capacity;
    std::vector<std::size_t> order;
    order.reserve(count);
    for (std::size_t i = 0; i < count; ++i) {
        check(async::spawn(loop, record(i, order)).has_value(),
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
    check(loop.run() && order.size() == count && loop.empty(),
          "lost tasks after periodic global dispatch");
    std::ranges::sort(order);
    for (std::size_t i = 0; i < order.size(); ++i) {
        check(order[i] == i, "missing or duplicate dispatch");
    }
}

async::Task<>
parent(std::size_t &started, std::size_t &children, std::size_t &finished) {
    ++started;
    co_awaits increment(children);
    ++finished;
}

void test_same_round(async::Loop &loop) {
    std::size_t started = 0, children = 0, finished = 0;
    check(async::spawn(loop, parent(started, children, finished)) &&
              loop.run_once() && loop.empty() && started == 1 &&
              children == 1 && finished == 1,
          "newly submitted child or woken parent missed the round");
}

void test_budget(async::Loop &loop) {
    constexpr auto budget = Scheduler::budget;
    static_assert(budget == 256);
    constexpr auto count = 4 * budget + 1;
    std::size_t started = 0, children = 0, finished = 0;
    for (std::size_t i = 0; i < count; ++i) {
        check(
            async::spawn(loop, parent(started, children, finished)).has_value(),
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

async::Task<int> fail() {
    co_return vexio::util::Unexpected{
        std::make_error_code(std::errc::permission_denied)};
}

void test_retry(async::Loop &loop, bool submit_children) {
    loop.discard_pending();
    std::size_t started = 0, children = 0, finished = 0;
    // Overflow puts the failing task at the global head.
    check(async::spawn(loop, fail()).has_value(), "submit failure");
    for (std::size_t i = 0; i < LocalQueue::capacity; ++i) {
        auto task = submit_children ? parent(started, children, finished)
                                    : increment(finished);
        check(async::spawn(loop, std::move(task)).has_value(), "submit task");
    }
    const auto result = loop.run_once();
    check(!result && result.error() == std::errc::permission_denied &&
              started + finished == Scheduler::global_queue_interval - 1 &&
              children == 0,
          "unexpected state after error");
    check(loop.run() && finished == LocalQueue::capacity && loop.empty(),
          "retry lost overflow or newly submitted tasks");
}

async::Task<> hold(std::shared_ptr<int> value) {
    ++*value;
    co_return;
}

void test_discard(async::Loop &loop) {
    auto value = std::make_shared<int>(0);
    for (int i = 0; i < 1024; ++i) {
        check(async::spawn(loop, hold(value)).has_value(), "submit held task");
    }
    loop.discard_pending();
    check(loop.empty() && value.use_count() == 1 && *value == 0,
          "discard retained frames or ran tasks");
    check(async::spawn(loop, hold(value)) && loop.run() && *value == 1,
          "stale tasks after discard");
}

void test_cancel_spilled(async::Loop &loop) {
    std::stop_source source;
    std::size_t cancelled = 0, live = 0;
    constexpr auto half = LocalQueue::capacity / 2;
    for (std::size_t i = 0; i <= LocalQueue::capacity; ++i) {
        const bool spilled = i < half;
        auto token = spilled ? source.get_token() : std::stop_token{};
        check(async::spawn(loop, increment(spilled ? cancelled : live), token)
                  .has_value(),
              "submit cancellable task");
    }
    source.request_stop();
    check(loop.run() && loop.empty() && cancelled == 0 && live == half + 1,
          "cancellation of spilled tasks affected the wrong frames");
}
} // namespace

int main() {
    ::alarm(10);
    test_overflow_and_refill();
    auto &loop = async::Loop::current();
    test_global_interval(loop);
    test_same_round(loop);
    test_budget(loop);
    test_retry(loop, false);
    test_retry(loop, true);
    test_discard(loop);
    test_cancel_spilled(loop);
}
