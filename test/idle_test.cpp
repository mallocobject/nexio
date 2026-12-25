#include "nexio/async/idle.hpp"
#include "nexio/async/reactor.hpp"
#include "nexio/async/scheduler.hpp"
#include "nexio/async/sleep.hpp"
#include "nexio/async/waker.hpp"
#include "ready_queue_test.hpp"
#include <array>
#include <atomic>
#include <barrier>
#include <chrono>
#include <cstddef>
#include <latch>
#include <stop_token>
#include <sys/epoll.h>
#include <thread>
#include <type_traits>
#include <utility>

static_assert(!std::is_default_constructible_v<nexio::async::detail::LoopKey>);

// Signal after the worker registers for wakeups.
static thread_local std::latch *entering_epoll = nullptr;
extern "C" int __real_epoll_wait(int, epoll_event *, int, int);
extern "C" int
__wrap_epoll_wait(int fd, epoll_event *events, int max_events, int timeout) {
    if (timeout != 0 && entering_epoll) {
        std::exchange(entering_epoll, nullptr)->count_down();
    }
    return __real_epoll_wait(fd, events, max_events, timeout);
}

namespace queue_test {
struct SignalCounter {
    std::atomic<std::size_t> wakes{0};

    static void notify(void *context) noexcept {
        static_cast<SignalCounter *>(context)->wakes.fetch_add(
            1, std::memory_order_release);
    }

    async::detail::Waker waker() noexcept {
        return {&SignalCounter::notify, this};
    }

    bool consume_one() noexcept {
        return wakes.exchange(0, std::memory_order_acquire) == 1;
    }

    bool empty() const noexcept {
        return wakes.load(std::memory_order_acquire) == 0;
    }
};

void test_idle_after_miss() {
    Coordinator coordinator;
    Scheduler scheduler{coordinator};
    auto context = scheduler.register_worker();
    LocalQueue other;
    WorkerRegistry::Registration peer{coordinator.workers(), other};
    check(scheduler.run_ready(context) && !scheduler.has_shared_work(),
          "unexpected work after an empty steal");
    TaskPromiseBase task;
    other.push(task, coordinator.global());
    coordinator.notify_one();
    SignalCounter signal;
    {
        auto guard = scheduler.park(context, signal.waker());
        check(!guard.can_block() && scheduler.has_shared_work(),
              "missed publication between a failed steal and park");
    }
    check(other.pop(coordinator.global()) == &task, "lost published task");
}

void test_idle_handoff() {
    Idle idle;
    Idle::WorkerState first{idle}, second{idle}, searcher{idle};
    SignalCounter a, b;
    check(first.park(a.waker()) && second.park(b.waker()),
          "failed to register sleepers");
    check(searcher.try_search(3), "initial search denied");
    idle.notify_one();
    check(a.empty() && b.empty(), "woke another worker during a search");
    searcher.finish_search();
    idle.notify_one();
    check(b.consume_one() && a.empty(),
          "search reservation failed to suppress duplicate wakeups");
    second.unpark();
    check(!searcher.try_search(2), "too many simultaneous searchers");
    second.finish_search();
    check(a.consume_one(), "last searcher did not hand off work");
    first.unpark();
}

void test_park_publication_race() {
    constexpr int rounds = 4096;
    Idle idle;
    Idle::WorkerState sleeper{idle};
    LocalQueue local;
    GlobalQueue global;
    TaskPromiseBase task;
    SignalCounter signal;
    std::barrier sync{2};
    std::jthread publisher([&] {
        for (int i = 0; i < rounds; ++i) {
            sync.arrive_and_wait();
            local.push(task, global);
            idle.notify_one();
            sync.arrive_and_wait();
            check(local.pop(global) == &task, "publication lost");
        }
    });
    for (int i = 0; i < rounds; ++i) {
        check(sleeper.try_search(2), "search reservation leaked");
        sync.arrive_and_wait();
        const bool visible = sleeper.park(signal.waker()) && !local.empty();
        sync.arrive_and_wait();
        const bool signalled = signal.consume_one();
        check(visible || signalled,
              "publication missed both recheck and wakeup");
        sleeper.unpark();
        sleeper.finish_search();
    }
}

void test_io_batch_notification() {
    Coordinator coordinator;
    Scheduler scheduler{coordinator};
    auto context = scheduler.register_worker();
    LocalQueue other;
    WorkerRegistry::Registration peer{coordinator.workers(), other};
    Idle::WorkerState sleeper{coordinator.idle()};
    SignalCounter signal;
    check(sleeper.park(signal.waker()), "failed to park batch receiver");
    std::array<TaskPromiseBase, 3> tasks;
    for (auto &task : tasks) {
        task.state = async::detail::TaskState::Waiting;
    }
    TaskList batch;
    batch.push_back(tasks[0]);
    scheduler.wake_batch(batch);
    check(batch.empty() && signal.empty(),
          "a single I/O completion woke a thief");
    batch.push_back(tasks[1]);
    batch.push_back(tasks[2]);
    scheduler.wake_batch(batch);
    check(batch.empty() && signal.consume_one(),
          "batch did not signal exactly one worker");
    sleeper.unpark();
    for (auto &task : tasks) {
        check(task.state == async::detail::TaskState::Ready,
              "I/O task not ready");
    }
    check(coordinator.workers().steal(other) == &tasks[0] &&
              other.pop(coordinator.global()) == &tasks[1] &&
              coordinator.workers().steal(other) == &tasks[2] &&
              !scheduler.has_ready(),
          "batch lost FIFO order");
}

void test_isolated_coordinators() {
    Coordinator first_coord, second_coord;
    Scheduler first_sched{first_coord}, second_sched{second_coord};
    auto first_ctx = first_sched.register_worker();
    auto second_ctx = second_sched.register_worker();

    SignalCounter second_signal;
    {
        auto guard = second_sched.park(second_ctx, second_signal.waker());
        check(guard.can_block(), "isolated empty coordinator refused to block");

        std::array<TaskPromiseBase, 3> tasks;
        for (auto &task : tasks) {
            task.state = async::detail::TaskState::Waiting;
        }
        TaskList batch;
        for (auto &task : tasks) {
            batch.push_back(task);
        }
        first_sched.wake_batch(batch);
        check(second_signal.empty() && !second_sched.has_shared_work() &&
                  !second_sched.has_ready(),
              "work leaked across isolated coordinators");
    }
    check(second_sched.run_ready(second_ctx) && first_sched.has_local_ready(),
          "isolated scheduler stole across coordinators");
}

void test_standalone_reactor() {
    async::detail::Reactor reactor;
    check(reactor.prepare().has_value() && !reactor.has_pending() &&
              reactor.next_timeout_ms() == -1,
          "standalone reactor prepare failed");

    std::stop_source stop;
    TaskPromiseBase timer_task, cancelled_task;
    timer_task.state = async::detail::TaskState::Waiting;
    cancelled_task.state = async::detail::TaskState::Waiting;
    cancelled_task.token = stop.get_token();

    nexio::util::Expected<> timer_res, cancel_res;
    check(reactor.wait(timer_task, std::chrono::nanoseconds{0}, timer_res) &&
              reactor.wait(cancelled_task, std::chrono::hours{1}, cancel_res) &&
              reactor.has_pending(),
          "standalone reactor wait registration failed");

    stop.request_stop();
    TaskList ready;
    // Direct poll with long timeout must not block when local cancellation is
    // pending.
    check(reactor.poll(5000, ready).has_value() && !reactor.has_pending(),
          "standalone reactor poll failed");
    check(ready.pop_front() == &cancelled_task &&
              ready.pop_front() == &timer_task && ready.empty(),
          "standalone reactor ready order mismatch");
    check(!cancel_res &&
              cancel_res.error() ==
                  nexio::util::make_error_code(nexio::util::Error::Cancelled) &&
              timer_res.has_value(),
          "standalone reactor wait outcomes mismatch");
}

async::Task<> wait_for_work() {
    (void)co_await async::sleep_for(std::chrono::hours(1));
}

async::Task<> finish_steal(std::latch &done, std::stop_source &stop) {
    stop.request_stop();
    done.count_down();
    co_return;
}

async::Task<> publish_one(std::stop_source &stop) {
    std::latch done{1};
    check(async::spawn(finish_steal(done, stop)).has_value(),
          "submit single local task");
    done.wait();
    co_return;
}

void test_wake_thief(async::Loop &loop) {
    std::latch parked{1};
    std::stop_source stop;
    std::jthread thief([&] {
        auto &other = async::Loop::current();
        entering_epoll = &parked;
        check(other.run(stop.get_token()) && other.empty(),
              "sleeping thief did not finish");
    });
    parked.wait();
    check(async::spawn(publish_one(stop)) && loop.run_until_idle() &&
              stop.stop_requested(),
          "local work did not wake a sleeping thief");
}

void test_stop_idle_worker() {
    std::latch parked{1};
    std::stop_source stop;
    std::jthread worker([&] {
        auto &loop = async::Loop::current();
        std::size_t completed = 0;
        check(async::spawn(increment(completed)).has_value(),
              "failed to submit initial work");
        entering_epoll = &parked;
        check(loop.run(stop.get_token()) && completed == 1 &&
                  stop.stop_requested() && !loop.is_running() && loop.empty(),
              "idle worker returned before stop or failed to drain");
    });
    parked.wait();
    stop.request_stop();
}

async::Task<> run_remote(std::size_t &completed, std::stop_source &stop) {
    auto *owner = &async::Loop::current();
    co_awaits increment(completed);
    check(owner == &async::Loop::current(), "resumed parent on another loop");
    if (completed == LocalQueue::capacity / 2) {
        stop.request_stop();
    }
}

void test_wake_worker(async::Loop &loop) {
    std::latch parked{1};
    std::stop_source stop;
    std::size_t remote = 0, local = 0;
    std::jthread worker([&] {
        auto &other = async::Loop::current();
        entering_epoll = &parked;
        check(async::spawn(wait_for_work(), stop.get_token()) &&
                  other.run_until_idle() && other.empty(),
              "worker failed to drain shared tasks");
    });
    parked.wait();
    for (std::size_t i = 0; i <= LocalQueue::capacity; ++i) {
        auto task = i < LocalQueue::capacity / 2 ? run_remote(remote, stop)
                                                 : increment(local);
        check(async::spawn(std::move(task)).has_value(), "submit spill");
    }
    worker.join();
    check(remote == LocalQueue::capacity / 2 && !local,
          "parked worker did not take the entire spill");
    check(loop.run_until_idle() && loop.empty() &&
              local == LocalQueue::capacity / 2 + 1,
          "origin lost local tasks after remote drain");
}

void run_idle_tests() {
    test_idle_after_miss();
    test_idle_handoff();
    test_park_publication_race();
    test_io_batch_notification();
    test_isolated_coordinators();
    test_standalone_reactor();
    auto &loop = async::Loop::current();
    test_wake_thief(loop);
    test_stop_idle_worker();
    test_wake_worker(loop);
}
} // namespace queue_test
