#include "nexio/async/idle.hpp"
#include "nexio/async/scheduler.hpp"
#include "nexio/async/sleep.hpp"
#include "nexio/util/unique_fd.hpp"
#include "ready_queue_test.hpp"
#include <array>
#include <barrier>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <latch>
#include <stop_token>
#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <thread>
#include <utility>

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
void test_idle_after_miss() {
    Scheduler scheduler;
    auto context = scheduler.register_worker();
    LocalQueue other;
    WorkerRegistry::Registration peer{WorkerRegistry::shared(), other};
    check(scheduler.run_ready(context) && !scheduler.has_shared_work(),
          "unexpected work after an empty steal");
    TaskPromiseBase task;
    other.push(task, GlobalQueue::shared());
    Idle::shared().notify_one();
    nexio::util::UniqueFd fd{::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC)};
    check(fd >= 0 && context.idle.park(fd) && scheduler.has_shared_work(),
          "missed publication between a failed steal and park");
    context.idle.unpark();
    check(other.pop(GlobalQueue::shared()) == &task, "lost published task");
}

void test_idle_handoff() {
    Idle idle;
    Idle::WorkerState first{idle}, second{idle}, searcher{idle};
    nexio::util::UniqueFd a{::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC)};
    nexio::util::UniqueFd b{::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC)};
    check(a >= 0 && b >= 0 && first.park(a) && second.park(b),
          "failed to register sleepers");
    check(searcher.try_search(3), "initial search denied");
    idle.notify_one();
    eventfd_t value;
    check(::eventfd_read(a, &value) < 0 && ::eventfd_read(b, &value) < 0,
          "woke another worker during a search");
    searcher.finish_search();
    idle.notify_one();
    check(::eventfd_read(b, &value) == 0 && value == 1 &&
              ::eventfd_read(a, &value) < 0,
          "search reservation failed to suppress duplicate wakeups");
    second.unpark();
    check(!searcher.try_search(2), "too many simultaneous searchers");
    second.finish_search();
    check(::eventfd_read(a, &value) == 0 && value == 1,
          "last searcher did not hand off work");
    first.unpark();
}

void test_park_publication_race() {
    constexpr int rounds = 4096;
    Idle idle;
    Idle::WorkerState sleeper{idle};
    LocalQueue local;
    GlobalQueue global;
    TaskPromiseBase task;
    nexio::util::UniqueFd fd{::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC)};
    check(fd >= 0, "eventfd failed");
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
        const bool visible = sleeper.park(fd) && !local.empty();
        sync.arrive_and_wait();
        eventfd_t count{};
        const bool signalled = ::eventfd_read(fd, &count) == 0 && count == 1;
        check(visible || signalled,
              "publication missed both recheck and wakeup");
        sleeper.unpark();
        sleeper.finish_search();
    }
}

void test_io_batch_notification() {
    Scheduler scheduler;
    auto context = scheduler.register_worker();
    LocalQueue other;
    WorkerRegistry::Registration peer{WorkerRegistry::shared(), other};
    Idle::WorkerState sleeper;
    nexio::util::UniqueFd fd{::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC)};
    check(fd >= 0 && sleeper.park(fd), "failed to park batch receiver");
    std::array<TaskPromiseBase, 3> tasks;
    for (auto &task : tasks) {
        task.state = async::detail::TaskState::Waiting;
    }
    TaskList batch;
    batch.push_back(tasks[0]);
    scheduler.wake_batch(batch);
    eventfd_t count;
    check(batch.empty() && ::eventfd_read(fd, &count) < 0 && errno == EAGAIN,
          "a single I/O completion woke a thief");
    batch.push_back(tasks[1]);
    batch.push_back(tasks[2]);
    scheduler.wake_batch(batch);
    check(batch.empty() && ::eventfd_read(fd, &count) == 0 && count == 1,
          "batch did not signal exactly one worker");
    sleeper.unpark();
    for (auto &task : tasks) {
        check(task.state == async::detail::TaskState::Ready,
              "I/O task not ready");
    }
    check(WorkerRegistry::shared().steal(other) == &tasks[0] &&
              other.pop(GlobalQueue::shared()) == &tasks[1] &&
              WorkerRegistry::shared().steal(other) == &tasks[2] &&
              !scheduler.has_ready(),
          "batch lost FIFO order");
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
    auto &loop = async::Loop::current();
    test_wake_thief(loop);
    test_stop_idle_worker();
    test_wake_worker(loop);
}
} // namespace queue_test
