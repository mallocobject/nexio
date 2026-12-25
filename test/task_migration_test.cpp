#include "nexio/async/io.hpp"
#include "nexio/async/sleep.hpp"
#include "nexio/async/when_any.hpp"
#include "nexio/util/unique_fd.hpp"
#include <array>
#include <chrono>
#include <coroutine>
#include <cstddef>
#include <latch>
#include <memory>
#include <stdexcept>
#include <stop_token>
#include <sys/eventfd.h>
#include <thread>
#include <unistd.h>
#include <variant>

namespace {
namespace async = nexio::async;
using async::Loop;
using async::Task;
using namespace std::chrono_literals;
constexpr auto capacity = async::detail::LocalQueue::capacity;
static_assert(capacity == async::detail::Scheduler::budget);

void check(bool condition, const char *message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

Task<> noop() {
    co_return;
}

void fill(std::size_t count) {
    while (count--) {
        check(async::spawn(noop()).has_value(), "fill queue");
    }
}

void run_remote() {
    check(Loop::current().run_until_idle().has_value(), "remote run failed");
}

// Publishing the child during await_suspend would force a spill.
struct Probe {
    decltype(noop().operator co_await()) child{noop().operator co_await()};

    bool await_ready() const noexcept {
        return false;
    }

    bool await_suspend(std::coroutine_handle<Task<>::promise_type> caller) {
        check(child.await_suspend(caller), "child did not suspend");
        fill(capacity);
        check(async::detail::Coordinator::shared().global().empty(),
              "child published before parent suspension");
        return true;
    }

    auto await_resume() {
        return child.await_resume();
    }
};

Task<> check_publication(bool &finished) {
    auto empty = co_await Task<>{};
    check(!empty && empty.error() == nexio::util::make_error_code(
                                         nexio::util::Error::EmptyTask),
          "empty child deferred");
    Probe probe;
    co_awaits probe;
    finished = true;
}

// Drive a batch through the scheduler directly, with one wake for all children.
struct TestFrame {
    struct promise_type : async::detail::TaskPromiseBase {
        TestFrame get_return_object() noexcept {
            handle = std::coroutine_handle<promise_type>::from_promise(*this);
            return {async::detail::CoroutineFrame{this}};
        }
        void return_void() noexcept {
        }
    };
    async::detail::CoroutineFrame frame;
};

TestFrame append_digit(unsigned &order, unsigned digit) {
    order = order * 10 + digit;
    co_return;
}

struct Batch {
    async::detail::Scheduler &scheduler;
    unsigned &order;
    async::detail::TaskPromiseBase *parent{};
    unsigned remaining{};

    bool await_ready() const noexcept {
        return false;
    }

    static nexio::util::Expected<>
    complete(async::detail::TaskPromiseBase &task, void *context) noexcept {
        check(!task.exception, "test coroutine failed");
        task.handle.destroy();
        if (context) {
            auto &batch = *static_cast<Batch *>(context);
            check(batch.parent->state == async::detail::TaskState::Waiting,
                  "child ran before parent suspended");
            if (--batch.remaining == 0) {
                batch.scheduler.wake(*batch.parent);
            }
        }
        return {};
    }

    void await_suspend(std::coroutine_handle<TestFrame::promise_type> caller) {
        parent = &caller.promise();
        for (unsigned i : {2u, 3u, 4u}) {
            auto result = scheduler.defer_child(
                append_digit(order, i).frame, {}, {complete, this});
            check(result.has_value(), "defer batch");
            ++remaining;
        }
        check(!scheduler.has_ready(), "deferred batch visible too early");
        scheduler.submit(append_digit(order, 1).frame, {}, {complete, nullptr});
        check(scheduler.has_ready(), "independent task was deferred");
    }

    void await_resume() const noexcept {
    }
};

TestFrame batch_parent(async::detail::Scheduler &scheduler, unsigned &order) {
    co_await Batch{scheduler, order};
    co_await Batch{scheduler, order};
}

void test_batch() {
    async::detail::Scheduler scheduler;
    unsigned order = 0;
    scheduler.submit(
        batch_parent(scheduler, order).frame, {}, {Batch::complete, nullptr});
    auto context = scheduler.register_worker();
    check(scheduler.run_ready(context) && !scheduler.has_ready() &&
              order == 12341234,
          "batch lost, reordered or carried across suspensions");
}

void test_initial_task() {
    using async::detail::Scheduler;
    Scheduler scheduler;
    unsigned order = 0;
    constexpr async::detail::TaskCompletion complete{Batch::complete, nullptr};

    // End the previous drive just before the periodic global dispatch.
    {
        auto context = scheduler.register_worker();
        for (std::size_t i = 1; i < Scheduler::global_queue_interval; ++i) {
            scheduler.submit(append_digit(order, 0).frame, {}, complete);
        }
        check(scheduler.run_ready(context) && !scheduler.has_ready(),
              "failed to prime scheduler");
    }

    scheduler.submit_initial(append_digit(order, 2).frame, {}, complete);
    scheduler.submit(append_digit(order, 1).frame, {}, complete);
    auto owner = scheduler.register_worker();
    // Before the owner polls, a peer can steal only the ordinary task.
    std::jthread{run_remote}.join();
    check(order == 1 && scheduler.has_local_ready() &&
              !scheduler.has_shared_work(),
          "entry was exposed or ordinary work was hidden");

    auto global = append_digit(order, 3).frame;
    global->completion = complete;
    async::detail::Coordinator::shared().global().push_back(*global.release());
    check(scheduler.run_ready(owner) && order == 123 && !scheduler.has_ready(),
          "previous drive's tick displaced the entry");
}

struct Trace {
    std::thread::id child;
    std::thread::id parent;
};

Task<int> child(Trace &trace, std::stop_token token) {
    trace.child = std::this_thread::get_id();
    check((co_await async::detail::CurrentStopToken{}) == token,
          "lost inherited token");
    co_return 42;
}

Task<> parent(Trace &trace, std::stop_token token) {
    const auto result = co_await child(trace, token);
    check(result && *result == 42, "lost child result");
    trace.parent = std::this_thread::get_id();
}

void test_handoff(Loop &loop, bool resume_parent) {
    Trace trace{};
    std::stop_source stop;
    // End the budget immediately before the child or its parent resumes.
    fill(capacity - (resume_parent ? 2 : 1));
    check(async::spawn(parent(trace, stop.get_token()), stop.get_token()) &&
              loop.run_once() && !loop.empty(),
          "lost continuation at dispatch boundary");
    const auto origin = std::this_thread::get_id();
    check(trace.parent == std::thread::id{} &&
              (resume_parent ? trace.child == origin
                             : trace.child == std::thread::id{}),
          "unexpected continuation before handoff");
    fill(capacity);
    std::jthread(run_remote).join();
    check(loop.run_until_idle() && loop.empty(), "drain origin");
    check(trace.child != std::thread::id{} &&
              trace.parent != std::thread::id{} && trace.parent != origin &&
              (trace.child == origin) == resume_parent,
          "wrong thread after continuation handoff");
}

enum class RaceMode { DuringDestroy, Simultaneous, Cancel };

struct Race {
    RaceMode mode;
    std::stop_source stop;
    std::latch remote{1};
    std::latch both{2};
    std::array<bool, 2> destroyed{};
    bool resumed{};

    void rendezvous(unsigned index) {
        if (index == 0) {
            remote.count_down();
        } else if (mode == RaceMode::Cancel) {
            stop.request_stop();
        }
        both.arrive_and_wait();
    }
};

struct BranchGuard {
    Race &race;
    unsigned index;

    ~BranchGuard() {
        // Hold the winner between saving its result and requesting stop.
        if (race.mode == RaceMode::DuringDestroy) {
            race.rendezvous(index);
        }
        race.destroyed[index] = true;
    }
};

Task<int> contender(std::unique_ptr<BranchGuard> guard) {
    if (guard->race.mode != RaceMode::DuringDestroy) {
        guard->race.rendezvous(guard->index);
    }
    co_return int(guard->index);
}

Task<> race_parent(Race &race) {
    // Place the two branches on opposite sides of the next spill boundary.
    fill(capacity / 2 - 1);
    auto result = co_await async::when_any(
        contender(std::make_unique<BranchGuard>(race, 0u)),
        contender(std::make_unique<BranchGuard>(race, 1u)));
    check(race.destroyed[0] && race.destroyed[1] && !race.resumed,
          "parent resumed early or twice");
    if (race.mode == RaceMode::Cancel) {
        check(!result && result.error() == nexio::util::make_error_code(
                                               nexio::util::Error::Cancelled),
              "completion overwrote upstream cancellation");
    } else {
        check(result && ((result->index() == 0 && std::get<0>(*result) == 0) ||
                         (result->index() == 1 && std::get<1>(*result) == 1)),
              "wrong concurrent winner");
        check(race.mode != RaceMode::DuringDestroy || result->index() == 0,
              "second branch overwrote winner during frame destruction");
    }
    race.resumed = true;
}

void test_when_any(Loop &loop, RaceMode mode) {
    Race race{mode};
    fill(capacity - 1);
    check(async::spawn(race_parent(race), race.stop.get_token()) &&
              loop.run_once(),
          "start race");
    fill(capacity / 2);
    std::jthread worker(run_remote);
    race.remote.wait();
    check(loop.run_until_idle() && loop.empty(), "drain local branch");
    worker.join();
    check(race.resumed, "lost parent after concurrent completion");
}

Task<> wait_fd(int fd, std::thread::id &resumed) {
    co_awaits async::FdAwaiter<async::FdRegistration::ReadEvent>{fd};
    resumed = std::this_thread::get_id();
}

Task<> wait_timer(bool cancel, std::thread::id &resumed) {
    const auto result = co_await async::sleep_for(cancel ? 1h : 0ms);
    check(cancel ? (!result &&
                    result.error() == nexio::util::make_error_code(
                                          nexio::util::Error::Cancelled))
                 : result.has_value(),
          "wrong wait result");
    resumed = std::this_thread::get_id();
}

Task<> spill_waiters() {
    // The polling round appended three ready tasks behind this one.
    fill(capacity - 2);
    std::jthread(run_remote).join();
    co_return;
}

void test_waiters(Loop &loop) {
    nexio::util::UniqueFd fd{::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC)};
    std::array<std::thread::id, 3> resumed{};
    std::stop_source stop;
    check(fd >= 0 && async::spawn(wait_fd(fd, resumed[0])) &&
              async::spawn(wait_timer(false, resumed[1])) &&
              async::spawn(wait_timer(true, resumed[2]), stop.get_token()) &&
              loop.run_once() && !loop.empty(),
          "register waits");
    stop.request_stop();
    check(::eventfd_write(fd, 1) == 0 && async::spawn(spill_waiters()) &&
              loop.run_until_idle() && loop.empty(),
          "drain waits");
    for (auto id : resumed) {
        check(id != std::thread::id{} && id != std::this_thread::get_id(),
              "waiter did not migrate");
    }
}
} // namespace

int main() {
    ::alarm(10);
    test_initial_task();
    test_batch();
    auto &loop = Loop::current();
    const auto empty = async::spawn(Task<>{});
    check(!empty &&
              empty.error() ==
                  nexio::util::make_error_code(nexio::util::Error::EmptyTask) &&
              loop.empty(),
          "empty spawn entered the queue");
    bool finished = false;
    check(async::spawn(check_publication(finished)) && loop.run_until_idle() &&
              finished && loop.empty(),
          "deferred child lost");
    test_handoff(loop, false);
    test_handoff(loop, true);
    test_when_any(loop, RaceMode::DuringDestroy);
    test_when_any(loop, RaceMode::Simultaneous);
    test_when_any(loop, RaceMode::Cancel);
    test_waiters(loop);
}
