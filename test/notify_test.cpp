#include "check.hpp"
#include "nexio/async/notify.hpp"
#include "nexio/async/runtime.hpp"
#include "nexio/async/sleep.hpp"
#include "nexio/async/when_any.hpp"
#include <array>
#include <barrier>
#include <chrono>
#include <cstddef>
#include <latch>
#include <stop_token>
#include <thread>
#include <unistd.h>
#include <utility>

namespace {
using nexio::test::check;
using namespace nexio;
using namespace std::chrono_literals;
using async::Notify;
using async::Task;
using async::detail::Coordinator;
using Entry = Task<util::Expected<>>;

void run(Entry entry, std::size_t workers = 1) {
    check(async::Runtime::instance().run(std::move(entry), workers).has_value(),
          "runtime failed");
    auto &coordinator = Coordinator::shared();
    check(!coordinator.has_waits() && coordinator.global().empty(),
          "waiters or ready tasks survived runtime shutdown");
}

Entry test_permit() {
    Notify event;
    event.notify_one();
    event.notify_one();
    event.notify_all();
    co_awaits event.wait();

    event.notify_all();
    auto timeout =
        co_awaits async::when_any(event.wait(), async::sleep_for(1ms));
    check(timeout.index() == 1, "duplicate permit or stale broadcast");
    event.notify_one();
    auto ready = co_awaits async::when_any(event.wait(), async::sleep_for(1h));
    check(ready.index() == 0, "cancelled waiter stole the notification");
    co_return {};
}

enum class Result { Pending, Notified, Cancelled };

Task<> observe(Notify &event, Result &result, Notify *done = nullptr) {
    auto status = co_await event.wait();
    check(result == Result::Pending, "duplicate completion");
    if (!status) {
        check(status.error() == util::make_error_code(util::Error::Cancelled),
              "unexpected wait error");
    }
    result = status ? Result::Notified : Result::Cancelled;
    if (done) {
        done->notify_one();
    }
}

// With one worker each receiver finishes registration before the entry resumes.
Entry test_fifo() {
    Notify event, done;
    std::array<Result, 5> results{};
    std::array<std::stop_source, 5> stops;
    for (unsigned i = 0; i < 4; ++i) {
        co_await async::spawn(observe(event, results[i], &done),
                              stops[i].get_token());
    }
    co_awaits async::sleep_for(0ms);
    stops[1].request_stop();
    co_awaits done.wait();
    stops[3].request_stop();
    co_awaits done.wait();
    check(results[1] == Result::Cancelled && results[3] == Result::Cancelled,
          "cancel middle and tail");
    co_await async::spawn(observe(event, results[4], &done));
    co_awaits async::sleep_for(0ms);
    event.notify_one();
    stops[0].request_stop();
    co_awaits done.wait();
    check(results[0] == Result::Notified && results[2] == Result::Pending &&
              results[4] == Result::Pending,
          "FIFO or late cancellation failed");
    event.notify_all();
    co_awaits async::sleep_for(0ms);
    check(results[2] == Result::Notified && results[4] == Result::Notified,
          "broadcast missed registered waiters");

    Result single{};
    co_await async::spawn(observe(event, single));
    co_awaits async::sleep_for(0ms);
    event.notify_all();
    co_awaits async::sleep_for(0ms);
    check(single == Result::Notified, "broadcast missed a single waiter");
    co_return {};
}

Task<> stop_first(Notify &event, std::stop_source &stop, Notify &done) {
    stop.request_stop();
    auto result = co_await event.wait();
    check(!result &&
              result.error() == util::make_error_code(util::Error::Cancelled),
          "pre-cancelled wait consumed a permit");
    done.notify_one();
}

Entry test_pre_cancelled() {
    Notify event, done;
    std::stop_source stop;
    event.notify_one();
    co_await async::spawn(stop_first(event, stop, done), stop.get_token());
    co_awaits done.wait();
    co_awaits event.wait();
    co_return {};
}

Task<> count_one(Notify &event, Notify &ready, std::size_t &count) {
    ready.notify_one();
    check((co_await event.wait()).has_value(), "broadcast cancelled");
    ++count;
}

Entry test_overflow(Notify &event, std::size_t &count, std::size_t total) {
    Notify ready;
    for (std::size_t i = 0; i < total; ++i) {
        co_await async::spawn(count_one(event, ready, count));
        co_awaits ready.wait();
    }
    event.notify_all();
    check(async::detail::current_scheduler().has_local_ready() &&
              !Coordinator::shared().global().empty(),
          "broadcast did not use local queue and overflow");
    co_return {};
}

struct Handoff {
    Notify event;
    std::latch started{1};
    std::latch blocked{1};
    std::latch resumed{1};
};

Task<> publish(Handoff &state, bool steal) {
    state.started.count_down();
    if (steal) {
        while (!Coordinator::shared().has_waits()) {
            std::this_thread::yield();
        }
    } else {
        state.blocked.wait();
    }
    state.event.notify_one();
    if (steal) {
        // A private run_next slot would deadlock here.
        state.resumed.wait();
    }
    co_return;
}

Task<> block_origin(Handoff &state) {
    state.blocked.count_down();
    state.resumed.wait();
    co_return;
}

Entry test_handoff(Handoff &state, bool steal) {
    auto origin = std::this_thread::get_id();
    co_await async::spawn(publish(state, steal));
    state.started.wait();
    if (!steal) {
        // The publisher is waiting. Only the original worker can run this.
        co_await async::spawn(block_origin(state));
    }
    co_awaits state.event.wait();
    check((origin == std::this_thread::get_id()) == steal,
          "receiver resumed on the wrong worker");
    state.resumed.count_down();
    co_return {};
}

struct Race {
    Notify event;
    Result result{};
    std::stop_source stop;
    std::barrier<> start{2};
};

Task<> send(Race &race) {
    race.start.arrive_and_wait();
    race.event.notify_one();
    co_return;
}

Entry race_cancel(Race &race) {
    co_await async::spawn(observe(race.event, race.result),
                          race.stop.get_token());
    while (!Coordinator::shared().has_waits()) {
        std::this_thread::yield();
    }
    co_await async::spawn(send(race));
    race.start.arrive_and_wait();
    race.stop.request_stop();
    co_return {};
}

Entry check_permit(Race &race) {
    auto result =
        co_awaits async::when_any(race.event.wait(), async::sleep_for(1ms));
    check(race.result != Result::Pending &&
              (result.index() == 0) == (race.result == Result::Cancelled),
          "notification was lost or consumed twice");
    co_return {};
}

Task<> delayed_notify(Notify &event) {
    check((co_await async::sleep_for(5ms)).has_value(), "timer cancelled");
    event.notify_one();
}

Entry shutdown_entry(Notify &event, Result &result, bool cancel) {
    auto token = co_await async::current_stop_token();
    co_await async::spawn(observe(event, result),
                          cancel ? token : std::stop_token{});
    while (!Coordinator::shared().has_waits()) {
        std::this_thread::yield();
    }
    if (!cancel) {
        co_await async::spawn(delayed_notify(event));
    }
    co_return {};
}

Task<> pong(Notify &ping, Notify &reply) {
    for (int i = 0; i < 1000; ++i) {
        check((co_await ping.wait()).has_value(), "unexpected cancellation");
        reply.notify_one();
    }
}

Entry ping_pong(Notify &ping, Notify &reply) {
    co_await async::spawn(pong(ping, reply),
                          co_await async::current_stop_token());
    for (int i = 0; i < 1000; ++i) {
        ping.notify_one();
        co_awaits reply.wait();
    }
    co_return {};
}
} // namespace

int main() {
    ::alarm(20);
    run(test_fifo());
    run(test_pre_cancelled());
    Notify event;
    std::size_t count = 0;
    constexpr auto total = 2 * async::detail::LocalQueue::capacity + 1;
    run(test_overflow(event, count, total));
    check(count == total, "lost a waiter across queue overflow");
    for (bool steal : {true, false}) {
        Handoff state;
        run(test_handoff(state, steal), 2);
    }
    for (bool cancel : {true, false}) {
        Result result{};
        run(shutdown_entry(event, result, cancel), 4);
        check(result == (cancel ? Result::Cancelled : Result::Notified),
              "shutdown lost a waiting task");
    }
    for (auto workers : {1, 4}) {
        run(test_permit(), workers);
        Notify ping, reply;
        run(ping_pong(ping, reply), workers);
    }
    for (int i = 0; i < 32; ++i) {
        Race race;
        run(race_cancel(race), 3);
        run(check_permit(race));
    }
}
