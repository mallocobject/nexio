#include "check.hpp"
#include "nexio/async/mpsc.hpp"
#include "nexio/async/runtime.hpp"
#include "nexio/async/sleep.hpp"
#include "nexio/async/when_any.hpp"
#include <array>
#include <barrier>
#include <chrono>
#include <csignal>
#include <memory>
#include <stop_token>
#include <sys/wait.h>
#include <thread>
#include <type_traits>
#include <unistd.h>
#include <utility>

namespace {
using namespace nexio;
using namespace std::chrono_literals;
using namespace async::mpsc;
using async::Task;
using test::check;
using test::require;
using util::Error;
using Entry = Task<util::Expected<>>;

static_assert(std::is_copy_constructible_v<Sender<int>>);
static_assert(!std::is_copy_constructible_v<Receiver<int>>);
static_assert(!std::is_copy_assignable_v<Receiver<int>>);
static_assert(std::is_move_assignable_v<Receiver<int>>);

void run(Entry task, std::size_t workers = 1) {
    require(async::Runtime::instance().run(std::move(task), workers));
    auto &coordinator = async::detail::Coordinator::shared();
    check(!coordinator.has_waits() && coordinator.global().empty(),
          "channel left pending tasks");
}

template <typename T>
void failed(const util::Expected<T> &result, Error error) {
    check(!result && result.error() == util::make_error_code(error),
          "unexpected channel result");
}

#ifndef NDEBUG
void zero_capacity() {
    const auto child = ::fork();
    check(child >= 0, "fork failed");
    if (child == 0) {
        std::signal(SIGTRAP, [](int signal) { ::_exit(signal); });
        (void)channel<int>(0);
        ::_exit(0);
    }
    int status = 0;
    check(::waitpid(child, &status, 0) == child && WIFEXITED(status) &&
              WEXITSTATUS(status) == SIGTRAP,
          "zero capacity did not trigger the assertion");
}
#endif

Entry endpoints() {
    auto [tx, rx] = channel<std::unique_ptr<int>>(1);
    failed(rx.try_recv(), Error::ChannelEmpty);
    auto first = std::make_unique<int>(1);
    auto second = std::make_unique<int>(2);
    require(tx.try_send(std::move(first)));
    failed(tx.try_send(std::move(second)), Error::ChannelFull);
    check(!first && second && *second == 2, "try_send consumed rejected value");
    co_awaits rx.wait_readable();
    co_awaits rx.wait_readable();
    auto initial = require(rx.try_recv());
    check(initial && *initial && **initial == 1,
          "readiness consumed the message");
    co_awaits tx.send(std::move(second));
    rx.close();
    rx.close();
    check(rx.is_closed() && tx.is_closed(), "close not visible");
    auto rejected = std::make_unique<int>(3);
    failed(tx.try_send(std::move(rejected)), Error::ChannelClosed);
    check(rejected != nullptr, "closed channel moved from caller");
    failed(co_await tx.send(std::move(rejected)), Error::ChannelClosed);
    auto value = co_awaits rx.recv();
    check(value && **value == 2, "closed channel lost buffered value");
    co_awaits rx.wait_readable();
    check(!(co_awaits rx.recv()) && !require(rx.try_recv()), "expected EOF");
    co_return {};
}

Entry lifetimes() {
    auto [tx, values] = channel<int>(2);
    auto pending = tx.send(123);
    tx.reset();
    check(!values.is_closed(), "pending send lost sender ownership");
    co_awaits std::move(pending);
    check(values.is_closed() && require(values.try_recv()) == 123 &&
              !require(values.try_recv()),
          "last sender did not close after drain");

    auto [sender, receiver] = channel<std::shared_ptr<int>>(1);
    auto object = std::make_shared<int>(3);
    std::weak_ptr<int> weak = object;
    require(sender.try_send(std::move(object)));
    receiver = channel<std::shared_ptr<int>>(1).second;
    check(weak.expired() && sender.is_closed(),
          "receiver drop kept queued value");
    co_return {};
}

Entry reset_sender() {
    auto [tx, rx] = channel<std::unique_ptr<int>>(1);
    auto other = tx;
    tx.reset();
    tx.reset();
    check(tx.is_closed() && !other.is_closed() && !rx.is_closed(),
          "reset affected another endpoint");
    auto value = std::make_unique<int>(42);
    failed(tx.try_send(std::move(value)), Error::ChannelClosed);
    check(value != nullptr, "reset sender consumed rejected value");
    failed(co_await tx.send(nullptr), Error::ChannelClosed);
    co_awaits other.send(std::move(value));
    other.reset();
    check(rx.is_closed(), "last reset did not close channel");
    auto item = co_awaits rx.recv();
    check(item && *item && **item == 42, "reset lost buffered value");
    check(!(co_awaits rx.recv()), "expected EOF after last reset");
    co_return {};
}

Task<> blocked(Sender<int> tx, int value, Error &status, Sender<int> done) {
    auto sent = co_await tx.send(value);
    status = sent ? Error::Success : static_cast<Error>(sent.error().value());
    require(done.try_send(std::move(value)));
}

// 单 Worker 下，等已提交的发送任务都进入等待队列，再逐个释放容量。
Entry fifo() {
    auto [tx, rx] = channel<int>(1);
    auto [done, completed] = channel<int>(5);
    require(tx.try_send(0));
    std::array<Error, 5> results{};
    std::array<std::stop_source, 5> stops;
    for (int i = 0; i < 5; ++i) {
        co_await async::spawn(blocked(tx, i + 1, results[i], done),
                              stops[i].get_token());
        co_awaits async::sleep_for(0ms);
    }
    stops[1].request_stop();
    stops[4].request_stop();
    for (int i = 0; i < 2; ++i) {
        co_awaits completed.recv();
    }
    check(results[1] == Error::Cancelled && results[4] == Error::Cancelled,
          "cancel middle/tail");
    check(require(rx.try_recv()) == 0, "unexpected first value");
    stops[0].request_stop();
    failed(tx.try_send(6), Error::ChannelFull);
    check(require(rx.try_recv()) == 1 && require(rx.try_recv()) == 3 &&
              require(rx.try_recv()) == 4,
          "FIFO refill failed");
    for (int i = 0; i < 3; ++i) {
        co_awaits completed.recv();
    }
    check(results[0] == Error::Success && results[2] == Error::Success &&
              results[3] == Error::Success,
          "late cancellation revoked send");
    failed(rx.try_recv(), Error::ChannelEmpty);
    co_return {};
}

Entry close_waiters(bool drop) {
    auto [tx, rx] = channel<int>(1);
    auto [done, completed] = channel<int>(8);
    require(tx.try_send(7));
    std::array<Error, 8> results{};
    for (int i = 0; i < 8; ++i) {
        co_await async::spawn(blocked(tx, i, results[i], done));
    }
    co_awaits async::sleep_for(0ms);
    if (drop) {
        auto abandoned = std::move(rx);
    } else {
        rx.close();
        check((co_awaits rx.recv()) == 7 && !(co_awaits rx.recv()),
              "close failed to drain");
    }
    for (int i = 0; i < 8; ++i) {
        co_awaits completed.recv();
    }
    for (auto error : results) {
        check(error == Error::ChannelClosed, "blocked sender survived close");
    }
    co_return {};
}

Task<> wait_cancel(Receiver<int> &rx, Sender<int> done) {
    failed(co_await rx.recv(), Error::Cancelled);
    require(done.try_send(1));
}

Entry cancel_reader() {
    auto [tx, rx] = channel<int>(1);
    auto [done, completed] = channel<int>(1);
    std::stop_source stop;
    co_await async::spawn(wait_cancel(rx, done), stop.get_token());
    co_awaits async::sleep_for(0ms);
    failed(rx.try_recv(), Error::AlreadyStarted);
    failed(co_await rx.wait_readable(), Error::AlreadyStarted);
    stop.request_stop();
    co_awaits completed.recv();
    require(tx.try_send(4));
    check((co_awaits rx.recv()) == 4, "cancelled reader took message");
    co_return {};
}

Task<> pre_cancel(Sender<int> tx,
                  Receiver<int> &rx,
                  std::stop_source &stop,
                  Sender<int> done) {
    stop.request_stop();
    failed(co_await tx.send(2), Error::Cancelled);
    failed(co_await rx.recv(), Error::Cancelled);
    failed(co_await rx.wait_readable(), Error::Cancelled);
    require(done.try_send(1));
}

Entry cancelled_fast_path() {
    auto [tx, rx] = channel<int>(2);
    auto [done, completed] = channel<int>(1);
    std::stop_source stop;
    require(tx.try_send(1));
    co_await async::spawn(pre_cancel(tx, rx, stop, done), stop.get_token());
    co_awaits completed.recv();
    check(require(rx.try_recv()) == 1, "pre-cancelled read consumed message");
    failed(rx.try_recv(), Error::ChannelEmpty);
    co_return {};
}

Task<> drop_sender(Sender<int>) {
    co_return;
}

Entry eof_wait() {
    auto [tx, rx] = channel<int>(1);
    co_await async::spawn(drop_sender(std::move(tx)));
    co_awaits rx.wait_readable();
    check(!require(rx.try_recv()), "readability missed close");
    auto [other, values] = channel<int>(1);
    co_await async::spawn(drop_sender(std::move(other)));
    check(!(co_awaits values.recv()), "waiting reader missed close");
    co_return {};
}

Task<> send_and_finish(Sender<int> tx) {
    require(tx.try_send(42));
    co_return;
}

Entry readability() {
    auto [tx, rx] = channel<int>(1);
    auto timeout =
        co_awaits async::when_any(rx.wait_readable(), async::sleep_for(1ms));
    check(timeout.index() == 1, "empty channel reported readable");
    for (int i = 0; i < 64; ++i) {
        // 即使发送分支赢得竞态，消息也必须留在队列中。
        co_awaits async::when_any(rx.wait_readable(), send_and_finish(tx));
        check(require(rx.try_recv()) == 42, "when_any consumed message");
        failed(rx.try_recv(), Error::ChannelEmpty);
    }
    require(tx.try_send(42));
    auto ready =
        co_awaits async::when_any(rx.wait_readable(), async::sleep_for(1h));
    check(ready.index() == 0 && require(rx.try_recv()) == 42,
          "missing readiness");
    co_return {};
}

Task<> produce(Sender<int> tx, int id, int count) {
    for (int i = 0; i < count; ++i) {
        require(co_await tx.send(id * count + i));
    }
}

Entry many_senders(std::size_t capacity) {
    auto [tx, rx] = channel<int>(capacity);
    constexpr int count = 1000;
    constexpr int producers = 8;
    std::array<int, producers> seen{};
    for (int i = 0; i < producers; ++i) {
        co_await async::spawn(produce(tx, i, count));
    }
    tx.reset();
    while (auto message = co_awaits rx.recv()) {
        const int id = *message / count;
        check(id >= 0 && id < producers && *message % count == seen[id],
              "lost or reordered value");
        ++seen[id];
    }
    for (int n : seen) {
        check(n == count, "premature EOF");
    }
    co_return {};
}

Task<>
race_stop(std::barrier<> &start, std::stop_source stop, Sender<int> done) {
    start.arrive_and_wait();
    stop.request_stop();
    require(done.try_send(2));
    co_return;
}

Entry race() {
    auto [tx, rx] = channel<int>(1);
    auto [done, completed] = channel<int>(2);
    std::stop_source stop;
    Error result{};
    std::barrier start(2);
    require(tx.try_send(0));
    co_await async::spawn(blocked(tx, 1, result, done), stop.get_token());
    while (!async::detail::Coordinator::shared().has_waits()) {
        std::this_thread::yield();
    }
    co_await async::spawn(race_stop(start, stop, done));
    start.arrive_and_wait();
    check(require(rx.try_recv()) == 0, "unexpected initial message");
    co_awaits completed.recv();
    co_awaits completed.recv();
    auto message = rx.try_recv();
    if (result == Error::Cancelled) {
        failed(message, Error::ChannelEmpty);
    } else {
        check(result == Error::Success && require(message) == 1,
              "committed send lost");
    }
    co_return {};
}
} // namespace

int main() {
    ::alarm(30);
#ifndef NDEBUG
    zero_capacity();
#endif
    run(endpoints());
    run(lifetimes());
    run(reset_sender());
    run(fifo());
    run(close_waiters(false));
    run(close_waiters(true));
    run(cancel_reader());
    run(cancelled_fast_path());
    for (auto workers : {1, 4}) {
        run(eof_wait(), workers);
        run(readability(), workers);
        run(many_senders(1), workers);
        run(many_senders(17), workers);
    }
    for (int i = 0; i < 32; ++i) {
        run(race(), 3);
    }
}
