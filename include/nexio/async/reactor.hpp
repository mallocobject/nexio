#pragma once

#include "nexio/async/poller.hpp"
#include "nexio/async/task_list.hpp"
#include "nexio/async/waker.hpp"
#include "nexio/util/expected.hpp"
#include "nexio/util/logger.hpp"
#include "nexio/util/noncopyable.hpp"
#include "nexio/util/unique_fd.hpp"
#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <experimental/scope>
#include <limits>
#include <map>
#include <optional>
#include <stop_token>
#include <sys/eventfd.h>
#include <thread>
#include <unordered_map>
#include <utility>
#include <variant>
#include <vector>

namespace nexio::async::detail {
class Reactor : util::noncopyable {
    using Clock = std::chrono::steady_clock;
    using TimePoint = Clock::time_point;
    using Duration = Clock::duration;
    using Milliseconds = std::chrono::milliseconds;
    using Timers = std::multimap<TimePoint, WaitId>;

    // 跨线程取消只唤醒 Reactor，由所属线程修改等待表。
    struct WaitStopCallback {
        Reactor &reactor;
        WaitId id;

        void operator()() const noexcept {
            if (reactor.owner_ != std::this_thread::get_id()) {
                reactor.wake_for_stop();
                return;
            }
            NEXIO_ASSERT(reactor.local_cancellations_.size() <
                             reactor.local_cancellations_.capacity(),
                         "missing capacity for cancellation");
            reactor.local_cancellations_.push_back(id);
        }
    };

    struct WaitRecord {
        using Registration = std::variant<FdRegistration, Timers::iterator>;

        WaitRecord(TaskPromiseBase &task, util::Expected<> &result)
            : task(task), result(result) {
        }

        TaskPromiseBase &task;
        util::Expected<> &result;
        Registration registration;
        std::optional<std::stop_callback<WaitStopCallback>> on_stop;
    };

  public:
    Reactor() = default;

    [[nodiscard]] util::Expected<> prepare() {
        if (wake_fd_ >= 0) {
            return {};
        }
        if (auto result = poller_.prepare(); !result) {
            return result;
        }
        util::UniqueFd fd{::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC)};
        if (fd < 0) {
            return util::Unexpected{util::from_errno(errno)};
        }
        if (auto result = poller_.add({.fd_ = fd, .flags_ = EPOLLIN});
            !result) {
            return result;
        }
        wake_fd_ = std::move(fd);
        return {};
    }

    [[nodiscard]] bool has_pending() const noexcept {
        return !waits_.empty();
    }

    void wake() const noexcept {
        // EAGAIN 表示已有唤醒信号待处理。
        while (::eventfd_write(wake_fd_, 1) < 0 && errno == EINTR) {
        }
    }

    [[nodiscard]] Waker waker() const noexcept {
        return Waker{&Reactor::wake_thunk, const_cast<Reactor *>(this)};
    }

    [[nodiscard]] int next_timeout_ms() const noexcept {
        if (timers_.empty()) {
            return -1;
        }

        const auto delay = std::chrono::ceil<Milliseconds>(
            timers_.begin()->first - Clock::now());
        const auto limit = Milliseconds{std::numeric_limits<int>::max()};
        return static_cast<int>(
            std::clamp(delay, Milliseconds::zero(), limit).count());
    }

    void drain_local_cancellations(TaskList &ready) {
        for (WaitId id : local_cancellations_) {
            complete_wait(id, ready);
        }
        local_cancellations_.clear();
    }

    [[nodiscard]] util::Expected<> poll(int timeout_ms, TaskList &ready) {
        if (!local_cancellations_.empty()) {
            drain_local_cancellations(ready);
            timeout_ms = 0;
        }

        auto events = poller_.wait(timeout_ms);
        if (!events) [[unlikely]] {
            if (remote_stop_pending_.load(std::memory_order_acquire)) {
                drain_wakeup(ready);
            }
            return util::Unexpected{events.error()};
        }
        for (const auto &event : *events) {
            const auto id = static_cast<WaitId>(event.data.u64);
            if (id == WaitId::null) {
                drain_wakeup(ready);
            } else {
                complete_wait(id, ready);
            }
        }

        const auto now = Clock::now();
        while (!timers_.empty() && timers_.begin()->first <= now) {
            complete_wait(timers_.begin()->second, ready);
        }

        return {};
    }

    bool wait(TaskPromiseBase &task,
              std::variant<FdRegistration, Duration> operation,
              util::Expected<> &result) {
        if (task.token.stop_requested()) {
            result =
                util::Unexpected{util::make_error_code(util::Error::Cancelled)};
            return false;
        }
        const auto wait_id = allocate_wait_id(next_wait_id_);
        if (!wait_id) [[unlikely]] {
            result = util::Unexpected{wait_id.error()};
            return false;
        }
        const auto id = *wait_id;

        // 为每个等待预留一次取消，避免回调内分配。
        const bool cancellable = task.token.stop_possible();
        const auto capacity = local_cancellations_.capacity();
        if (cancellable && waits_.size() >= capacity) {
            local_cancellations_.reserve(
                std::max(waits_.size() + 1, capacity + capacity / 2));
        }

        const auto it = waits_.try_emplace(id, task, result).first;
        std::experimental::scope_exit rollback{[&] { waits_.erase(it); }};
        auto &record = it->second;
        if (auto *fd = std::get_if<FdRegistration>(&operation)) {
            fd->wait_id_ = id;
            if (result = poller_.add(*fd); !result) {
                return false;
            }
            record.registration = *fd;
        } else {
            const auto now = Clock::now();
            const auto delay = std::clamp(std::get<Duration>(operation),
                                          Duration::zero(),
                                          TimePoint::max() - now);
            record.registration = timers_.emplace(now + delay, id);
        }

        if (cancellable) {
            record.on_stop.emplace(task.token, WaitStopCallback{*this, id});
        }
        rollback.release();
        return true;
    }

  private:
    static void wake_thunk(void *context) noexcept {
        static_cast<const Reactor *>(context)->wake();
    }

    void wake_for_stop() noexcept {
        if (!remote_stop_pending_.exchange(true, std::memory_order_acq_rel)) {
            wake();
        }
    }

    void drain_wakeup(TaskList &ready) {
        eventfd_t count;
        while (::eventfd_read(wake_fd_, &count) < 0 && errno == EINTR) {
        }
        if (!remote_stop_pending_.exchange(false, std::memory_order_acquire)) {
            return;
        }
        for (auto it = waits_.begin(); it != waits_.end();) {
            auto current = it++;
            if (current->second.task.token.stop_requested()) {
                complete_wait(current->first, ready);
            }
        }
    }

    void complete_wait(WaitId id, TaskList &ready) {
        auto node = waits_.extract(id);
        if (node.empty()) {
            return;
        }

        auto &record = node.mapped();
        if (auto *fd = std::get_if<FdRegistration>(&record.registration)) {
            (void)poller_.remove(*fd);
        } else {
            timers_.erase(std::get<Timers::iterator>(record.registration));
        }

        // 发布任务前等待并发的取消回调退出。
        record.on_stop.reset();
        if (record.task.token.stop_requested()) {
            record.result =
                util::Unexpected{util::make_error_code(util::Error::Cancelled)};
        } else {
            record.result = {};
        }
        ready.push_back(record.task);
    }

    const std::thread::id owner_{std::this_thread::get_id()};
    Poller poller_;
    util::UniqueFd wake_fd_;
    std::atomic<bool> remote_stop_pending_{false};
    std::vector<WaitId> local_cancellations_;
    Timers timers_;
    std::unordered_map<WaitId, WaitRecord> waits_;
    WaitId next_wait_id_{1};
};
} // namespace nexio::async::detail
