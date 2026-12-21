#pragma once

#include "vexio/async/poller.hpp"
#include "vexio/async/scheduler.hpp"
#include "vexio/util/expected.hpp"
#include "vexio/util/logger.hpp"
#include "vexio/util/noncopyable.hpp"
#include "vexio/util/unique_fd.hpp"
#include <algorithm>
#include <cerrno>
#include <chrono>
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

namespace vexio::async::detail {
// WaitId 只标识一次等待。过期的 epoll 事件或取消通知不能唤醒后续等待。
class Reactor : util::noncopyable {
    using Clock = std::chrono::steady_clock;
    using TimePoint = Clock::time_point;
    using Duration = Clock::duration;
    using Milliseconds = std::chrono::milliseconds;
    using Timers = std::multimap<TimePoint, WaitId>;

    // stop_callback 在发起停止请求的线程执行。只有所属线程能修改等待表。
    struct WaitStopCallback {
        Reactor &reactor;
        WaitId id;

        void operator()() const noexcept {
            if (reactor.owner_ != std::this_thread::get_id()) {
                reactor.wake_for_stop();
                return;
            }
            VEXIO_ASSERT(reactor.pending_cancellations_.size() <
                             reactor.pending_cancellations_.capacity(),
                         "missing capacity for cancellation");
            reactor.pending_cancellations_.push_back(id);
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
    explicit Reactor(Scheduler &scheduler) : scheduler_(scheduler) {
    }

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
        // WaitId::null 留给常驻的唤醒事件，不使用 EPOLLONESHOT。
        if (auto result = poller_.add({.fd_ = fd, .flags_ = EPOLLIN});
            !result) {
            return result;
        }
        wake_fd_ = std::move(fd);
        return {};
    }

    void clear() {
        for (auto &[id, wait] : waits_) {
            if (auto *fd = std::get_if<FdRegistration>(&wait.registration)) {
                (void)poller_.remove(*fd);
            }
        }
        waits_.clear();
        timers_.clear();
        pending_cancellations_.clear();
    }

    [[nodiscard]] util::Expected<> poll() {
        cancel_pending_waits();

        auto events = poller_.wait(poll_timeout_ms());
        if (!events) [[unlikely]] {
            return util::Unexpected{events.error()};
        }
        for (const auto &event : *events) {
            const auto id = static_cast<WaitId>(event.data.u64);
            if (id == WaitId::null) {
                drain_stop_requests();
            } else {
                complete_wait(id);
            }
        }

        const auto now = Clock::now();
        while (!timers_.empty() && timers_.begin()->first <= now) {
            complete_wait(timers_.begin()->second);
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
        const auto allocated = allocate_wait_id(next_wait_id_);
        if (!allocated) [[unlikely]] {
            result = util::Unexpected{allocated.error()};
            return false;
        }
        const auto id = *allocated;

        // 每次等待最多触发一次回调，避免在 noexcept 回调中分配内存。
        const auto capacity = pending_cancellations_.capacity();
        if (task.token.stop_possible() && waits_.size() >= capacity) {
            pending_cancellations_.reserve(
                std::max(waits_.size() + 1, capacity + capacity / 2));
        }

        const auto it = waits_.try_emplace(id, task, result).first;
        auto &wait = it->second;
        if (auto *fd = std::get_if<FdRegistration>(&operation)) {
            fd->wait_id_ = id;
            if (result = poller_.add(*fd); !result) {
                waits_.erase(it);
                return false;
            }
            wait.registration = *fd;
        } else {
            const auto now = Clock::now();
            const auto delay = std::clamp(std::get<Duration>(operation),
                                          Duration::zero(),
                                          TimePoint::max() - now);
            wait.registration = timers_.emplace(now + delay, id);
        }

        if (task.token.stop_possible()) {
            wait.on_stop.emplace(task.token, WaitStopCallback{*this, id});
        }
        return true;
    }

  private:
    int poll_timeout_ms() const noexcept {
        if (scheduler_.has_ready()) {
            return 0;
        }
        if (timers_.empty()) {
            return -1;
        }

        const auto delay = std::chrono::ceil<Milliseconds>(
            timers_.begin()->first - Clock::now());
        const auto limit = Milliseconds{std::numeric_limits<int>::max()};
        return static_cast<int>(
            std::clamp(delay, Milliseconds::zero(), limit).count());
    }

    void wake_for_stop() const noexcept {
        // EAGAIN 表示计数器已满，已有唤醒信号待处理。
        while (::eventfd_write(wake_fd_, 1) < 0 && errno == EINTR) {
        }
    }

    void drain_stop_requests() {
        eventfd_t count;
        while (::eventfd_read(wake_fd_, &count) < 0 && errno == EINTR) {
        }
        // 跨线程请求可合并。先清空计数器，再检查 token，避免漏掉并发请求。
        for (auto it = waits_.begin(); it != waits_.end();) {
            auto current = it++;
            if (current->second.on_stop &&
                current->second.task.token.stop_requested()) {
                complete_wait(current->first);
            }
        }
    }

    void cancel_pending_waits() {
        for (WaitId id : pending_cancellations_) {
            complete_wait(id);
        }
        pending_cancellations_.clear();
    }

    void complete_wait(WaitId id) {
        auto wait = waits_.extract(id);
        if (wait.empty()) {
            return;
        }

        auto &record = wait.mapped();
        if (auto *fd = std::get_if<FdRegistration>(&record.registration)) {
            (void)poller_.remove(*fd);
        } else {
            timers_.erase(std::get<Timers::iterator>(record.registration));
        }

        // 就绪和取消可能来自同一次 epoll_wait，优先响应已收到的取消。
        if (record.task.token.stop_requested()) {
            record.result =
                util::Unexpected{util::make_error_code(util::Error::Cancelled)};
        } else {
            record.result = {};
        }
        scheduler_.wake(record.task);
    }

    Scheduler &scheduler_;
    const std::thread::id owner_{std::this_thread::get_id()};
    Poller poller_;
    util::UniqueFd wake_fd_;
    std::vector<WaitId> pending_cancellations_;
    Timers timers_;
    std::unordered_map<WaitId, WaitRecord> waits_;
    WaitId next_wait_id_{1};
};
} // namespace vexio::async::detail
