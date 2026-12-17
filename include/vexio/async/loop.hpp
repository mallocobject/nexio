#pragma once

#include "vexio/async/poller.hpp"
#include "vexio/async/task_context.hpp"
#include "vexio/util/expected.hpp"
#include "vexio/util/logger.hpp"
#include "vexio/util/noncopyable.hpp"
#include <algorithm>
#include <chrono>
#include <coroutine>
#include <cstdint>
#include <exception>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <stop_token>
#include <unordered_map>
#include <utility>
#include <variant>
#include <vector>

namespace vexio::async {
template <typename T>
class Task;

template <std::uint32_t EventType>
struct FdAwaiter;

namespace detail {
template <typename Dura>
struct TimerAwaiter;

template <typename T>
struct TaskPromise;

struct CoroutineFrameDeleter {
    void operator()(void *address) const noexcept {
        std::coroutine_handle<>::from_address(address).destroy();
    }
};

using CoroutineFrame = std::unique_ptr<void, CoroutineFrameDeleter>;

struct TaskCompletion {
    util::Expected<> (*collect)(std::coroutine_handle<>, void *) noexcept;
    void *result{nullptr};
    TaskId parent{TaskId::null};
    void (*cancel)(void *) noexcept {nullptr};
    TaskId (*after_destroy)(void *) noexcept {nullptr};
};
} // namespace detail

class Loop : util::noncopyable {
  private:
    template <typename T>
    friend class Task;
    template <typename T>
    friend struct detail::TaskPromise;
    template <std::uint32_t EventType>
    friend struct FdAwaiter;
    template <typename Dura>
    friend struct detail::TimerAwaiter;

    using WaitId = detail::WaitId;
    using Clock = std::chrono::steady_clock;
    using TimePoint = Clock::time_point;
    using Duration = Clock::duration;
    using Milliseconds = std::chrono::milliseconds;
    using Timers = std::multimap<TimePoint, WaitId>;

    enum class TaskState { Ready, Running, Waiting, ShortCircuited };

    struct TaskStopCallback {
        Loop &loop;
        TaskId id;
        std::stop_source source;

        void operator()() noexcept {
            // Stop callbacks execute on the thread requesting the stop.
            if (&loop != &current()) [[unlikely]] {
                std::terminate();
            }
            loop.request_stop(id, source);
        }
    };

    struct TaskRecord {
        TaskRecord(detail::CoroutineFrame handle,
                   detail::TaskCompletion on_completion)
            : frame(std::move(handle)), completion(on_completion) {
        }

        detail::CoroutineFrame frame;
        detail::TaskCompletion completion;
        std::stop_source stop_source;
        std::optional<std::stop_callback<TaskStopCallback>> upstream_stop;
        TaskState state{TaskState::Ready};
        TaskId next_ready{TaskId::null};
        WaitId active_wait{WaitId::null};
        bool started{false};
    };

    struct WaitRecord {
        TaskId task;
        util::Expected<> *result;
        std::variant<FdRegistration, Timers::iterator> registration;
    };

  public:
    static Loop &current() {
        thread_local Loop instance;
        return instance;
    }

    [[nodiscard]] bool is_running() const noexcept {
        return running_;
    }

    [[nodiscard]] bool empty() const noexcept {
        return tasks_.empty();
    }

    // Server 在启动屏障前检查 epoll，普通调用者可直接调用 run()。
    [[nodiscard]] util::Expected<> prepare() {
        if (this != &current() || running_) [[unlikely]] {
            return util::Unexpected{
                util::make_error_code(util::Error::InvalidOperation)};
        }
        return poller_.prepare();
    }

    // 放弃出错后不再重试的任务。调用者仍可选择直接重试 run()。
    void discard_pending() {
        VEXIO_ASSERT(this == &current() && !running_,
                     "discard tasks only on an idle loop's thread");
        if (this != &current() || running_) {
            return;
        }
        for (auto &[id, wait] : waits_) {
            if (auto *fd = std::get_if<FdRegistration>(&wait.registration)) {
                (void)poller_.remove(*fd);
            }
        }
        waits_.clear();
        timers_.clear();
        ready_head_ = ready_tail_ = TaskId::null;
        tasks_.clear();
        pending_cancellations_.clear();
    }

    bool cancel(TaskId id) {
        VEXIO_ASSERT(this == &current(),
                     "cancel tasks on the event loop's thread");
        if (this != &current()) [[unlikely]] {
            return false;
        }
        auto task = tasks_.find(id);
        if (task == tasks_.end()) {
            return false;
        }

        return request_stop(id, task->second.stop_source);
    }

    [[nodiscard]] util::Expected<> run() {
        do {
            if (auto result = run_once(); !result) [[unlikely]] {
                return result;
            }
        } while (!tasks_.empty());
        return {};
    }

    [[nodiscard]] util::Expected<> run_once() {
        VEXIO_ASSERT(this == &current(), "drive the loop on its own thread");
        VEXIO_ASSERT(!running_, "the event loop is already running");
        if (auto result = prepare(); !result) [[unlikely]] {
            return result;
        }
        if (tasks_.empty()) {
            return {};
        }

        struct ResetRunning {
            bool &running;
            ~ResetRunning() {
                running = false;
            }
        };

        running_ = true;
        const ResetRunning reset_running{running_};

        cancel_pending_waits();

        int timeout_ms = -1;
        if (ready_head_ != TaskId::null) {
            timeout_ms = 0;
        } else if (!timers_.empty()) {
            const auto delay = std::chrono::ceil<Milliseconds>(
                timers_.begin()->first - Clock::now());
            timeout_ms = static_cast<int>(
                std::clamp(delay,
                           Milliseconds::zero(),
                           Milliseconds{std::numeric_limits<int>::max()})
                    .count());
        }

        auto events = poller_.wait(timeout_ms);
        if (!events) [[unlikely]] {
            return util::Unexpected{events.error()};
        }
        for (WaitId id : *events) {
            complete_wait(id, {});
        }

        const auto now = Clock::now();
        while (!timers_.empty() && timers_.begin()->first <= now) {
            complete_wait(timers_.begin()->second, {});
        }

        // Jobs submitted during this batch run after the next I/O poll.
        const TaskId last = ready_tail_;
        while (ready_head_ != TaskId::null) {
            const TaskId id = ready_head_;
            auto &task = tasks_.at(id);
            ready_head_ = std::exchange(task.next_ready, TaskId::null);
            if (ready_head_ == TaskId::null) {
                ready_tail_ = TaskId::null;
            }
            if (auto result = run_task(id, task); !result) [[unlikely]] {
                return result;
            }
            if (id == last) {
                break;
            }
        }
        return {};
    }

  private:
    Loop() = default;

    util::Expected<TaskId> submit(detail::CoroutineFrame frame,
                                  detail::TaskContext &context,
                                  std::stop_token token,
                                  detail::TaskCompletion completion) noexcept {
        VEXIO_ASSERT(this == &current(),
                     "submit tasks on the event loop's thread");
        if (this != &current()) [[unlikely]] {
            return util::Unexpected{
                util::make_error_code(util::Error::InvalidOperation)};
        }

        // Each live task can enqueue at most one cancellation. Entries for
        // retired tasks can remain in the queue until the next poll.
        const auto needed = pending_cancellations_.size() + tasks_.size() + 1;
        const auto capacity = pending_cancellations_.capacity();
        if (needed > capacity) {
            pending_cancellations_.reserve(
                std::max(needed, capacity + capacity / 2));
        }

        const auto allocated = detail::allocate_task_id();
        if (!allocated) [[unlikely]] {
            return util::Unexpected{allocated.error()};
        }
        const TaskId id = *allocated;
        auto entry = tasks_.try_emplace(id, std::move(frame), completion).first;
        auto &task = entry->second;
        context = {this, id, task.stop_source.get_token()};
        if (token.stop_possible()) {
            task.upstream_stop.emplace(
                std::move(token),
                TaskStopCallback{*this, id, task.stop_source});
        }
        enqueue(id, task);
        return id;
    }

    bool wait_for_fd(const detail::TaskContext &context,
                     FdRegistration registration,
                     util::Expected<> &result) {
        if (context.token.stop_requested()) {
            result =
                util::Unexpected{util::make_error_code(util::Error::Cancelled)};
            return false;
        }

        auto &task = tasks_.at(context.id);
        const auto allocated = detail::allocate_wait_id(next_wait_id_);
        if (!allocated) [[unlikely]] {
            result = util::Unexpected{allocated.error()};
            return false;
        }
        const WaitId id = *allocated;
        registration.wait_id_ = id;

        if (result = poller_.add(registration); !result) {
            return false;
        }

        waits_.emplace(id, WaitRecord{context.id, &result, registration}).first;

        task.active_wait = id;

        return true;
    }

    bool wait_for_timer(const detail::TaskContext &context,
                        Duration duration,
                        util::Expected<> &result) {
        if (context.token.stop_requested()) {
            result =
                util::Unexpected{util::make_error_code(util::Error::Cancelled)};
            return false;
        }

        auto &task = tasks_.at(context.id);
        const auto allocated = detail::allocate_wait_id(next_wait_id_);
        if (!allocated) [[unlikely]] {
            result = util::Unexpected{allocated.error()};
            return false;
        }
        const WaitId id = *allocated;
        const auto now = Clock::now();
        const auto delay =
            std::clamp(duration, Duration::zero(), TimePoint::max() - now);
        auto timer = timers_.emplace(now + delay, id);

        waits_.emplace(id, WaitRecord{context.id, &result, timer});

        task.active_wait = id;

        return true;
    }

    bool request_stop(TaskId id, std::stop_source &source) noexcept {
        if (!source.request_stop()) {
            return false;
        }
        VEXIO_ASSERT(pending_cancellations_.size() <
                         pending_cancellations_.capacity(),
                     "missing capacity for cancellation");
        pending_cancellations_.push_back(id);
        return true;
    }

    void cancel_pending_waits() {
        for (TaskId id : pending_cancellations_) {
            const auto task = tasks_.find(id);
            if (task != tasks_.end() &&
                task->second.active_wait != WaitId::null) {
                complete_wait(task->second.active_wait,
                              util::Unexpected{util::make_error_code(
                                  util::Error::Cancelled)});
            }
        }
        pending_cancellations_.clear();
    }

    void complete_wait(WaitId id, util::Expected<> result) {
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

        auto &task = tasks_.at(record.task);
        VEXIO_ASSERT(task.state == TaskState::Waiting && task.active_wait == id,
                     "completing an inactive wait");
        task.active_wait = WaitId::null;
        *record.result = std::move(result);
        enqueue(record.task, task);
    }

    void enqueue(TaskId id, TaskRecord &task) {
        task.state = TaskState::Ready;
        if (ready_tail_ != TaskId::null) {
            tasks_.at(ready_tail_).next_ready = id;
        } else {
            ready_head_ = id;
        }
        ready_tail_ = id;
    }

    void make_ready(TaskId id) {
        if (id == TaskId::null) {
            return;
        }

        auto task = tasks_.find(id);
        if (task != tasks_.end() && task->second.state == TaskState::Waiting) {
            enqueue(id, task->second);
        }
    }

    void mark_short_circuited(TaskId id) noexcept {
        auto &task = tasks_.at(id);
        VEXIO_ASSERT(task.state == TaskState::Running &&
                         task.active_wait == WaitId::null,
                     "only a running task can short circuit");
        task.state = TaskState::ShortCircuited;
    }

    util::Expected<> run_task(TaskId id, TaskRecord &task) {
        if (!task.started && task.stop_source.stop_requested()) {
            // The promise has no result until the coroutine body has run.
            return finish_task(id, {});
        }

        task.started = true;
        task.state = TaskState::Running;
        const auto handle =
            std::coroutine_handle<>::from_address(task.frame.get());
        handle.resume();

        if (!handle.done() && task.state != TaskState::ShortCircuited) {
            task.state = TaskState::Waiting;
            return {};
        }

        return finish_task(id, handle);
    }

    util::Expected<> finish_task(TaskId id, std::coroutine_handle<> handle) {
        auto finished = tasks_.extract(id);
        auto &completed = finished.mapped();
        const auto &completion = completed.completion;
        completed.upstream_stop.reset();
        util::Expected<> result;
        if (handle) {
            result = completion.collect(handle, completion.result);
        } else if (completion.cancel) {
            completion.cancel(completion.result);
        }
        completed.frame.reset();

        const auto parent = completion.after_destroy
                                ? completion.after_destroy(completion.result)
                                : completion.parent;
        make_ready(parent);
        return result;
    }

    detail::Poller poller_{};
    // The queue outlives the stop callbacks stored in tasks_.
    std::vector<TaskId> pending_cancellations_;
    Timers timers_;
    std::unordered_map<TaskId, TaskRecord> tasks_;
    std::unordered_map<WaitId, WaitRecord> waits_;
    WaitId next_wait_id_{1};
    TaskId ready_head_{TaskId::null};
    TaskId ready_tail_{TaskId::null};
    bool running_{false};
};
} // namespace vexio::async
