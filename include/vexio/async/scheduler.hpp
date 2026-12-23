#pragma once

#include "vexio/async/idle.hpp"
#include "vexio/async/local_queue.hpp"
#include "vexio/async/task_list.hpp"
#include "vexio/async/worker_registry.hpp"
#include "vexio/util/expected.hpp"
#include "vexio/util/logger.hpp"
#include "vexio/util/noncopyable.hpp"
#include <cstddef>
#include <stop_token>
#include <utility>

namespace vexio::async::detail {
class Scheduler : util::noncopyable {
  public:
    static constexpr std::size_t budget = 256;
    static constexpr std::size_t global_queue_interval = 61;
    static constexpr std::size_t run_next_limit = 3;
    static_assert(global_queue_interval > 1);

    class WorkerContext {
      private:
        WorkerRegistry::Registration registration_;

      public:
        explicit WorkerContext(Scheduler &scheduler)
            : registration_(scheduler.workers_, scheduler.local_) {
            // Loop 启动前提交的普通任务现在可以被窃取。
            scheduler.notify_batch();
        }

        Idle::WorkerState idle{};
    };

    [[nodiscard]] WorkerContext register_worker() {
        return WorkerContext{*this};
    }

    bool has_peers() const noexcept {
        return workers_.has_peers();
    }

    bool has_local_ready() const noexcept {
        return run_next_ || !local_.empty();
    }

    bool has_ready() const noexcept {
        return has_local_ready() || !global_.empty();
    }

    bool has_shared_work() const noexcept {
        return !global_.empty() || (has_peers() && workers_.has_work());
    }

    // 入口只由调用线程认领，不进入可窃取的本地队列。
    void submit_initial(CoroutineFrame frame,
                        std::stop_token token,
                        TaskCompletion completion) noexcept {
        VEXIO_ASSERT(!has_local_ready(),
                     "initial task requires an idle scheduler");
        global_tick_ = run_next_streak_ = 0;
        run_next_ = &bind_task(std::move(frame), std::move(token), completion);
    }

    void submit(CoroutineFrame frame,
                std::stop_token token,
                TaskCompletion completion) noexcept {
        enqueue(bind_task(std::move(frame), std::move(token), completion));
    }

    [[nodiscard]] util::Expected<>
    defer_child(CoroutineFrame frame,
                std::stop_token token,
                TaskCompletion completion) noexcept {
        if (!frame) [[unlikely]] {
            return util::Unexpected{
                util::make_error_code(util::Error::EmptyTask)};
        }
        auto &task = bind_task(std::move(frame), std::move(token), completion);
        pending_.push_back(task);
        return {};
    }

    void wake(TaskPromiseBase &task) noexcept {
        mark_ready(task);
        schedule_next(task);
    }

    void wake_batch(TaskList &ready) noexcept {
        if (ready.empty()) {
            return;
        }
        while (auto *task = ready.pop_front()) {
            mark_ready(*task);
            local_.push(*task, global_);
        }
        notify_batch();
    }

    [[nodiscard]] util::Expected<> run_ready(WorkerContext &context) {
        for (std::size_t remaining = budget; remaining > 0; --remaining) {
            auto *task = next_task(context.idle);
            if (!task) {
                return {};
            }
            context.idle.finish_search();
            if (auto result = run_task(*task); !result) [[unlikely]] {
                return result;
            }
        }

        if (auto *next = std::exchange(run_next_, nullptr)) {
            enqueue(*next);
        }
        return {};
    }

  private:
    void notify_batch() noexcept {
        const std::size_t local_reserve = run_next_ ? 0 : 1;
        if (!global_.empty() ||
            (has_peers() && local_.size() > local_reserve)) {
            Idle::shared().notify_one();
        }
    }

    void notify_peers() noexcept {
        if (has_peers() || !global_.empty()) {
            Idle::shared().notify_one();
        }
    }

    void enqueue(TaskPromiseBase &task) noexcept {
        local_.push(task, global_);
        notify_peers();
    }

    static void mark_ready(TaskPromiseBase &task) noexcept {
        VEXIO_ASSERT(task.state == TaskState::Waiting,
                     "waking an inactive task");
        task.state = TaskState::Ready;
    }

    void schedule_next(TaskPromiseBase &task) noexcept {
        if (auto *previous = std::exchange(run_next_, &task)) {
            enqueue(*previous);
        }
    }

    static TaskPromiseBase &bind_task(CoroutineFrame frame,
                                      std::stop_token token,
                                      TaskCompletion completion) noexcept {
        VEXIO_ASSERT(frame && !frame->started() && completion.complete,
                     "invalid task submission");
        frame->token = std::move(token);
        frame->completion = completion;
        return *frame.release();
    }

    TaskPromiseBase *pop_ready(bool check_global) noexcept {
        if (check_global && has_local_ready()) {
            if (auto *task = global_.pop_front()) {
                run_next_streak_ = 0;
                return task;
            }
        }

        if (run_next_ &&
            (run_next_streak_ < run_next_limit || local_.empty())) {
            ++run_next_streak_;
            return std::exchange(run_next_, nullptr);
        }

        run_next_streak_ = 0;
        if (auto *task = local_.pop(global_)) {
            return task;
        }
        // 让出优先级时，本地队列可能已被其他线程取空。
        return std::exchange(run_next_, nullptr);
    }

    TaskPromiseBase *next_task(Idle::WorkerState &idle) noexcept {
        const bool check_global = global_tick_ + 1 == global_queue_interval;
        auto *task = pop_ready(check_global);
        if (!task) {
            const auto worker_count = workers_.size();
            if (worker_count > 1 && idle.try_search(worker_count)) {
                task = workers_.steal(local_);
            }
        }
        if (task) {
            global_tick_ = check_global ? 0 : global_tick_ + 1;
        }
        return task;
    }

    void publish_pending() noexcept {
        if (pending_.size() == 1) {
            schedule_next(*pending_.pop_front());
        } else if (!pending_.empty()) {
            while (auto *child = pending_.pop_front()) {
                local_.push(*child, global_);
            }
            notify_peers();
        }
    }

    util::Expected<> run_task(TaskPromiseBase &task) {
        // 已启动的任务需恢复以处理取消。
        if (task.started() || !task.token.stop_requested()) {
            task.state = TaskState::Running;
            task.handle.resume();
            if (!task.handle.done() &&
                task.state != TaskState::ShortCircuited) {
                task.state = TaskState::Waiting;
                // 发布后其他线程可能立即销毁父帧。
                publish_pending();
                return {};
            }
        }

        VEXIO_ASSERT(pending_.empty(), "deferred children require suspension");
        const auto [complete, context] = task.completion;
        return complete(task, context);
    }

    TaskList pending_;
    TaskPromiseBase *run_next_{nullptr};
    LocalQueue local_;
    GlobalQueue &global_{GlobalQueue::shared()};
    WorkerRegistry &workers_{WorkerRegistry::shared()};
    std::size_t global_tick_{0};
    std::size_t run_next_streak_{0};
};
} // namespace vexio::async::detail
