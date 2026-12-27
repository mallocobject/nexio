#pragma once

#include "nexio/async/coordinator.hpp"
#include "nexio/async/local_queue.hpp"
#include "nexio/async/task_list.hpp"
#include "nexio/async/waker.hpp"
#include "nexio/util/expected.hpp"
#include "nexio/util/logger.hpp"
#include "nexio/util/noncopyable.hpp"
#include <cstddef>
#include <memory>
#include <stop_token>
#include <utility>

namespace nexio::async::detail {
class Scheduler : util::noncopyable {
  public:
    static constexpr std::size_t budget = 256;
    static constexpr std::size_t global_queue_interval = 64;
    static constexpr std::size_t run_next_limit = 3;
    static_assert(global_queue_interval > 1);

    class WorkerContext {
      public:
        explicit WorkerContext(Scheduler &scheduler)
            : registration_(scheduler.coordinator_.workers(), scheduler.local_),
              idle_(scheduler.coordinator_.idle()) {
            // Loop 启动前提交的普通任务现在可以被窃取。
            scheduler.notify_batch();
        }

      private:
        friend class Scheduler;

        WorkerRegistry::Registration registration_;
        Idle::WorkerState idle_;
    };

    explicit Scheduler(
        Coordinator &coordinator = Coordinator::shared()) noexcept
        : coordinator_(coordinator) {
    }

    [[nodiscard]] WorkerContext register_worker() {
        return WorkerContext{*this};
    }

    [[nodiscard]] ParkGuard park(WorkerContext &context, Waker waker) noexcept {
        return coordinator_.park(context.idle_, waker);
    }

    bool has_peers() const noexcept {
        return coordinator_.has_peers();
    }

    bool has_local_ready() const noexcept {
        return run_next_ || !local_.empty();
    }

    bool has_ready() const noexcept {
        return has_local_ready() || !coordinator_.global().empty();
    }

    bool has_shared_work() const noexcept {
        return coordinator_.has_shared_work();
    }

    // 入口只由调用线程认领，不进入可窃取的本地队列。
    void submit_initial(CoroutineFrame frame,
                        std::stop_token token,
                        TaskCompletion completion) noexcept {
        NEXIO_ASSERT(!has_local_ready(),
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
        NEXIO_ASSERT(!pending_wait_.commit, "cannot mix child and wait");
        if (!frame) [[unlikely]] {
            return util::Unexpected{
                util::make_error_code(util::Error::EmptyTask)};
        }
        auto &task = bind_task(std::move(frame), std::move(token), completion);
        pending_children_.push_back(task);
        return {};
    }

    // 仅借用 waiter。await_suspend 调用 defer_wait 后必须挂起。
    template <typename Waiter>
    void defer_wait(Waiter &waiter) noexcept {
        NEXIO_ASSERT(pending_children_.empty() && !pending_wait_.commit,
                     "only one wait per suspension");
        auto commit = [](TaskPromiseBase &task, void *context) noexcept {
            auto &node = *static_cast<Waiter *>(context);
            static_assert(noexcept(node.commit_wait(task)));
            node.commit_wait(task);
        };
        pending_wait_ = {commit, std::addressof(waiter)};
    }

    void wake(TaskPromiseBase &task) noexcept {
        mark_ready(task);
        schedule_next(task);
    }

    void begin_wait() noexcept {
        coordinator_.begin_wait();
    }

    // 与 begin_wait 配对。先让其他 Worker 能窃取任务，再扣减等待数。
    void wake_waiter(TaskPromiseBase &task) noexcept {
        mark_ready(task);
        enqueue(task);
        coordinator_.finish_waits(1);
    }

    void wake_waiters(TaskList &ready) noexcept {
        const auto count = ready.size();
        if (count == 1) {
            wake_waiter(*ready.pop_front());
        } else if (count > 1) {
            wake_batch(ready);
            coordinator_.finish_waits(count);
        }
    }

    void wake_batch(TaskList &ready) noexcept {
        if (ready.empty()) {
            return;
        }
        auto &global = coordinator_.global();
        while (auto *task = ready.pop_front()) {
            mark_ready(*task);
            local_.push(*task, global);
        }
        notify_batch();
    }

    [[nodiscard]] util::Expected<> run_ready(WorkerContext &context) {
        for (std::size_t remaining = budget; remaining > 0; --remaining) {
            auto *task = next_task(context.idle_);
            if (!task) {
                return {};
            }
            context.idle_.finish_search();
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
        if (!coordinator_.global().empty() ||
            (has_peers() && local_.size() > local_reserve)) {
            coordinator_.notify_one();
        }
    }

    void notify_peers() noexcept {
        if (has_peers() || !coordinator_.global().empty()) {
            coordinator_.notify_one();
        }
    }

    void enqueue(TaskPromiseBase &task) noexcept {
        local_.push(task, coordinator_.global());
        notify_peers();
    }

    static void mark_ready(TaskPromiseBase &task) noexcept {
        NEXIO_ASSERT(task.state == TaskState::Waiting,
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
        NEXIO_ASSERT(frame && !frame->started() && completion.complete,
                     "invalid task submission");
        frame->token = std::move(token);
        frame->completion = completion;
        return *frame.release();
    }

    TaskPromiseBase *pop_ready(bool check_global) noexcept {
        auto &global = coordinator_.global();
        if (check_global && has_local_ready()) {
            if (auto *task = global.pop_front()) {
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
        if (auto *task = local_.pop(global)) {
            return task;
        }
        // 让出优先级时，本地队列可能已被其他线程取空。
        return std::exchange(run_next_, nullptr);
    }

    TaskPromiseBase *next_task(Idle::WorkerState &idle) noexcept {
        const bool check_global = global_tick_ + 1 == global_queue_interval;
        auto *task = pop_ready(check_global);
        if (!task) {
            task = coordinator_.try_steal(idle, local_);
        }
        if (task) {
            global_tick_ = check_global ? 0 : global_tick_ + 1;
        }
        return task;
    }

    struct DeferredWait {
        void (*commit)(TaskPromiseBase &, void *) noexcept;
        void *context;
    };

    void publish_pending(TaskPromiseBase &task) noexcept {
        if (pending_children_.size() == 1) {
            schedule_next(*pending_children_.pop_front());
        } else if (!pending_children_.empty()) {
            auto &global = coordinator_.global();
            while (auto *child = pending_children_.pop_front()) {
                local_.push(*child, global);
            }
            notify_peers();
        } else if (pending_wait_.commit) {
            const auto [commit, context] = std::exchange(pending_wait_, {});
            commit(task, context);
        }
    }

    util::Expected<> run_task(TaskPromiseBase &task) {
        // 已启动或需构造裸返回值的任务需进入协程体处理取消。
        if (task.started() || !task.skip_on_stop ||
            !task.token.stop_requested()) {
            task.state = TaskState::Running;
            task.handle.resume();
            if (!task.handle.done() &&
                task.state != TaskState::ShortCircuited) {
                task.state = TaskState::Waiting;
                // 发布子任务或等待节点后，其他线程可能立即销毁当前帧。
                publish_pending(task);
                return {};
            }
        }

        NEXIO_ASSERT(pending_children_.empty() && !pending_wait_.commit,
                     "deferred work requires suspension");
        const auto [complete, context] = task.completion;
        return complete(task, context);
    }

    TaskList pending_children_;
    DeferredWait pending_wait_{};
    TaskPromiseBase *run_next_{nullptr};
    LocalQueue local_;
    Coordinator &coordinator_;
    std::size_t global_tick_{0};
    std::size_t run_next_streak_{0};
};
} // namespace nexio::async::detail
