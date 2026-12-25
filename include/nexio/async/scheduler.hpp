#pragma once

#include "nexio/async/coordinator.hpp"
#include "nexio/async/local_queue.hpp"
#include "nexio/async/task_list.hpp"
#include "nexio/async/waker.hpp"
#include "nexio/util/expected.hpp"
#include "nexio/util/logger.hpp"
#include "nexio/util/noncopyable.hpp"
#include <cstddef>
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
            : session_(scheduler.coordinator_, scheduler.local_) {
            // Loop 启动前提交的普通任务现在可以被窃取。
            scheduler.notify_batch();
        }

        [[nodiscard]] Coordinator::WorkerSession &session() noexcept {
            return session_;
        }

      private:
        Coordinator::WorkerSession session_;
    };

    explicit Scheduler(
        Coordinator &coordinator = Coordinator::shared()) noexcept
        : coordinator_(coordinator) {
    }

    [[nodiscard]] WorkerContext register_worker() {
        return WorkerContext{*this};
    }

    [[nodiscard]] ParkGuard park(WorkerContext &context, Waker waker) noexcept {
        return coordinator_.park(context.session(), waker);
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
        auto &global = coordinator_.global();
        while (auto *task = ready.pop_front()) {
            mark_ready(*task);
            local_.push(*task, global);
        }
        notify_batch();
    }

    [[nodiscard]] util::Expected<> run_ready(WorkerContext &context) {
        auto &session = context.session();
        for (std::size_t remaining = budget; remaining > 0; --remaining) {
            auto *task = next_task(session);
            if (!task) {
                return {};
            }
            session.finish_search();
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

    TaskPromiseBase *next_task(Coordinator::WorkerSession &session) noexcept {
        const bool check_global = global_tick_ + 1 == global_queue_interval;
        auto *task = pop_ready(check_global);
        if (!task) {
            task = coordinator_.try_steal(session, local_);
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
            auto &global = coordinator_.global();
            while (auto *child = pending_.pop_front()) {
                local_.push(*child, global);
            }
            notify_peers();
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
                // 发布后其他线程可能立即销毁父帧。
                publish_pending();
                return {};
            }
        }

        NEXIO_ASSERT(pending_.empty(), "deferred children require suspension");
        const auto [complete, context] = task.completion;
        return complete(task, context);
    }

    TaskList pending_;
    TaskPromiseBase *run_next_{nullptr};
    LocalQueue local_;
    Coordinator &coordinator_;
    std::size_t global_tick_{0};
    std::size_t run_next_streak_{0};
};
} // namespace nexio::async::detail
