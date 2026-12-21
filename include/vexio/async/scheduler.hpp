#pragma once

#include "vexio/async/task_context.hpp"
#include "vexio/util/logger.hpp"
#include "vexio/util/noncopyable.hpp"
#include <stop_token>
#include <utility>

namespace vexio::async::detail {
// 活跃链表拥有所有已提交的帧，就绪队列只借用其中可运行的任务。
class Scheduler : util::noncopyable {
  public:
    ~Scheduler() {
        clear();
    }

    bool empty() const noexcept {
        return active_ == nullptr;
    }

    bool has_ready() const noexcept {
        return ready_head_ != nullptr;
    }

    void submit(CoroutineFrame frame,
                std::stop_token token,
                TaskCompletion completion) noexcept {
        auto &task = *frame;
        VEXIO_ASSERT(!task.started() && completion.complete,
                     "invalid task submission");
        task.token = std::move(token);
        task.completion = completion;
        task.next_active = active_;
        if (active_) {
            active_->prev_active = &task;
        }
        active_ = frame.release();
        enqueue(task);
    }

    void wake(TaskPromiseBase &task) noexcept {
        VEXIO_ASSERT(task.state == TaskState::Waiting,
                     "waking an inactive task");
        task.state = TaskState::Ready;
        enqueue(task);
    }

    util::Expected<> run_ready() {
        // 本轮新增的任务留到下一次 I/O 轮询后再执行。
        const auto *last = ready_tail_;
        while (ready_head_) {
            auto &task = dequeue();
            // run_task 可能销毁本轮最后一个协程帧。
            const bool end_of_batch = &task == last;
            auto result = run_task(task);
            if (!result || end_of_batch) {
                return result;
            }
        }
        return {};
    }

    void clear() noexcept {
        // 逆提交顺序释放，保证子任务先于父帧中的等待对象销毁。
        ready_head_ = ready_tail_ = nullptr;
        while (active_) {
            auto &task = *active_;
            unlink(task);
            task.handle.destroy();
        }
    }

  private:
    void enqueue(TaskPromiseBase &task) noexcept {
        if (ready_tail_) {
            ready_tail_->next_ready = &task;
        } else {
            ready_head_ = &task;
        }
        ready_tail_ = &task;
    }

    TaskPromiseBase &dequeue() noexcept {
        auto &task = *ready_head_;
        ready_head_ = std::exchange(task.next_ready, nullptr);
        if (!ready_head_) {
            ready_tail_ = nullptr;
        }
        return task;
    }

    void unlink(TaskPromiseBase &task) noexcept {
        if (task.prev_active) {
            task.prev_active->next_active = task.next_active;
        } else {
            active_ = task.next_active;
        }
        if (task.next_active) {
            task.next_active->prev_active = task.prev_active;
        }
    }

    util::Expected<> run_task(TaskPromiseBase &task) {
        // 未启动的任务可直接取消。已启动的任务需要恢复以处理等待结果。
        if (task.started() || !task.token.stop_requested()) {
            task.state = TaskState::Running;
            task.handle.resume();
            if (!task.handle.done() &&
                task.state != TaskState::ShortCircuited) {
                task.state = TaskState::Waiting;
                return {};
            }
        }

        unlink(task);
        const auto completion = task.completion;
        return completion.complete(task, completion.context);
    }

    TaskPromiseBase *active_{nullptr};
    TaskPromiseBase *ready_head_{nullptr};
    TaskPromiseBase *ready_tail_{nullptr};
};
} // namespace vexio::async::detail
