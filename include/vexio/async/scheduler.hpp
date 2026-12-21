#pragma once

#include "vexio/async/ready_queue.hpp"
#include "vexio/async/task_context.hpp"
#include "vexio/util/logger.hpp"
#include "vexio/util/noncopyable.hpp"
#include <cstddef>
#include <stop_token>
#include <utility>

namespace vexio::async::detail {
// 活跃链表拥有所有已提交的帧，就绪队列只借用其中可运行的任务。
class Scheduler : util::noncopyable {
  public:
    static constexpr std::size_t budget = 256;
    static constexpr std::size_t global_queue_interval = 2;
    static_assert(global_queue_interval > 1);

    ~Scheduler() {
        clear();
    }

    bool empty() const noexcept {
        return active_ == nullptr;
    }

    bool has_ready() const noexcept {
        return !local_.empty() || !global_.empty();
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
        local_.push(task, global_);
    }

    void wake(TaskPromiseBase &task) noexcept {
        VEXIO_ASSERT(task.state == TaskState::Waiting,
                     "waking an inactive task");
        task.state = TaskState::Ready;
        local_.push(task, global_);
    }

    util::Expected<> run_ready() {
        // 新提交和唤醒的任务可在本轮执行，预算耗尽后交回 Reactor 轮询。
        for (std::size_t i = 0; i < budget && has_ready(); ++i) {
            if (auto result = run_task(next_task()); !result) [[unlikely]] {
                return result;
            }
        }
        return {};
    }

    void clear() noexcept {
        // 逆提交顺序释放，保证子任务先于父帧中的等待对象销毁。
        local_.clear();
        global_.clear();
        tick_ = 0;
        while (active_) {
            auto &task = *active_;
            unlink(task);
            task.handle.destroy();
        }
    }

  private:
    TaskPromiseBase &next_task() noexcept {
        // 跨轮次计数。本地持续繁忙时也让全局队头获得执行机会。
        if (++tick_ == global_queue_interval) {
            tick_ = 0;
            if (!global_.empty()) {
                return global_.pop_front();
            }
        }
        return *local_.pop(global_);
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
    LocalQueue local_;
    GlobalQueue global_;
    std::size_t tick_{0};
};
} // namespace vexio::async::detail
