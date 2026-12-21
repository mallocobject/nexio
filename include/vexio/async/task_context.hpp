#pragma once

#include "vexio/util/expected.hpp"
#include <coroutine>
#include <cstdint>
#include <exception>
#include <memory>
#include <stop_token>

namespace vexio::async::detail {
struct TaskPromiseBase;

// 调度器摘下任务后交出帧的所有权。complete 须先取出结果，再销毁帧和通知等待方。
struct TaskCompletion {
    using CompleteFn = util::Expected<> (*)(TaskPromiseBase &, void *) noexcept;

    CompleteFn complete;
    void *context;
};

enum class TaskState : std::uint8_t {
    Initial, // 第一次恢复前，即使已入队也允许跳过协程体。
    Ready,
    Running,
    Waiting,
    ShortCircuited
};

struct TaskPromiseBase {
    std::coroutine_handle<> handle;
    std::stop_token token;
    TaskCompletion completion{};
    std::exception_ptr exception_;
    TaskState state{TaskState::Initial};

    bool started() const noexcept {
        return state != TaskState::Initial;
    }

    constexpr auto initial_suspend() const noexcept -> std::suspend_always {
        return {};
    }

    constexpr auto final_suspend() const noexcept -> std::suspend_always {
        return {};
    }

    void unhandled_exception() noexcept {
        exception_ = std::current_exception();
    }

  private:
    friend class Scheduler;
    friend class GlobalQueue;

    TaskPromiseBase *prev_active{nullptr};
    TaskPromiseBase *next_active{nullptr};
    TaskPromiseBase *next_global{nullptr};
};

struct CoroutineFrameDeleter {
    void operator()(TaskPromiseBase *promise) const noexcept {
        promise->handle.destroy();
    }
};

using CoroutineFrame = std::unique_ptr<TaskPromiseBase, CoroutineFrameDeleter>;
} // namespace vexio::async::detail
