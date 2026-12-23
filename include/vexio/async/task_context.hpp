#pragma once

#include "vexio/util/expected.hpp"
#include <coroutine>
#include <cstdint>
#include <exception>
#include <memory>
#include <stop_token>
#include <type_traits>

namespace vexio::async::detail {
template <typename T>
inline constexpr bool is_expected_result = false;

template <typename T>
inline constexpr bool is_expected_result<util::Expected<T>> = true;

template <typename T>
using TaskResult =
    std::conditional_t<is_expected_result<T>, T, util::Expected<T>>;

// complete 移动整个结果，when_any 还会单独移动成功值。
template <typename T>
concept NothrowValue =
    std::is_same_v<T, void> ||
    (std::is_object_v<T> && std::is_nothrow_move_constructible_v<T>);

template <typename T>
concept TaskValue = NothrowValue<T> && (!is_expected_result<T> ||
                                        NothrowValue<typename T::value_type>);

struct TaskPromiseBase;

// complete 接管并销毁协程帧。
struct TaskCompletion {
    using CompleteFn = util::Expected<> (*)(TaskPromiseBase &, void *) noexcept;

    CompleteFn complete;
    void *context;
};

enum class TaskState : std::uint8_t {
    Initial,
    Ready,
    Running,
    Waiting,
    ShortCircuited
};

struct TaskPromiseBase {
    std::coroutine_handle<> handle;
    std::stop_token token;
    TaskCompletion completion{};
    std::exception_ptr exception;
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
        exception = std::current_exception();
    }

  private:
    friend class TaskList;

    TaskPromiseBase *next_ready_{nullptr};
};

struct CurrentStopToken {
    bool await_ready() const noexcept {
        return false;
    }

    template <typename P>
    bool await_suspend(std::coroutine_handle<P> handle) noexcept {
        token_ = handle.promise().token;
        return false;
    }

    std::stop_token await_resume() const noexcept {
        return token_;
    }

  private:
    std::stop_token token_;
};

struct CoroutineFrameDeleter {
    void operator()(TaskPromiseBase *promise) const noexcept {
        promise->handle.destroy();
    }
};

using CoroutineFrame = std::unique_ptr<TaskPromiseBase, CoroutineFrameDeleter>;
} // namespace vexio::async::detail
