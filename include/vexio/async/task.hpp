#pragma once

#include "vexio/async/loop.hpp"
#include "vexio/async/task_context.hpp"
#include "vexio/util/expected.hpp"
#include "vexio/util/logger.hpp"
#include "vexio/util/noncopyable.hpp"
#include <coroutine>
#include <exception>
#include <optional>
#include <stop_token>
#include <system_error>
#include <type_traits>
#include <utility>

#define co_awaits co_await co_await

namespace vexio::async {
template <typename T>
class Task;

namespace detail {
template <typename T>
util::Expected<TaskId> submit_task(Loop &loop,
                                   Task<T> &&task,
                                   std::stop_token token,
                                   TaskCompletion completion);

template <typename T>
inline constexpr bool is_expected_result = false;

template <typename T>
inline constexpr bool is_expected_result<util::Expected<T>> = true;

// Preserve existing Task<util::Expected<T>> signatures without nesting
// util::Expected.
template <typename T>
using TaskResult =
    std::conditional_t<is_expected_result<T>, T, util::Expected<T>>;

template <typename T>
struct TaskReturn {
    std::optional<TaskResult<T>> value_;

    template <typename U>
        requires std::is_constructible_v<TaskResult<T>, U>
    void return_value(U &&value) {
        value_.emplace(std::forward<U>(value));
    }
};

// C++ coroutine promises cannot provide both return_void and return_value.
template <>
struct TaskReturn<void> {
    std::optional<util::Expected<>> value_;

    void return_void() noexcept {
        value_.emplace();
    }
};

template <typename T>
struct TaskPromise final : TaskContext, TaskReturn<T> {
    std::exception_ptr exception_;

    auto get_return_object() noexcept -> Task<T>;

    constexpr auto initial_suspend() const noexcept -> std::suspend_always {
        return {};
    }

    constexpr auto final_suspend() const noexcept -> std::suspend_always {
        return {};
    }

    void unhandled_exception() noexcept {
        exception_ = std::current_exception();
    }

    TaskResult<T> &result() noexcept {
        VEXIO_ASSERT(this->value_.has_value(),
                     "task completed without a result");
        return *this->value_;
    }

    template <typename Awaitable>
    decltype(auto) await_transform(Awaitable &&awaitable) noexcept {
        if constexpr (is_expected_result<std::remove_cvref_t<Awaitable>>) {
            return ExpectedAwaiter<Awaitable>{
                std::forward<Awaitable>(awaitable)};
        } else {
            return std::forward<Awaitable>(awaitable);
        }
    }

  private:
    template <typename Result>
    struct ExpectedAwaiter {
        Result &&result;

        bool await_ready() const noexcept {
            return result.has_value();
        }

        void await_suspend(
            std::coroutine_handle<TaskPromise> caller) const noexcept {
            auto &promise = caller.promise();
            promise.value_.emplace(util::Unexpected{result.error()});
            // Loop collects the error and destroys the suspended frame.
            promise.loop->mark_short_circuited(promise.id);
        }

        decltype(auto) await_resume() const noexcept {
            return *std::forward<Result>(result);
        }
    };
};

} // namespace detail

template <typename T = void>
class [[nodiscard]] Task : util::noncopyable {
  public:
    using promise_type = detail::TaskPromise<T>;
    using result_type = detail::TaskResult<T>;

    Task() = default;
    ~Task() {
        if (handle_) {
            handle_.destroy();
        }
    }

    Task(Task &&other) noexcept
        : handle_(std::exchange(other.handle_, nullptr)) {
    }

    Task &operator=(Task &&other) noexcept {
        if (&other != this) {
            if (handle_) {
                handle_.destroy();
            }
            handle_ = std::exchange(other.handle_, nullptr);
        }

        return *this;
    }

    auto operator co_await() && {
        return TaskAwaiter{release()};
    }

  private:
    friend promise_type;
    friend util::Expected<TaskId> detail::submit_task<T>(
        Loop &, Task<T> &&, std::stop_token, detail::TaskCompletion);

    explicit Task(std::coroutine_handle<promise_type> handle)
        : handle_(handle) {
    }

    detail::CoroutineFrame release() noexcept {
        const auto handle = std::exchange(handle_, nullptr);
        return detail::CoroutineFrame{handle.address()};
    }

    static util::Expected<TaskId> submit(Loop &loop,
                                         detail::CoroutineFrame frame,
                                         std::stop_token token,
                                         detail::TaskCompletion completion) {
        if (!frame) [[unlikely]] {
            return util::Unexpected{
                util::make_error_code(util::Error::EmptyTask)};
        }
        auto handle =
            std::coroutine_handle<promise_type>::from_address(frame.get());
        return loop.submit(
            std::move(frame), handle.promise(), std::move(token), completion);
    }

    struct TaskAwaiter {
        explicit TaskAwaiter(detail::CoroutineFrame frame) noexcept
            : frame_(std::move(frame)) {
        }

        auto await_ready() const noexcept -> bool {
            return false;
        }

        template <typename P>
        bool await_suspend(std::coroutine_handle<P> caller) {
            auto &parent = caller.promise();
            const auto submitted = submit(
                *parent.loop,
                std::move(frame_),
                parent.token,
                detail::TaskCompletion{collect, this, parent.id, cancel});
            if (!submitted) [[unlikely]] {
                result_.emplace(util::Unexpected{submitted.error()});
                return false;
            }
            return true;
        }

        result_type await_resume() {
            if (exception_) [[unlikely]] {
                std::rethrow_exception(exception_);
            }
            VEXIO_ASSERT(result_.has_value(), "task resumed without a result");
            return std::move(*result_);
        }

      private:
        static void cancel(void *destination) noexcept {
            auto &awaiter = *static_cast<TaskAwaiter *>(destination);
            awaiter.result_.emplace(util::Unexpected{
                util::make_error_code(util::Error::Cancelled)});
        }

        static util::Expected<> collect(std::coroutine_handle<> frame,
                                        void *destination) noexcept {
            auto &awaiter = *static_cast<TaskAwaiter *>(destination);
            auto handle = std::coroutine_handle<promise_type>::from_address(
                frame.address());

            auto &promise = handle.promise();
            if (promise.exception_) [[unlikely]] {
                awaiter.exception_ = std::move(promise.exception_);
            } else {
                awaiter.result_.emplace(std::move(promise.result()));
            }

            return {};
        }

        detail::CoroutineFrame frame_;
        std::optional<result_type> result_;
        std::exception_ptr exception_;
    };

    std::coroutine_handle<promise_type> handle_{nullptr};
};

template <typename T>
util::Expected<TaskId> detail::submit_task(Loop &loop,
                                           Task<T> &&task,
                                           std::stop_token token,
                                           TaskCompletion completion) {
    return Task<T>::submit(loop, task.release(), std::move(token), completion);
}

// Detached tasks have no awaiting parent. Exceptions terminate the process,
// explicit errors reach the loop driver, and cancellation is normal completion.
template <typename T>
[[nodiscard]] util::Expected<TaskId>
spawn(Loop &loop, Task<T> task, std::stop_token token = {}) {
    using Promise = typename Task<T>::promise_type;
    const auto collect = [](std::coroutine_handle<> frame,
                            void *) noexcept -> util::Expected<> {
        const auto handle =
            std::coroutine_handle<Promise>::from_address(frame.address());
        auto &promise = handle.promise();
        if (promise.exception_) [[unlikely]] {
            std::terminate();
        }
        const auto &result = promise.result();
        if (!result &&
            result.error() != util::make_error_code(util::Error::Cancelled)) {
            return util::Unexpected{result.error()};
        }
        return {};
    };
    return detail::submit_task(loop,
                               std::move(task),
                               std::move(token),
                               detail::TaskCompletion{collect});
}

template <typename T>
inline auto detail::TaskPromise<T>::get_return_object() noexcept -> Task<T> {
    return Task<T>{std::coroutine_handle<TaskPromise>::from_promise(*this)};
}
} // namespace vexio::async
