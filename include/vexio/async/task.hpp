#pragma once

#include "vexio/async/loop.hpp"
#include "vexio/async/task_context.hpp"
#include "vexio/util/expected.hpp"
#include "vexio/util/logger.hpp"
#include <coroutine>
#include <exception>
#include <optional>
#include <stop_token>
#include <type_traits>
#include <utility>

#define co_awaits co_await co_await

namespace vexio::async {
template <typename T>
class Task;

template <typename T>
[[nodiscard]] util::Expected<>
spawn(Loop &loop, Task<T> task, std::stop_token token = {});

namespace detail {
template <typename T>
inline constexpr bool is_expected_result = false;

template <typename T>
inline constexpr bool is_expected_result<util::Expected<T>> = true;

// Task<T> 和 Task<Expected<T>> 共享同一种等待结果。
template <typename T>
using TaskResult =
    std::conditional_t<is_expected_result<T>, T, util::Expected<T>>;

template <typename T>
struct TaskReturn {
    std::optional<TaskResult<T>> value_;

    template <typename U = TaskResult<T>>
        requires std::is_constructible_v<TaskResult<T>, U>
    void return_value(U &&value) {
        value_.emplace(std::forward<U>(value));
    }
};

// 同一个 promise 不能同时提供 return_void 和 return_value。
template <>
struct TaskReturn<void> {
    std::optional<util::Expected<>> value_;

    void return_void() noexcept {
        value_.emplace();
    }
};

template <typename T>
struct TaskPromise final : TaskPromiseBase, TaskReturn<T> {
    TaskPromise() = default;

    auto get_return_object() noexcept -> Task<T> {
        handle = std::coroutine_handle<TaskPromise>::from_promise(*this);
        return Task<T>{*this};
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
            // 短路后由调度器直接完成任务，协程不会再次恢复。
            VEXIO_ASSERT(promise.state == TaskState::Running,
                         "only a running task can short circuit");
            promise.state = TaskState::ShortCircuited;
        }

        decltype(auto) await_resume() const noexcept {
            return *std::forward<Result>(result);
        }
    };
};

} // namespace detail

template <typename T = void>
class [[nodiscard]] Task {
  public:
    using promise_type = detail::TaskPromise<T>;
    using result_type = detail::TaskResult<T>;

    Task() = default;

    auto operator co_await() && {
        return TaskAwaiter{std::move(frame_)};
    }

  private:
    friend promise_type;
    friend util::Expected<> spawn<T>(Loop &, Task<T>, std::stop_token);
    template <typename... Ts>
    friend class detail::WhenAnyAwaiter;

    explicit Task(promise_type &promise) noexcept : frame_(&promise) {
    }

    util::Expected<> submit(Loop &loop,
                            std::stop_token token,
                            detail::TaskCompletion completion) && noexcept {
        return loop.submit(std::move(frame_), std::move(token), completion);
    }

    static util::Expected<> complete_detached(detail::TaskPromiseBase &base,
                                              void *) noexcept {
        detail::CoroutineFrame frame{&base};
        if (!base.started()) {
            return {};
        }
        if (base.exception_) [[unlikely]] {
            std::terminate();
        }
        const auto &result = static_cast<promise_type &>(base).result();
        if (!result &&
            result.error() != util::make_error_code(util::Error::Cancelled)) {
            return util::Unexpected{result.error()};
        }
        return {};
    }

    struct TaskAwaiter {
        explicit TaskAwaiter(detail::CoroutineFrame frame) noexcept
            : frame_(std::move(frame)) {
        }

        bool await_ready() const noexcept {
            return false;
        }

        template <typename P>
        bool await_suspend(std::coroutine_handle<P> caller) noexcept {
            parent_ = &caller.promise();
            const auto submitted = Loop::current().submit(
                std::move(frame_), parent_->token, {complete, this});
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
        static util::Expected<> complete(detail::TaskPromiseBase &base,
                                         void *context) noexcept {
            auto &awaiter = *static_cast<TaskAwaiter *>(context);
            auto &promise = static_cast<promise_type &>(base);
            if (!promise.started()) {
                awaiter.result_.emplace(util::Unexpected{
                    util::make_error_code(util::Error::Cancelled)});
            } else if (promise.exception_) [[unlikely]] {
                awaiter.exception_ = std::move(promise.exception_);
            } else {
                awaiter.result_.emplace(std::move(promise.result()));
            }

            promise.handle.destroy();
            Loop::current().scheduler_.wake(*awaiter.parent_);
            return {};
        }

        detail::CoroutineFrame frame_;
        detail::TaskPromiseBase *parent_{nullptr};
        std::optional<result_type> result_;
        std::exception_ptr exception_;
    };

    detail::CoroutineFrame frame_;
};

// 独立任务的取消视为正常结束，其他错误交给 Loop，未捕获的应用异常终止进程。
template <typename T>
util::Expected<> spawn(Loop &loop, Task<T> task, std::stop_token token) {
    return std::move(task).submit(
        loop, std::move(token), {Task<T>::complete_detached, nullptr});
}
} // namespace vexio::async
