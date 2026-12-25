#pragma once

#include "nexio/async/loop.hpp"
#include "nexio/async/task_context.hpp"
#include "nexio/util/expected.hpp"
#include "nexio/util/logger.hpp"
#include <coroutine>
#include <exception>
#include <optional>
#include <stop_token>
#include <type_traits>
#include <utility>

#define co_awaits co_await co_await

namespace nexio::async {
template <detail::TaskValue T = void>
class Task;

template <typename T>
[[nodiscard]] util::Expected<> spawn(Task<T> task, std::stop_token token = {});

[[nodiscard]] constexpr detail::CurrentStopToken current_stop_token() noexcept {
    return {};
}

namespace detail {
template <typename... Ts>
class WhenAnyAwaiter;

template <typename T>
struct TaskReturn {
    std::optional<TaskResult<T>> value_;

    template <typename U = TaskResult<T>>
        requires std::is_constructible_v<TaskResult<T>, U>
    void return_value(U &&value) {
        value_.emplace(std::forward<U>(value));
    }
};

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
        NEXIO_ASSERT(this->value_.has_value(),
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
            NEXIO_ASSERT(promise.state == TaskState::Running,
                         "only a running task can short circuit");
            promise.state = TaskState::ShortCircuited;
        }

        decltype(auto) await_resume() const noexcept {
            return *std::forward<Result>(result);
        }
    };
};

} // namespace detail

template <detail::TaskValue T>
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
    friend class Runtime;
    friend util::Expected<> spawn<T>(Task<T>, std::stop_token);
    template <typename... Ts>
    friend class detail::WhenAnyAwaiter;

    explicit Task(promise_type &promise) noexcept : frame_(&promise) {
    }

    static util::Expected<> complete_detached(detail::TaskPromiseBase &base,
                                              void *) noexcept {
        return finish_root(base, nullptr);
    }

    static util::Expected<>
    finish_root(detail::TaskPromiseBase &base,
                std::exception_ptr *entry_exception) noexcept {
        detail::CoroutineFrame frame{&base};
        if (!base.started()) {
            return {};
        }
        if (base.exception) [[unlikely]] {
            if (!entry_exception) {
                std::terminate();
            }
            *entry_exception = std::move(base.exception);
            return {};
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
            auto &scheduler = detail::current_scheduler();
            const auto submitted = scheduler.defer_child(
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
            NEXIO_ASSERT(result_.has_value(), "task resumed without a result");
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
            } else if (promise.exception) [[unlikely]] {
                awaiter.exception_ = std::move(promise.exception);
            } else {
                awaiter.result_.emplace(std::move(promise.result()));
            }

            promise.handle.destroy();
            detail::current_scheduler().wake(*awaiter.parent_);
            return {};
        }

        detail::CoroutineFrame frame_;
        detail::TaskPromiseBase *parent_{nullptr};
        std::optional<result_type> result_;
        std::exception_ptr exception_;
    };

    detail::CoroutineFrame frame_;
};

template <typename T>
util::Expected<> spawn(Task<T> task, std::stop_token token) {
    if (!task.frame_) [[unlikely]] {
        return util::Unexpected{util::make_error_code(util::Error::EmptyTask)};
    }
    detail::current_scheduler().submit(std::move(task.frame_),
                                       std::move(token),
                                       {Task<T>::complete_detached, nullptr});
    return {};
}
} // namespace nexio::async
