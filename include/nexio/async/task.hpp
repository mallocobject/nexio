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
    std::optional<T> value_;

    template <typename U = T>
        requires std::is_constructible_v<T, U>
    void return_value(U &&value) {
        value_.emplace(std::forward<U>(value));
    }

    T &result() noexcept {
        NEXIO_ASSERT(value_.has_value(), "task completed without a result");
        return *value_;
    }
};

template <>
struct TaskReturn<void> {
    void return_void() const noexcept {
    }
};

template <typename T>
struct TaskAwaiterStorage {
    std::optional<T> result_;
};

template <>
struct TaskAwaiterStorage<void> {};

template <typename T>
struct TaskPromise final : TaskPromiseBase, TaskReturn<T> {
    TaskPromise() = default;

    auto get_return_object() noexcept -> Task<T> {
        handle = std::coroutine_handle<TaskPromise>::from_promise(*this);
        return Task<T>{*this};
    }

    template <typename Awaitable>
    decltype(auto) await_transform(Awaitable &&awaitable) noexcept {
        if constexpr (is_expected_result<std::remove_cvref_t<Awaitable>>) {
            // 编译期断言
            static_assert(is_expected_result<T>,
                          "co_await/co_awaits on util::Expected requires "
                          "Task<util::Expected<...>>");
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
            if constexpr (is_expected_result<T>) {
                promise.value_.emplace(util::Unexpected{result.error()});
            }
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
    using result_type = T;

    Task() = default;

    auto operator co_await() && noexcept {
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
        if constexpr (detail::is_expected_result<T>) {
            const auto &result = static_cast<promise_type &>(base).result();
            if (!result && result.error() !=
                               util::make_error_code(util::Error::Cancelled)) {
                return util::Unexpected{result.error()};
            }
        }
        return {};
    }

    struct TaskAwaiter : detail::TaskAwaiterStorage<T> {
        explicit TaskAwaiter(detail::CoroutineFrame frame) noexcept
            : frame_(std::move(frame)) {
            NEXIO_ASSERT(static_cast<bool>(frame_),
                         "cannot co_await an empty task");
        }

        bool await_ready() const noexcept {
            return false;
        }

        template <typename P>
        void await_suspend(std::coroutine_handle<P> caller) noexcept {
            parent_ = &caller.promise();
            if constexpr (!detail::is_expected_result<T>) {
                frame_->skip_on_stop = false;
            }
            auto &scheduler = detail::current_scheduler();
            const auto submitted = scheduler.defer_child(
                std::move(frame_), parent_->token, {complete, this});
            NEXIO_ASSERT(submitted.has_value(), "unexpected empty child frame");
        }

        T await_resume() {
            if (exception_) [[unlikely]] {
                std::rethrow_exception(exception_);
            }
            if constexpr (!std::is_void_v<T>) {
                NEXIO_ASSERT(this->result_.has_value(),
                             "task resumed without a result");
                return std::move(*this->result_);
            }
        }

      private:
        static util::Expected<> complete(detail::TaskPromiseBase &base,
                                         void *context) noexcept {
            auto &awaiter = *static_cast<TaskAwaiter *>(context);
            auto &promise = static_cast<promise_type &>(base);
            if (!promise.started()) {
                if constexpr (detail::is_expected_result<T>) {
                    awaiter.result_.emplace(util::Unexpected{
                        util::make_error_code(util::Error::Cancelled)});
                } else {
                    NEXIO_ASSERT(
                        false, "infallible awaited task skipped before start");
                }
            } else if (promise.exception) [[unlikely]] {
                awaiter.exception_ = std::move(promise.exception);
            } else if constexpr (!std::is_void_v<T>) {
                awaiter.result_.emplace(std::move(promise.result()));
            }

            promise.handle.destroy();
            detail::current_scheduler().wake(*awaiter.parent_);
            return {};
        }

        detail::CoroutineFrame frame_;
        detail::TaskPromiseBase *parent_{nullptr};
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
