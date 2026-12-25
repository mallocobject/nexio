#pragma once

#include "nexio/async/awaitable.hpp"
#include "nexio/async/task.hpp"
#include "nexio/util/expected.hpp"
#include <atomic>
#include <coroutine>
#include <cstddef>
#include <exception>
#include <optional>
#include <stop_token>
#include <tuple>
#include <type_traits>
#include <utility>
#include <variant>

namespace nexio::async {
namespace detail {
template <typename A>
concept WhenAnyInput =
    TaskValue<AwaitValue<A>> && Awaitable<A, TaskPromise<AwaitValue<A>>>;

template <typename T>
Task<T> as_task(Task<T> task) {
    return task;
}

template <WhenAnyInput A>
auto as_task(A awaitable) -> Task<AwaitValue<A>> {
    co_return co_await std::move(awaitable);
}

template <typename T>
struct UnwrapExpected {
    using type = T;
};

template <typename T>
struct UnwrapExpected<util::Expected<T>> {
    using type = T;
};

template <typename T>
using WhenAnyValue = typename UnwrapExpected<T>::type;

template <typename T>
using WhenAnyAlternative = std::conditional_t<std::is_void_v<WhenAnyValue<T>>,
                                              std::monostate,
                                              WhenAnyValue<T>>;

template <typename... Ts>
using WhenAnyResult = util::Expected<std::variant<WhenAnyAlternative<Ts>...>>;

template <typename... Ts>
class WhenAnyAwaiter {
    using Tasks = std::tuple<Task<Ts>...>;
    using Result = WhenAnyResult<Ts...>;

    struct ScopeStopCallback {
        WhenAnyAwaiter &scope;

        void operator()() const noexcept {
            if (scope.try_claim()) {
                scope.stop_source_.request_stop();
            }
        }
    };

  public:
    explicit WhenAnyAwaiter(Tasks &&tasks) : tasks_(std::move(tasks)) {
    }

    bool await_ready() const noexcept {
        return false;
    }

    template <typename Promise>
    bool await_suspend(std::coroutine_handle<Promise> caller) noexcept {
        parent_ = &caller.promise();
        if (parent_->token.stop_requested()) {
            return false;
        }
        if (parent_->token.stop_possible()) {
            upstream_stop_.emplace(parent_->token, ScopeStopCallback{*this});
        }

        return defer_children(std::index_sequence_for<Ts...>{});
    }

    Result await_resume() {
        if (exception_) [[unlikely]] {
            std::rethrow_exception(exception_);
        }
        if (!result_) {
            return util::Unexpected{
                util::make_error_code(util::Error::Cancelled)};
        }
        return std::move(*result_);
    }

  private:
    bool try_claim() noexcept {
        return !claimed_.test_and_set(std::memory_order_relaxed);
    }

    template <std::size_t... Is>
    bool defer_children(std::index_sequence<Is...>) noexcept {
        auto &scheduler = current_scheduler();
        if ((defer_branch<Is>(scheduler) && ...)) {
            return true;
        }
        stop_source_.request_stop();
        return remaining_.load(std::memory_order_relaxed) != 0;
    }

    template <std::size_t I>
    bool defer_branch(Scheduler &scheduler) noexcept {
        auto &task = std::get<I>(tasks_);
        const auto submitted = scheduler.defer_child(std::move(task.frame_),
                                                     stop_source_.get_token(),
                                                     {complete<I>, this});
        if (!submitted) [[unlikely]] {
            // 尚未发布，只有前 I 个分支会完成。
            remaining_.store(I, std::memory_order_relaxed);
            if (try_claim()) {
                result_.emplace(util::Unexpected{submitted.error()});
            }
            return false;
        }
        return true;
    }

    template <std::size_t I>
    static util::Expected<> complete(TaskPromiseBase &base,
                                     void *context) noexcept {
        auto &scope = *static_cast<WhenAnyAwaiter *>(context);
        const bool won = base.started() && scope.try_claim();
        if (won) {
            scope.template save_result<I>(base);
        }

        // 先释放赢家持有的资源，再取消其他分支。
        base.handle.destroy();
        if (won) {
            scope.stop_source_.request_stop();
        }
        // 递减后只有最后一个分支能继续访问 scope。
        if (scope.remaining_.fetch_sub(1, std::memory_order_acq_rel) == 1) {
            current_scheduler().wake(*scope.parent_);
        }
        return {};
    }

    template <std::size_t I>
    void save_result(TaskPromiseBase &base) noexcept {
        if (base.exception) [[unlikely]] {
            exception_ = std::move(base.exception);
            return;
        }
        using T = std::tuple_element_t<I, std::tuple<Ts...>>;
        if constexpr (std::is_void_v<T>) {
            result_.emplace(std::in_place, std::in_place_index<I>);
        } else if constexpr (is_expected_result<T>) {
            auto &result = static_cast<TaskPromise<T> &>(base).result();
            if (!result) {
                result_.emplace(util::Unexpected{result.error()});
            } else if constexpr (std::is_void_v<WhenAnyValue<T>>) {
                result_.emplace(std::in_place, std::in_place_index<I>);
            } else {
                result_.emplace(
                    std::in_place, std::in_place_index<I>, std::move(*result));
            }
        } else {
            auto &result = static_cast<TaskPromise<T> &>(base).result();
            result_.emplace(
                std::in_place, std::in_place_index<I>, std::move(result));
        }
    }

    Tasks tasks_;
    std::stop_source stop_source_;
    TaskPromiseBase *parent_{nullptr};
    std::atomic_flag claimed_{};
    std::atomic<std::size_t> remaining_{sizeof...(Ts)};
    std::optional<Result> result_;
    std::exception_ptr exception_;
    // 最后声明，确保优先注销回调。
    std::optional<std::stop_callback<ScopeStopCallback>> upstream_stop_;
};

// 分支可移动，回调引用的 Awaiter 地址必须固定。
template <typename... Ts>
struct [[nodiscard]] WhenAnyAwaitable {
    std::tuple<Task<Ts>...> tasks;

    auto operator co_await() && {
        return WhenAnyAwaiter<Ts...>{std::move(tasks)};
    }
};
} // namespace detail

template <typename... Ts>
    requires(sizeof...(Ts) > 0)
auto when_any(Task<Ts>... tasks) {
    return detail::WhenAnyAwaitable<Ts...>{{std::move(tasks)...}};
}

template <detail::WhenAnyInput... As>
    requires(sizeof...(As) > 0)
auto when_any(As... args) {
    return async::when_any(detail::as_task(std::move(args))...);
}
} // namespace nexio::async
