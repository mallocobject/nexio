#pragma once

#include "vexio/async/awaitable.hpp"
#include "vexio/async/task.hpp"
#include "vexio/util/expected.hpp"
#include <coroutine>
#include <cstddef>
#include <exception>
#include <optional>
#include <stop_token>
#include <tuple>
#include <type_traits>
#include <utility>
#include <variant>

namespace vexio::async {
namespace detail {
template <typename A>
concept WhenAnyInput = Awaitable<A, TaskPromise<AwaitValue<A>>>;

template <typename T>
Task<T> as_task(Task<T> task) {
    return task;
}

template <WhenAnyInput A>
auto as_task(A awaitable) -> Task<AwaitValue<A>> {
    co_return co_await std::move(awaitable);
}

template <typename T>
using WhenAnyValue = typename Task<T>::result_type::value_type;

template <typename T>
using WhenAnyAlternative = std::conditional_t<std::is_void_v<WhenAnyValue<T>>,
                                              std::monostate,
                                              WhenAnyValue<T>>;
} // namespace detail

template <typename... Ts>
using WhenAnyResult =
    util::Expected<std::variant<detail::WhenAnyAlternative<Ts>...>>;

namespace detail {
template <typename... Ts>
class WhenAnyAwaiter {
    using Tasks = std::tuple<Task<Ts>...>;
    using Result = WhenAnyResult<Ts...>;

    struct ScopeStopCallback {
        std::stop_source source;

        void operator()() noexcept {
            source.request_stop();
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
            upstream_stop_.emplace(parent_->token,
                                   ScopeStopCallback{stop_source_});
        }

        submit_children(std::index_sequence_for<Ts...>{});
        return remaining_ != 0;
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
    template <std::size_t... Is>
    void submit_children(std::index_sequence<Is...>) noexcept {
        auto &loop = Loop::current();
        // 首次失败时停止提交，已提交的分支仍需逐个完成清理。
        if (!(submit_child<Is>(loop) && ...)) {
            stop_source_.request_stop();
        }
    }

    template <std::size_t I>
    bool submit_child(Loop &loop) noexcept {
        auto &task = std::get<I>(tasks_);
        const auto submitted = std::move(task).submit(
            loop, stop_source_.get_token(), {complete<I>, this});
        if (!submitted) [[unlikely]] {
            result_.emplace(util::Unexpected{submitted.error()});
            return false;
        }
        ++remaining_;
        return true;
    }

    template <std::size_t I>
    static util::Expected<> complete(TaskPromiseBase &base,
                                     void *context) noexcept {
        auto &scope = *static_cast<WhenAnyAwaiter *>(context);
        const bool won = base.started() && !scope.stop_source_.stop_requested();
        if (won) {
            using Branch = std::tuple_element_t<I, Tasks>;
            auto &promise = static_cast<typename Branch::promise_type &>(base);
            scope.template save_result<I>(promise);
        }

        // 胜者先释放帧中的资源，再取消其他分支。最后一个分支销毁后才能唤醒父任务。
        base.handle.destroy();
        if (won) {
            scope.stop_source_.request_stop();
        }
        if (--scope.remaining_ == 0) {
            Loop::current().scheduler_.wake(*scope.parent_);
        }
        return {};
    }

    template <std::size_t I, typename T>
    void save_result(TaskPromise<T> &promise) noexcept {
        if (promise.exception_) [[unlikely]] {
            exception_ = std::move(promise.exception_);
            return;
        }
        auto &result = promise.result();
        if (!result) {
            result_.emplace(util::Unexpected{result.error()});
        } else if constexpr (std::is_void_v<WhenAnyValue<T>>) {
            result_.emplace(std::in_place, std::in_place_index<I>);
        } else {
            result_.emplace(
                std::in_place, std::in_place_index<I>, std::move(*result));
        }
    }

    Tasks tasks_;
    std::stop_source stop_source_;
    std::optional<std::stop_callback<ScopeStopCallback>> upstream_stop_;
    TaskPromiseBase *parent_{nullptr};
    std::size_t remaining_{0};
    std::optional<Result> result_;
    std::exception_ptr exception_;
};

// 等待前只移动分支。提交后回调持有 Awaiter 的地址，等待状态必须留在原处。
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
} // namespace vexio::async
