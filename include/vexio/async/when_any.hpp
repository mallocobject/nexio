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
    using Result = WhenAnyResult<Ts...>;

    struct GroupStopCallback {
        std::stop_source source;

        void operator()() noexcept {
            source.request_stop();
        }
    };

  public:
    explicit WhenAnyAwaiter(std::tuple<Task<Ts>...> &&tasks)
        : tasks_(std::move(tasks)) {
    }

    bool await_ready() const noexcept {
        return false;
    }

    template <typename Promise>
    bool await_suspend(std::coroutine_handle<Promise> caller) noexcept {
        const auto &parent = caller.promise();
        parent_id_ = parent.id;
        if (parent.token.stop_requested()) {
            return false;
        }
        upstream_stop_.emplace(parent.token, GroupStopCallback{stop_source_});

        if (!submit_children(*parent.loop, std::index_sequence_for<Ts...>{})) {
            stop_source_.request_stop();
        }

        return remaining_ != 0;
    }

    Result await_resume() {
        // after_destroy resumes us only after every branch has been destroyed.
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
    bool submit_children(Loop &loop, std::index_sequence<Is...>) {
        return (submit_child<Is>(loop) && ...);
    }

    template <std::size_t I>
    bool submit_child(Loop &loop) {
        const auto submitted =
            submit_task(loop,
                        std::move(std::get<I>(tasks_)),
                        stop_source_.get_token(),
                        TaskCompletion{.collect = collect<I>,
                                       .result = this,
                                       .cancel = cancel<I>,
                                       .after_destroy = after_destroy<I>});
        if (!submitted) [[unlikely]] {
            result_.emplace(util::Unexpected{submitted.error()});
            return false;
        }
        ++remaining_;
        return true;
    }

    bool claim_winner(std::size_t index) noexcept {
        if (winner_ || stop_source_.stop_requested()) {
            return false;
        }
        winner_ = index;
        return true;
    }

    template <std::size_t I>
    static util::Expected<> collect(std::coroutine_handle<> frame,
                                    void *destination) noexcept {
        auto &group = *static_cast<WhenAnyAwaiter *>(destination);
        if (!group.claim_winner(I)) {
            return {};
        }

        using T = std::tuple_element_t<I, std::tuple<Ts...>>;
        using Promise = typename Task<T>::promise_type;
        const auto handle =
            std::coroutine_handle<Promise>::from_address(frame.address());

        auto &promise = handle.promise();
        if (promise.exception_) [[unlikely]] {
            group.exception_ = std::move(promise.exception_);
            return {};
        }
        auto &result = promise.result();
        if (!result) {
            group.result_.emplace(util::Unexpected{result.error()});
        } else if constexpr (std::is_void_v<WhenAnyValue<T>>) {
            group.result_.emplace(std::in_place, std::in_place_index<I>);
        } else {
            group.result_.emplace(
                std::in_place, std::in_place_index<I>, std::move(*result));
        }

        return {};
    }

    template <std::size_t I>
    static void cancel(void *destination) noexcept {
        auto &group = *static_cast<WhenAnyAwaiter *>(destination);
        if (group.claim_winner(I)) {
            group.result_.emplace(util::Unexpected{
                util::make_error_code(util::Error::Cancelled)});
        }
    }

    template <std::size_t I>
    static TaskId after_destroy(void *destination) noexcept {
        auto &group = *static_cast<WhenAnyAwaiter *>(destination);
        if (group.winner_ == I) {
            group.stop_source_.request_stop();
        }
        return --group.remaining_ == 0 ? group.parent_id_ : TaskId::null;
    }

    std::tuple<Task<Ts>...> tasks_;
    std::stop_source stop_source_;
    std::optional<std::stop_callback<GroupStopCallback>> upstream_stop_;
    TaskId parent_id_{TaskId::null};
    std::size_t remaining_{0};
    std::optional<std::size_t> winner_;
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
