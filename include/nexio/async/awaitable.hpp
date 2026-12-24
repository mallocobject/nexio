#pragma once

#include <concepts>
#include <coroutine>
#include <type_traits>
#include <utility>

namespace nexio::async {
namespace detail {
template <typename T>
inline constexpr bool is_coroutine_handle = false;

template <typename P>
inline constexpr bool is_coroutine_handle<std::coroutine_handle<P>> = true;

template <typename T>
concept SuspendResult =
    std::same_as<T, void> || std::same_as<T, bool> || is_coroutine_handle<T>;

template <typename A>
constexpr decltype(auto) as_awaiter(A &&a) {
    if constexpr (requires { std::forward<A>(a).operator co_await(); }) {
        return std::forward<A>(a).operator co_await();
    } else if constexpr (requires { operator co_await(std::forward<A>(a)); }) {
        return operator co_await(std::forward<A>(a));
    } else {
        return std::forward<A>(a);
    }
}

template <typename A>
using AwaiterOf = decltype(detail::as_awaiter(std::declval<A>()));
} // namespace detail

template <typename A, typename P = void>
concept Awaiter = requires(A &a, std::coroutine_handle<P> h) {
    a.await_ready() ? true : false;
    { a.await_suspend(h) } -> detail::SuspendResult;
    a.await_resume();
};

template <typename A, typename P = void>
concept Awaitable = Awaiter<detail::AwaiterOf<A>, P>;

template <typename A>
using AwaitValue = std::remove_cvref_t<
    decltype(std::declval<detail::AwaiterOf<A> &>().await_resume())>;
} // namespace nexio::async
