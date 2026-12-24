#pragma once

#include "nexio/async/loop.hpp"
#include "nexio/util/expected.hpp"
#include <chrono>
#include <coroutine>
#include <utility>

namespace nexio::async {
namespace detail {
template <typename Dura>
struct TimerAwaiter {
    Dura duration_;

    explicit TimerAwaiter(Dura duration) : duration_(duration) {
    }

    auto await_ready() const noexcept {
        return false;
    }

    template <typename P>
    bool await_suspend(std::coroutine_handle<P> handle) {
        return Loop::current().reactor_.wait(
            handle.promise(), duration_, result_);
    }

    util::Expected<> await_resume() noexcept {
        return result_;
    }

  private:
    util::Expected<> result_;
};
} // namespace detail

template <typename Rep, typename Period>
inline auto sleep_for(std::chrono::duration<Rep, Period> duration) {
    return detail::TimerAwaiter{std::move(duration)};
}
} // namespace nexio::async
