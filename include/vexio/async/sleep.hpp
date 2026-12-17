#pragma once

#include "vexio/async/loop.hpp"
#include "vexio/util/expected.hpp"
#include <chrono>
#include <coroutine>
#include <utility>

namespace vexio::async {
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
        const auto &task = handle.promise();
        return task.loop->wait_for_timer(task, duration_, result_);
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
} // namespace vexio::async
