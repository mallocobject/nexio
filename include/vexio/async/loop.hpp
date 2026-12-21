#pragma once

#include "vexio/async/reactor.hpp"
#include "vexio/async/scheduler.hpp"
#include "vexio/util/expected.hpp"
#include "vexio/util/logger.hpp"
#include "vexio/util/noncopyable.hpp"
#include <cstdint>
#include <stop_token>
#include <utility>

namespace vexio::async {
template <typename T>
class Task;

template <std::uint32_t EventType>
struct FdAwaiter;

namespace detail {
template <typename Dura>
struct TimerAwaiter;

template <typename... Ts>
class WhenAnyAwaiter;
} // namespace detail

class Loop : util::noncopyable {
  private:
    template <typename T>
    friend class Task;
    template <std::uint32_t EventType>
    friend struct FdAwaiter;
    template <typename Dura>
    friend struct detail::TimerAwaiter;
    template <typename... Ts>
    friend class detail::WhenAnyAwaiter;

  public:
    static Loop &current() {
        thread_local Loop instance;
        return instance;
    }

    [[nodiscard]] bool is_running() const noexcept {
        return running_;
    }

    [[nodiscard]] bool empty() const noexcept {
        return scheduler_.empty();
    }

    // 每次驱动都检查线程和重入，资源初始化由当前线程的 Reactor 保证幂等。
    [[nodiscard]] util::Expected<> prepare() {
        if (this != &current() || running_) [[unlikely]] {
            return util::Unexpected{
                util::make_error_code(util::Error::InvalidOperation)};
        }
        return reactor_.prepare();
    }

    // 放弃出错后不再重试的任务。调用者仍可选择直接重试 run()。
    void discard_pending() {
        VEXIO_ASSERT(this == &current() && !running_,
                     "discard tasks only on an idle loop's thread");
        if (this != &current() || running_) {
            return;
        }
        reactor_.clear();
        scheduler_.clear();
    }

    [[nodiscard]] util::Expected<> run() {
        return drive(RunMode::UntilEmpty);
    }

    // 有活跃任务时轮询一次 I/O，再按调度预算执行就绪任务，含本轮新增任务。
    [[nodiscard]] util::Expected<> run_once() {
        return drive(RunMode::Once);
    }

  private:
    enum class RunMode { Once, UntilEmpty };

    Loop() = default;

    util::Expected<> drive(RunMode mode) {
        if (auto result = prepare(); !result) [[unlikely]] {
            return result;
        }

        struct ResetRunning {
            bool &running;
            ~ResetRunning() {
                running = false;
            }
        };

        running_ = true;
        const ResetRunning reset_running{running_};

        while (!scheduler_.empty()) {
            if (auto result = reactor_.poll(); !result) [[unlikely]] {
                return result;
            }
            auto result = scheduler_.run_ready();
            if (!result || mode == RunMode::Once) {
                return result;
            }
        }
        return {};
    }

    util::Expected<> submit(detail::CoroutineFrame frame,
                            std::stop_token token,
                            detail::TaskCompletion completion) noexcept {
        if (!frame) [[unlikely]] {
            return util::Unexpected{
                util::make_error_code(util::Error::EmptyTask)};
        }
        VEXIO_ASSERT(this == &current(),
                     "submit tasks on the event loop's thread");
        if (this != &current()) [[unlikely]] {
            return util::Unexpected{
                util::make_error_code(util::Error::InvalidOperation)};
        }

        scheduler_.submit(std::move(frame), std::move(token), completion);
        return {};
    }

    // Reactor 的等待记录借用协程帧，析构时必须先注销等待。
    detail::Scheduler scheduler_;
    detail::Reactor reactor_{scheduler_};
    bool running_{false};
};
} // namespace vexio::async
