#pragma once

#include "nexio/async/reactor.hpp"
#include "nexio/async/scheduler.hpp"
#include "nexio/async/task_context.hpp"
#include "nexio/util/expected.hpp"
#include "nexio/util/noncopyable.hpp"
#include <cstdint>
#include <experimental/scope>
#include <stop_token>
#include <utility>

namespace nexio::async {
class Loop;
template <detail::TaskValue T>
class Task;

template <typename T>
[[nodiscard]] util::Expected<> spawn(Task<T> task, std::stop_token token = {});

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
    friend class Runtime;
    template <detail::TaskValue T>
    friend class Task;
    template <typename T>
    friend util::Expected<> spawn(Task<T>, std::stop_token);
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

    [[nodiscard]] bool has_work() const noexcept {
        return scheduler_.has_ready() || reactor_.has_pending();
    }

    // 只检查本地就绪任务和等待记录。
    [[nodiscard]] bool empty() const noexcept {
        return !scheduler_.has_local_ready() && !reactor_.has_pending();
    }

    [[nodiscard]] util::Expected<> prepare() {
        if (this != &current() || running_) [[unlikely]] {
            return util::Unexpected{
                util::make_error_code(util::Error::InvalidOperation)};
        }
        return reactor_.prepare();
    }

    [[nodiscard]] util::Expected<> run(std::stop_token stop = {}) {
        return drive(RunMode::Resident, stop);
    }

    [[nodiscard]] util::Expected<> run_until_idle() {
        return drive(RunMode::UntilIdle);
    }

    [[nodiscard]] util::Expected<> run_once() {
        return drive(RunMode::Once);
    }

  private:
    enum class RunMode { Once, UntilIdle, Resident, Drain };

    struct InitialTask {
        detail::CoroutineFrame frame;
        detail::TaskCompletion completion;
    };

    Loop() = default;

    util::Expected<> drive(RunMode mode, const std::stop_token &stop = {}) {
        if (auto result = prepare(); !result) [[unlikely]] {
            return result;
        }
        return drive_prepared(mode, stop);
    }

    util::Expected<> drive_prepared(RunMode mode,
                                    const std::stop_token &stop = {},
                                    InitialTask *entry = nullptr) {
        auto context = scheduler_.register_worker();
        running_ = true;
        std::experimental::scope_exit reset{[this] { running_ = false; }};
        std::stop_callback wake_on_stop(stop,
                                        [this]() noexcept { reactor_.wake(); });

        // 注册成功后再交出入口帧，启动失败时仍由 CoroutineFrame 回收。
        if (entry) {
            scheduler_.submit_initial(
                std::move(entry->frame), stop, entry->completion);
        }

        const bool draining = mode == RunMode::Drain;
        bool initial_probe = scheduler_.has_peers();
        while (true) {
            const bool resident =
                mode == RunMode::Resident && !stop.stop_requested();
            const bool can_wait = resident || reactor_.has_pending();
            if (!can_wait && !initial_probe && !scheduler_.has_ready()) {
                return {};
            }
            auto poll_result =
                reactor_.poll(context.idle, can_wait && !initial_probe);
            initial_probe = false;
            if (!poll_result) [[unlikely]] {
                // 轮询失败时，Reactor 仍可能已将取消的任务移入就绪队列。
                if (!draining || !scheduler_.has_ready()) {
                    return poll_result;
                }
            }

            auto result = scheduler_.run_ready(context);
            if (mode == RunMode::Once || (!result && !draining)) {
                return result;
            }
        }
    }

    detail::Scheduler scheduler_;
    detail::Reactor reactor_{scheduler_};
    bool running_{false};
};
} // namespace nexio::async
