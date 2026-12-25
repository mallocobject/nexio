#pragma once

#include "nexio/async/reactor.hpp"
#include "nexio/async/scheduler.hpp"
#include "nexio/async/task_context.hpp"
#include "nexio/util/expected.hpp"
#include "nexio/util/noncopyable.hpp"
#include <experimental/scope>
#include <stop_token>
#include <utility>

namespace nexio::async::detail {
class Loop;

enum class RunMode { Once, UntilIdle, Resident, Drain };

struct InitialTask {
    CoroutineFrame frame;
    TaskCompletion completion;
};

Scheduler &current_scheduler();
Reactor &current_reactor();
[[nodiscard]] util::Expected<> drive_loop(Loop &loop,
                                          RunMode mode,
                                          const std::stop_token &stop = {},
                                          InitialTask *entry = nullptr);

class LoopKey {
    LoopKey() = default;

    friend Scheduler &current_scheduler();
    friend Reactor &current_reactor();
    friend util::Expected<>
    drive_loop(Loop &, RunMode, const std::stop_token &, InitialTask *);
};

class Loop : util::noncopyable {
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

    [[nodiscard]] Scheduler &scheduler(LoopKey) noexcept {
        return scheduler_;
    }

    [[nodiscard]] Reactor &reactor(LoopKey) noexcept {
        return reactor_;
    }

    [[nodiscard]] util::Expected<>
    drive_prepared(LoopKey,
                   RunMode mode,
                   const std::stop_token &stop = {},
                   InitialTask *entry = nullptr) {
        return drive_prepared(mode, stop, entry);
    }

  private:
    Loop() = default;

    util::Expected<> drive(RunMode mode, const std::stop_token &stop = {}) {
        if (auto result = prepare(); !result) [[unlikely]] {
            return result;
        }
        return drive_prepared(mode, stop);
    }

    util::Expected<> poll_io(Scheduler::WorkerContext &context,
                             bool allow_wait) {
        TaskList io_ready;
        reactor_.drain_local_cancellations(io_ready);

        const bool should_block =
            allow_wait && io_ready.empty() && !scheduler_.has_ready();
        int timeout_ms = should_block ? reactor_.next_timeout_ms() : 0;

        util::Expected<> poll_result;
        {
            auto park_guard = (timeout_ms != 0)
                                  ? scheduler_.park(context, reactor_.waker())
                                  : ParkGuard{};
            if (!park_guard.can_block()) {
                timeout_ms = 0;
            }
            poll_result = reactor_.poll(timeout_ms, io_ready);
        }
        scheduler_.wake_batch(io_ready);
        return poll_result;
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
            auto poll_result = poll_io(context, can_wait && !initial_probe);
            initial_probe = false;
            if (!poll_result) [[unlikely]] {
                // 轮询失败时，poll_io 仍可能已将取消的任务移入就绪队列。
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

    Scheduler scheduler_;
    Reactor reactor_;
    bool running_{false};
};

inline Scheduler &current_scheduler() {
    return Loop::current().scheduler(LoopKey{});
}

inline Reactor &current_reactor() {
    return Loop::current().reactor(LoopKey{});
}

[[nodiscard]] inline util::Expected<> drive_loop(Loop &loop,
                                                 RunMode mode,
                                                 const std::stop_token &stop,
                                                 InitialTask *entry) {
    return loop.drive_prepared(LoopKey{}, mode, stop, entry);
}
} // namespace nexio::async::detail
