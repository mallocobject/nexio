#pragma once

#include "nexio/async/global_queue.hpp"
#include "nexio/async/idle.hpp"
#include "nexio/async/local_queue.hpp"
#include "nexio/async/waker.hpp"
#include "nexio/async/worker_registry.hpp"
#include "nexio/util/logger.hpp"
#include "nexio/util/noncopyable.hpp"
#include <atomic>
#include <cstddef>
#include <utility>

namespace nexio::async::detail {
class Coordinator;

class [[nodiscard]] ParkGuard : util::noncopyable {
  public:
    ParkGuard() noexcept = default;

    ParkGuard(ParkGuard &&other) noexcept
        : idle_(std::exchange(other.idle_, nullptr)),
          can_block_(other.can_block_) {
    }

    ParkGuard &operator=(ParkGuard &&) = delete;

    ~ParkGuard() {
        if (idle_) {
            idle_->unpark();
        }
    }

    [[nodiscard]] bool can_block() const noexcept {
        return can_block_;
    }

  private:
    friend class Coordinator;

    ParkGuard(Idle::WorkerState &idle, bool can_block) noexcept
        : idle_(&idle), can_block_(can_block) {
    }

    Idle::WorkerState *idle_{nullptr};
    bool can_block_{false};
};

class Coordinator : util::noncopyable {
  public:
    static Coordinator &shared() noexcept {
        static Coordinator coordinator;
        return coordinator;
    }

    Coordinator() = default;

    [[nodiscard]] GlobalQueue &global() noexcept {
        return global_;
    }

    [[nodiscard]] WorkerRegistry &workers() noexcept {
        return workers_;
    }

    [[nodiscard]] Idle &idle() noexcept {
        return idle_;
    }

    [[nodiscard]] bool has_peers() const noexcept {
        return workers_.has_peers();
    }

    [[nodiscard]] bool has_shared_work() const noexcept {
        return !global_.empty() ||
               (workers_.has_peers() && workers_.has_work());
    }

    void notify_one() noexcept {
        idle_.notify_one();
    }

    void begin_wait() noexcept {
        pending_waits_.fetch_add(1, std::memory_order_relaxed);
    }

    bool has_waits() const noexcept {
        return pending_waits_.load() != 0;
    }

    // 先发布就绪任务，再结束等待，避免排空线程在两步之间退出。
    void finish_waits(std::size_t count) noexcept {
        const auto previous = pending_waits_.fetch_sub(count);
        NEXIO_ASSERT(previous >= count, "excess wait completions");
        if (previous == count && drain_requested_.load()) {
            drain_requested_.store(false);
            idle_.wake_all();
        }
    }

    // 已登记休眠后再复查。与 finish_waits 的顺序一致操作配对，
    // 保证能看到计数归零，或由最后一个发布者唤醒排空线程。
    bool wait_for_drain() noexcept {
        drain_requested_.store(true);
        return has_waits();
    }

    [[nodiscard]] TaskPromiseBase *try_steal(Idle::WorkerState &idle,
                                             LocalQueue &dst) noexcept {
        const auto count = workers_.size();
        if (count <= 1 || !idle.try_search(count)) {
            return nullptr;
        }
        return workers_.steal(dst);
    }

    [[nodiscard]] ParkGuard park(Idle::WorkerState &idle,
                                 Waker waker) noexcept {
        const bool must_recheck = idle.park(waker);
        const bool work_pending = must_recheck && has_shared_work();
        return ParkGuard{idle, !work_pending};
    }

  private:
    GlobalQueue global_;
    WorkerRegistry workers_;
    Idle idle_;
    std::atomic<std::size_t> pending_waits_{};
    std::atomic<bool> drain_requested_{};
};
} // namespace nexio::async::detail
