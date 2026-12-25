#pragma once

#include "nexio/async/global_queue.hpp"
#include "nexio/async/idle.hpp"
#include "nexio/async/local_queue.hpp"
#include "nexio/async/waker.hpp"
#include "nexio/async/worker_registry.hpp"
#include "nexio/util/noncopyable.hpp"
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
    class WorkerSession : util::noncopyable {
      public:
        WorkerSession(Coordinator &coordinator, LocalQueue &local)
            : registration_(coordinator.workers_, local),
              idle_(coordinator.idle_) {
        }

        [[nodiscard]] Idle::WorkerState &idle() noexcept {
            return idle_;
        }

        void finish_search() noexcept {
            idle_.finish_search();
        }

      private:
        WorkerRegistry::Registration registration_;
        Idle::WorkerState idle_;
    };

    static Coordinator &shared() noexcept {
        static Coordinator coordinator;
        return coordinator;
    }

    Coordinator() = default;

    [[nodiscard]] GlobalQueue &global() noexcept {
        return global_;
    }

    [[nodiscard]] const GlobalQueue &global() const noexcept {
        return global_;
    }

    [[nodiscard]] WorkerRegistry &workers() noexcept {
        return workers_;
    }

    [[nodiscard]] const WorkerRegistry &workers() const noexcept {
        return workers_;
    }

    [[nodiscard]] Idle &idle() noexcept {
        return idle_;
    }

    [[nodiscard]] std::size_t worker_count() const noexcept {
        return workers_.size();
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

    [[nodiscard]] TaskPromiseBase *try_steal(WorkerSession &session,
                                             LocalQueue &dst) noexcept {
        const auto count = workers_.size();
        if (count <= 1 || !session.idle().try_search(count)) {
            return nullptr;
        }
        return workers_.steal(dst);
    }

    [[nodiscard]] ParkGuard park(WorkerSession &session, Waker waker) noexcept {
        const bool must_recheck = session.idle().park(waker);
        const bool work_pending = must_recheck && has_shared_work();
        return ParkGuard{session.idle(), !work_pending};
    }

  private:
    GlobalQueue global_;
    WorkerRegistry workers_;
    Idle idle_;
};
} // namespace nexio::async::detail
