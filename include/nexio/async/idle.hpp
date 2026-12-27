#pragma once

#include "nexio/async/waker.hpp"
#include "nexio/util/logger.hpp"
#include "nexio/util/noncopyable.hpp"
#include <atomic>
#include <cstddef>
#include <mutex>

namespace nexio::async::detail {
class Idle : util::noncopyable {
  public:
    class WorkerState : util::noncopyable {
      public:
        explicit WorkerState(Idle &idle) : idle_(idle) {
        }

        ~WorkerState() {
            finish_search();
        }

        [[nodiscard]] bool try_search(std::size_t worker_count) noexcept {
            if (searching_) {
                return true;
            }
            std::lock_guard lock(idle_.mutex_);
            if (idle_.searchers_ * 2 >= worker_count) {
                return false;
            }
            ++idle_.searchers_;
            searching_ = true;
            idle_.can_wake_.store(false, std::memory_order_release);
            return true;
        }

        void finish_search() noexcept {
            if (!searching_) {
                return;
            }
            std::lock_guard lock(idle_.mutex_);
            leave_search();
            idle_.wake_one_locked();
        }

        // 最后一个搜索者登记后复查队列，覆盖窃取失败到休眠之间的发布。
        [[nodiscard]] bool park(Waker waker) noexcept {
            NEXIO_ASSERT(static_cast<bool>(waker),
                         "parking with an empty waker");
            std::lock_guard lock(idle_.mutex_);
            if (searching_) {
                leave_search();
            }
            waker_ = waker;
            link();
            if (idle_.searchers_ != 0) {
                return false;
            }
            idle_.can_wake_.store(true, std::memory_order_release);
            std::atomic_thread_fence(std::memory_order_seq_cst);
            return true;
        }

        void unpark() noexcept {
            std::lock_guard lock(idle_.mutex_);
            if (prev_) {
                unlink();
                if (!idle_.sleepers_) {
                    idle_.can_wake_.store(false, std::memory_order_release);
                }
            } else {
                // 主动通知时已经为本线程预留搜索名额。
                searching_ = true;
            }
        }

      private:
        friend class Idle;

        // 以下操作均持有 idle_.mutex_。
        void leave_search() noexcept {
            --idle_.searchers_;
            searching_ = false;
        }

        void link() noexcept {
            next_ = idle_.sleepers_;
            prev_ = &idle_.sleepers_;
            if (next_) {
                next_->prev_ = &next_;
            }
            idle_.sleepers_ = this;
        }

        void unlink() noexcept {
            *prev_ = next_;
            if (next_) {
                next_->prev_ = prev_;
            }
            prev_ = nullptr;
            waker_ = {};
        }

        Idle &idle_;
        bool searching_{false};
        Waker waker_{};
        WorkerState *next_{};
        WorkerState **prev_{};
    };

    void notify_one() noexcept {
        // 与 park 中的屏障配对，保证发布方看到休眠登记或休眠方看到任务。
        std::atomic_thread_fence(std::memory_order_seq_cst);
        if (can_wake_.load(std::memory_order_acquire)) {
            std::lock_guard lock(mutex_);
            wake_one_locked();
        }
    }

    // 排空结束只要求休眠线程复查退出条件，不为它们预留搜索名额。
    void wake_all() noexcept {
        std::lock_guard lock(mutex_);
        for (auto *worker = sleepers_; worker; worker = worker->next_) {
            worker->waker_();
        }
    }

  private:
    void wake_one_locked() noexcept {
        if (searchers_ || !sleepers_) {
            return;
        }
        auto *sleeper = sleepers_;
        const Waker waker = sleeper->waker_;
        sleeper->unlink();
        ++searchers_;
        can_wake_.store(false, std::memory_order_release);
        waker();
    }

    std::mutex mutex_;
    WorkerState *sleepers_{nullptr};
    std::size_t searchers_{0};
    std::atomic<bool> can_wake_{false};
};
} // namespace nexio::async::detail
