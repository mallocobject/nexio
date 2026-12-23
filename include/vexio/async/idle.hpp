#pragma once

#include "vexio/util/noncopyable.hpp"
#include <atomic>
#include <cerrno>
#include <cstddef>
#include <mutex>
#include <sys/eventfd.h>

namespace vexio::async::detail {
inline void signal_wakeup(int fd) noexcept {
    // EAGAIN 表示已有唤醒信号待处理。
    while (::eventfd_write(fd, 1) < 0 && errno == EINTR) {
    }
}

class Idle : util::noncopyable {
  public:
    static Idle &shared() noexcept {
        static Idle idle;
        return idle;
    }

    class WorkerState : util::noncopyable {
      public:
        explicit WorkerState(Idle &idle = Idle::shared()) : idle_(idle) {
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
        [[nodiscard]] bool park(int fd) noexcept {
            std::lock_guard lock(idle_.mutex_);
            if (searching_) {
                leave_search();
            }
            wake_fd_ = fd;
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
        }

        Idle &idle_;
        bool searching_{false};
        int wake_fd_{-1};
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

  private:
    void wake_one_locked() noexcept {
        if (searchers_ || !sleepers_) {
            return;
        }
        auto *sleeper = sleepers_;
        sleeper->unlink();
        ++searchers_;
        can_wake_.store(false, std::memory_order_release);
        signal_wakeup(sleeper->wake_fd_);
    }

    std::mutex mutex_;
    WorkerState *sleepers_{nullptr};
    std::size_t searchers_{0};
    std::atomic<bool> can_wake_{false};
};
} // namespace vexio::async::detail
