#pragma once

#include "nexio/async/loop.hpp"
#include "nexio/async/task_list.hpp"
#include "nexio/util/expected.hpp"
#include "nexio/util/noncopyable.hpp"
#include <coroutine>
#include <mutex>
#include <optional>
#include <stop_token>

namespace nexio::async {
// 等待、通知和请求取消都由同一 Runtime 的 Worker 执行。
// 调用方须保证 Notify 活到所有等待和通知操作结束。
class Notify : util::noncopyable {
    struct Waiter : util::noncopyable {
        explicit Waiter(Notify &owner) noexcept : owner(owner) {
        }

        struct Cancel {
            Waiter &waiter;

            void operator()() const noexcept {
                waiter.owner.cancel(waiter);
            }
        };

        bool await_ready() const noexcept {
            return false;
        }

        void await_suspend(std::coroutine_handle<>) noexcept {
            detail::current_scheduler().defer_wait(*this);
        }

        void commit_wait(detail::TaskPromiseBase &caller) noexcept {
            // 注册时可能同步执行取消回调，不能持有 owner.mutex_。
            if (caller.token.stop_possible()) {
                on_stop.emplace(caller.token, Cancel{*this});
            }
            {
                std::lock_guard lock(owner.mutex_);
                if (caller.token.stop_requested()) {
                    cancelled = true;
                } else if (owner.permit_) {
                    owner.permit_ = false;
                } else {
                    task = &caller;
                    detail::current_scheduler().begin_wait();
                    prev = owner.tail_;
                    *prev = this;
                    owner.tail_ = &next;
                    return;
                }
            }
            detail::current_scheduler().wake(caller);
        }

        util::Expected<> await_resume() noexcept {
            on_stop.reset();
            if (cancelled) {
                return util::Unexpected{
                    util::make_error_code(util::Error::Cancelled)};
            }
            return {};
        }

        Notify &owner;
        detail::TaskPromiseBase *task{};
        Waiter **prev{};
        Waiter *next{};
        bool cancelled{};
        std::optional<std::stop_callback<Cancel>> on_stop;
    };

    // when_any 可以移动等待对象。真正挂起时才在协程帧中构造地址固定的节点。
    struct Wait {
        Notify &owner;

        auto operator co_await() const noexcept {
            return Waiter{owner};
        }
    };

  public:
    [[nodiscard]] auto wait() noexcept {
        return Wait{*this};
    }

    void notify_one() noexcept {
        detail::TaskPromiseBase *task;
        {
            std::lock_guard lock(mutex_);
            if (!head_) {
                permit_ = true;
                return;
            }
            task = unlink(*head_);
        }
        detail::current_scheduler().wake_waiter(*task);
    }

    void notify_all() noexcept {
        detail::TaskList ready;
        {
            std::lock_guard lock(mutex_);
            while (head_) {
                ready.push_back(*unlink(*head_));
            }
        }
        detail::current_scheduler().wake_waiters(ready);
    }

  private:
    // prev 指向前驱的 next 或 head_，非空表示尚未被通知或取消摘走。
    [[nodiscard]] detail::TaskPromiseBase *unlink(Waiter &waiter) noexcept {
        *waiter.prev = waiter.next;
        if (waiter.next) {
            waiter.next->prev = waiter.prev;
        } else {
            tail_ = waiter.prev;
        }
        waiter.prev = nullptr;
        return waiter.task;
    }

    void cancel(Waiter &waiter) noexcept {
        detail::TaskPromiseBase *task;
        {
            std::lock_guard lock(mutex_);
            if (!waiter.prev) {
                return;
            }
            task = unlink(waiter);
            waiter.cancelled = true;
        }
        detail::current_scheduler().wake_waiter(*task);
    }

    std::mutex mutex_;
    Waiter *head_{};
    Waiter **tail_{&head_};
    bool permit_{};
};
} // namespace nexio::async
