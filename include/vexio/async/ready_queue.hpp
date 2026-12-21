#pragma once

#include "vexio/async/task_context.hpp"
#include "vexio/util/logger.hpp"
#include "vexio/util/noncopyable.hpp"
#include <algorithm>
#include <array>
#include <bit>
#include <cstddef>

namespace vexio::async::detail {
// 当前仅在所属 Loop 内使用。借用协程帧中的链接，溢出时无需分配节点。
class GlobalQueue : util::noncopyable {
  public:
    bool empty() const noexcept {
        return head_ == nullptr;
    }

    std::size_t size() const noexcept {
        return size_;
    }

    void push_back(TaskPromiseBase &task) noexcept {
        // clear() 只重置队列，在入队时覆盖节点上可能残留的链接。
        task.next_global = nullptr;
        if (tail_) {
            tail_->next_global = &task;
        } else {
            head_ = &task;
        }
        tail_ = &task;
        ++size_;
    }

    TaskPromiseBase &pop_front() noexcept {
        VEXIO_ASSERT(head_, "empty global queue");
        auto &task = *head_;
        head_ = task.next_global;
        if (!head_) {
            tail_ = nullptr;
        }
        --size_;
        return task;
    }

    void clear() noexcept {
        head_ = tail_ = nullptr;
        size_ = 0;
    }

  private:
    TaskPromiseBase *head_{nullptr};
    TaskPromiseBase *tail_{nullptr};
    std::size_t size_{0};
};

class LocalQueue : util::noncopyable {
  public:
    static constexpr std::size_t capacity = 256;
    static_assert(capacity >= 2 && std::has_single_bit(capacity));

    bool empty() const noexcept {
        return head_ == tail_;
    }

    std::size_t size() const noexcept {
        return tail_ - head_;
    }

    void push(TaskPromiseBase &task, GlobalQueue &global) noexcept {
        if (size() == capacity) [[unlikely]] {
            // 最早入队的一半任务移到全局队尾，新任务留在本地。
            for (std::size_t i = 0; i < half_capacity; ++i) {
                global.push_back(pop_front());
            }
        }
        push_back(task);
    }

    TaskPromiseBase *pop(GlobalQueue &global) noexcept {
        if (empty()) {
            if (global.empty()) {
                return nullptr;
            }
            refill(global);
        }
        return &pop_front();
    }

    void clear() noexcept {
        head_ = tail_ = 0;
    }

  private:
    static constexpr std::size_t half_capacity = capacity / 2;
    static constexpr std::size_t mask = capacity - 1;

    void refill(GlobalQueue &global) noexcept {
        // 向上取整，保证最后一个任务也能被取回。
        const auto n = global.size();
        const auto count = std::min(n - n / 2, half_capacity);
        for (std::size_t i = 0; i < count; ++i) {
            push_back(global.pop_front());
        }
    }

    void push_back(TaskPromiseBase &task) noexcept {
        tasks_[tail_++ & mask] = &task;
    }

    TaskPromiseBase &pop_front() noexcept {
        return *tasks_[head_++ & mask];
    }

    // 下标映射到环内，两个无符号计数器回绕后仍可相减得到长度。
    std::array<TaskPromiseBase *, capacity> tasks_;
    std::size_t head_{0};
    std::size_t tail_{0};
};
} // namespace vexio::async::detail
