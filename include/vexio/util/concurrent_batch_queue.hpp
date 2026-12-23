#pragma once

#include "vexio/util/noncopyable.hpp"
#include <atomic>
#include <cstddef>
#include <mutex>

namespace vexio::util {
// Batch 提供无异常的节点操作及整批拼接，size 仅提供并发快照。
template <typename Batch>
class ConcurrentBatchQueue : noncopyable {
  public:
    using batch_type = Batch;
    using value_type = typename Batch::value_type;

    bool empty() const noexcept {
        return size() == 0;
    }

    std::size_t size() const noexcept {
        return size_.load(std::memory_order_acquire);
    }

    void push_back(value_type &item) noexcept {
        Batch batch;
        batch.push_back(item);
        push_batch(batch);
    }

    void push_batch(Batch &batch) noexcept {
        if (batch.empty()) {
            return;
        }
        std::lock_guard lock(mutex_);
        items_.append(batch);
        size_.store(items_.size(), std::memory_order_release);
    }

    [[nodiscard]] value_type *pop_front() noexcept {
        if (empty()) {
            return nullptr;
        }
        std::lock_guard lock(mutex_);
        auto *item = items_.pop_front();
        size_.store(items_.size(), std::memory_order_release);
        return item;
    }

    // 持锁决定批量大小，避免并发消费者按同一份快照取走全部节点。
    void pop_batch(Batch &batch, std::size_t limit) noexcept {
        if (empty()) {
            return;
        }
        std::lock_guard lock(mutex_);
        items_.take_half(batch, limit);
        size_.store(items_.size(), std::memory_order_release);
    }

  private:
    std::mutex mutex_;
    Batch items_;
    std::atomic<std::size_t> size_{0};
};
} // namespace vexio::util
