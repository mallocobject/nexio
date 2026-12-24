#pragma once

#include "nexio/util/noncopyable.hpp"
#include <atomic>
#include <cstddef>
#include <mutex>

namespace nexio::util {
// Batch 提供无异常的节点操作及整批拼接，size 仅提供并发快照。
template <typename Batch>
    requires requires { typename Batch::value_type; } &&
             requires(Batch &b,
                      const Batch &cb,
                      Batch &out,
                      std::size_t limit,
                      typename Batch::value_type &v) {
                 { cb.empty() } noexcept -> std::same_as<bool>;
                 { cb.size() } noexcept -> std::convertible_to<std::size_t>;
                 { b.push_back(v) } noexcept;
                 { b.append(b) } noexcept;
                 {
                     b.pop_front()
                 } noexcept -> std::same_as<typename Batch::value_type *>;
                 { b.take_half(out, limit) } noexcept;
             }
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
} // namespace nexio::util
