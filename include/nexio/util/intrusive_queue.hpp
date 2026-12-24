#pragma once

#include "nexio/util/noncopyable.hpp"
#include <algorithm>
#include <cstddef>
#include <memory>

namespace nexio::util {
// 非拥有型 FIFO。节点出队前必须存活，同一链接不能重复入队。
template <typename T, T *T::*Next>
class IntrusiveQueue : noncopyable {
    static_assert(Next != nullptr);

  public:
    using value_type = T;

    bool empty() const noexcept {
        return !head_;
    }

    std::size_t size() const noexcept {
        return size_;
    }

    void push_back(T &item) noexcept {
        item.*Next = nullptr;
        auto *node = std::addressof(item);
        append(node, node, 1);
    }

    [[nodiscard]] T *pop_front() noexcept {
        auto *item = head_;
        if (item) {
            head_ = item->*Next;
            item->*Next = nullptr;
            if (!head_) {
                tail_ = nullptr;
            }
            --size_;
        }
        return item;
    }

    // 从头部取一半（向上取整），最多 limit 个，追加到 batch 尾部。
    void take_half(IntrusiveQueue &batch, std::size_t limit) noexcept {
        if (this == &batch) {
            return;
        }
        const auto count = std::min(size_ - size_ / 2, limit);
        if (!count) {
            return;
        }
        auto *last = head_;
        for (std::size_t i = 1; i < count; ++i) {
            last = last->*Next;
        }
        auto *first = head_;
        head_ = last->*Next;
        last->*Next = nullptr;
        batch.append(first, last, count);
        size_ -= count;
        if (!head_) {
            tail_ = nullptr;
        }
    }

    void append(IntrusiveQueue &other) noexcept {
        if (this == &other || other.empty()) {
            return;
        }
        append(other.head_, other.tail_, other.size_);
        other.head_ = other.tail_ = nullptr;
        other.size_ = 0;
    }

  private:
    void append(T *first, T *last, std::size_t count) noexcept {
        if (tail_) {
            tail_->*Next = first;
        } else {
            head_ = first;
        }
        tail_ = last;
        size_ += count;
    }

    T *head_{nullptr};
    T *tail_{nullptr};
    std::size_t size_{0};
};
} // namespace nexio::util
