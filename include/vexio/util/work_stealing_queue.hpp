#pragma once

#include "vexio/util/noncopyable.hpp"
#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>

namespace vexio::util {
// 环形队列仅保存指针，元素在出队前必须存活且地址稳定。
// 仅所属线程可 push 和 pop，窃取者只能写入自己的队列。
template <typename SharedQueue, std::size_t Capacity>
class WorkStealingQueue : noncopyable {
    using T = typename SharedQueue::value_type;
    using Batch = typename SharedQueue::batch_type;

  public:
    using value_type = T;
    static constexpr std::size_t capacity = Capacity;
    static_assert(capacity <= std::numeric_limits<std::uint32_t>::max());
    static_assert(capacity >= 2 && std::has_single_bit(capacity));

    bool empty() const noexcept {
        const auto head = head_.load(std::memory_order_acquire).head;
        return head == tail_.load(std::memory_order_acquire);
    }

    std::size_t size() const noexcept {
        // 避免旧队头和新队尾组成超出容量的快照。
        while (true) {
            const auto head = head_.load(std::memory_order_acquire).head;
            const auto tail = tail_.load(std::memory_order_acquire);
            if (head == head_.load(std::memory_order_acquire).head) {
                return tail - head;
            }
        }
    }

    void push(T &item, SharedQueue &shared) noexcept {
        const auto tail = tail_.load(std::memory_order_relaxed);
        auto current = head_.load(std::memory_order_acquire);
        while (tail - current.steal == capacity) [[unlikely]] {
            if (current.stealing()) {
                // 窃取者仍占用待复用的槽位。
                shared.push_back(item);
                return;
            }
            const Index next = current.head + half_capacity;
            if (head_.compare_exchange_weak(current,
                                            {next, next},
                                            std::memory_order_acq_rel,
                                            std::memory_order_acquire)) {
                spill_half(current.head, shared);
                break;
            }
        }
        items_[tail & mask] = std::addressof(item);
        tail_.store(tail + 1, std::memory_order_release);
    }

    [[nodiscard]] T *pop(SharedQueue &shared) noexcept {
        const auto tail = tail_.load(std::memory_order_relaxed);
        auto current = head_.load(std::memory_order_acquire);
        while (current.head != tail) {
            const Index next = current.head + 1;
            const Index steal = current.stealing() ? current.steal : next;
            if (head_.compare_exchange_weak(current,
                                            {steal, next},
                                            std::memory_order_acq_rel,
                                            std::memory_order_acquire)) {
                // 只有本线程能复用槽位。
                return items_[current.head & mask];
            }
        }
        return refill(shared, tail, current.steal);
    }

    // 窃取一半，直接返回首个元素，其余放入 dst。
    [[nodiscard]] T *steal_into(WorkStealingQueue &dst) noexcept {
        if (this == &dst) {
            return nullptr;
        }
        const auto dst_tail = dst.tail_.load(std::memory_order_relaxed);
        const auto dst_steal = dst.head_.load(std::memory_order_acquire).steal;
        if (dst_tail - dst_steal > half_capacity) {
            return nullptr;
        }

        auto current = head_.load(std::memory_order_acquire);
        Cursors reserved;
        Index count;
        do {
            if (current.stealing()) {
                return nullptr;
            }
            const auto available =
                tail_.load(std::memory_order_acquire) - current.head;
            if (available == 0) {
                return nullptr;
            }
            count = available - available / 2;
            reserved = {current.steal, current.head + count};
        } while (!head_.compare_exchange_weak(current,
                                              reserved,
                                              std::memory_order_acq_rel,
                                              std::memory_order_acquire));

        // 复制期间本地线程可推进 head，steal 保持不变。
        auto *first = items_[reserved.steal & mask];
        for (Index i = 1; i < count; ++i) {
            dst.items_[(dst_tail + i - 1) & mask] =
                items_[(reserved.steal + i) & mask];
        }
        while (!head_.compare_exchange_weak(reserved,
                                            {reserved.head, reserved.head},
                                            std::memory_order_acq_rel,
                                            std::memory_order_acquire)) {
        }
        if (count > 1) {
            dst.tail_.store(dst_tail + count - 1, std::memory_order_release);
        }
        return first;
    }

  private:
    using Index = std::uint32_t;
    static constexpr Index half_capacity = capacity / 2;
    static constexpr Index mask = capacity - 1;

    // [head, tail) 可出队，[steal, tail) 尚不可覆盖。两个索引一起 CAS。
    struct Cursors {
        Index steal;
        Index head;

        bool stealing() const noexcept {
            return steal != head;
        }
    };
    static_assert(sizeof(Cursors) == sizeof(std::uint64_t));
    static_assert(std::atomic<Cursors>::is_always_lock_free);

    void spill_half(Index head, SharedQueue &shared) noexcept {
        Batch batch;
        for (Index i = 0; i < half_capacity; ++i) {
            batch.push_back(*items_[(head + i) & mask]);
        }
        shared.push_batch(batch);
    }

    T *refill(SharedQueue &shared, Index tail, Index steal) noexcept {
        // 首个元素无需槽位，回填不能覆盖窃取区。
        const auto free_slots = capacity - (tail - steal);
        const auto limit = std::min<std::size_t>(half_capacity, free_slots + 1);
        Batch batch;
        shared.pop_batch(batch, limit);
        auto *first = batch.pop_front();
        if (!batch.empty()) {
            while (auto *item = batch.pop_front()) {
                items_[tail++ & mask] = item;
            }
            tail_.store(tail, std::memory_order_release);
        }
        return first;
    }

    static constexpr std::size_t cache_line_size = 64;

    std::array<T *, capacity> items_{};
    alignas(cache_line_size) std::atomic<Cursors> head_{{0, 0}};
    alignas(cache_line_size) std::atomic<Index> tail_{0};
};
} // namespace vexio::util
