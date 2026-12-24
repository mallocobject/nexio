#pragma once

#include "nexio/async/local_queue.hpp"
#include "nexio/util/noncopyable.hpp"
#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <mutex>
#include <shared_mutex>
#include <thread>
#include <vector>

namespace nexio::async::detail {
class WorkerRegistry : util::noncopyable {
  public:
    static WorkerRegistry &shared() noexcept {
        static WorkerRegistry registry;
        return registry;
    }

    class Registration : util::noncopyable {
      public:
        Registration(WorkerRegistry &registry, LocalQueue &queue)
            : registry_(registry), queue_(queue) {
            std::unique_lock lock(registry_.mutex_);
            registry_.queues_.push_back(&queue_);
            registry_.count_.store(registry_.queues_.size(),
                                   std::memory_order_release);
        }

        ~Registration() {
            std::unique_lock lock(registry_.mutex_);
            auto &queues = registry_.queues_;
            auto position = std::find(queues.begin(), queues.end(), &queue_);
            *position = queues.back();
            queues.pop_back();
            registry_.count_.store(queues.size(), std::memory_order_release);
        }

      private:
        WorkerRegistry &registry_;
        LocalQueue &queue_;
    };

    std::size_t size() const noexcept {
        return count_.load(std::memory_order_acquire);
    }

    bool has_peers() const noexcept {
        return size() > 1;
    }

    bool has_work() const noexcept {
        std::shared_lock lock(mutex_);
        for (auto *queue : queues_) {
            if (!queue->empty()) {
                return true;
            }
        }
        return false;
    }

    [[nodiscard]] TaskPromiseBase *steal(LocalQueue &local) noexcept {
        std::shared_lock lock(mutex_);
        if (queues_.size() < 2) {
            return nullptr;
        }
        auto *source = queues_[random_index(queues_.size() - 1)];
        if (source == &local) {
            source = queues_.back();
        }
        return source->steal_into(local);
    }

  private:
    static std::size_t random_index(std::size_t count) noexcept {
        static thread_local auto state =
            static_cast<std::uint32_t>(
                std::hash<std::thread::id>{}(std::this_thread::get_id())) |
            1u;
        state ^= state << 13;
        state ^= state >> 17;
        state ^= state << 5;
        return state % count;
    }

    mutable std::shared_mutex mutex_;
    std::vector<LocalQueue *> queues_;
    std::atomic<std::size_t> count_{0};
};
} // namespace nexio::async::detail
