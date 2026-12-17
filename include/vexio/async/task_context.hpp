#pragma once

#include "vexio/util/expected.hpp"
#include <atomic>
#include <cstdint>
#include <stop_token>

namespace vexio::async {
class Loop;

enum class TaskId : std::uint64_t { null = 0 };

namespace detail {
inline util::Expected<TaskId> allocate_task_id() {
    static constinit std::atomic<TaskId> next{TaskId{1}};
    auto id = next.load(std::memory_order_relaxed);
    for (;;) {
        // Keep the counter at null after the last ID has been issued.
        if (id == TaskId::null) [[unlikely]] {
            return util::Unexpected{
                util::make_error_code(util::Error::ResourceExhausted)};
        }
        const auto following =
            static_cast<TaskId>(static_cast<std::uint64_t>(id) + 1);
        if (next.compare_exchange_weak(
                id, following, std::memory_order_relaxed)) {
            return id;
        }
    }
}

struct TaskContext {
    Loop *loop{nullptr};
    TaskId id{TaskId::null};
    std::stop_token token;
};
} // namespace detail
} // namespace vexio::async
