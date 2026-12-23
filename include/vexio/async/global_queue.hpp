#pragma once

#include "vexio/async/task_list.hpp"
#include "vexio/util/concurrent_batch_queue.hpp"

namespace vexio::async::detail {
class GlobalQueue final : public util::ConcurrentBatchQueue<TaskList> {
  public:
    static GlobalQueue &shared() noexcept {
        static GlobalQueue queue;
        return queue;
    }
};
} // namespace vexio::async::detail
