#pragma once

#include "nexio/async/task_list.hpp"
#include "nexio/util/concurrent_batch_queue.hpp"

namespace nexio::async::detail {
class GlobalQueue final : public util::ConcurrentBatchQueue<TaskList> {
  public:
    static GlobalQueue &shared() noexcept {
        static GlobalQueue queue;
        return queue;
    }
};
} // namespace nexio::async::detail
