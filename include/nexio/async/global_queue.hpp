#pragma once

#include "nexio/async/task_list.hpp"
#include "nexio/util/concurrent_batch_queue.hpp"

namespace nexio::async::detail {
class GlobalQueue final : public util::ConcurrentBatchQueue<TaskList> {};
} // namespace nexio::async::detail
