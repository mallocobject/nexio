#pragma once

#include "nexio/async/global_queue.hpp"
#include "nexio/util/work_stealing_queue.hpp"

namespace nexio::async::detail {
using LocalQueue = util::WorkStealingQueue<GlobalQueue, 256>;
static_assert(alignof(LocalQueue) >= 64);
} // namespace nexio::async::detail
