#pragma once

#include "vexio/async/global_queue.hpp"
#include "vexio/util/work_stealing_queue.hpp"

namespace vexio::async::detail {
using LocalQueue = util::WorkStealingQueue<GlobalQueue, 256>;
static_assert(alignof(LocalQueue) >= 64);
} // namespace vexio::async::detail
