#pragma once

#include "vexio/async/task_context.hpp"
#include "vexio/util/intrusive_queue.hpp"

namespace vexio::async::detail {
class TaskList final
    : public util::IntrusiveQueue<TaskPromiseBase,
                                  &TaskPromiseBase::next_ready_> {};
} // namespace vexio::async::detail
