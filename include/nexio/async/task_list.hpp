#pragma once

#include "nexio/async/task_context.hpp"
#include "nexio/util/intrusive_queue.hpp"

namespace nexio::async::detail {
class TaskList final
    : public util::IntrusiveQueue<TaskPromiseBase,
                                  &TaskPromiseBase::next_ready_> {};
} // namespace nexio::async::detail
