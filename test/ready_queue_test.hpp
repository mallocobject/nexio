#pragma once

#include "check.hpp"
#include "nexio/async/coordinator.hpp"
#include "nexio/async/task.hpp"
#include <cstddef>

namespace queue_test {
using nexio::test::check;
namespace async = nexio::async;
using async::detail::Coordinator;
using async::detail::GlobalQueue;
using async::detail::Idle;
using async::detail::LocalQueue;
using async::detail::Loop;
using async::detail::Scheduler;
using async::detail::TaskList;
using async::detail::TaskPromiseBase;
using async::detail::WorkerRegistry;

inline async::Task<> increment(std::size_t &count) {
    ++count;
    co_return;
}

void run_idle_tests();
void run_scheduler_tests();
} // namespace queue_test
