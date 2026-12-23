#pragma once

#include "vexio/async/task.hpp"
#include <cstddef>
#include <stdexcept>

namespace queue_test {
namespace async = vexio::async;
using async::detail::GlobalQueue;
using async::detail::Idle;
using async::detail::LocalQueue;
using async::detail::Scheduler;
using async::detail::TaskList;
using async::detail::TaskPromiseBase;
using async::detail::WorkerRegistry;

inline void check(bool condition, const char *message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

inline async::Task<> increment(std::size_t &count) {
    ++count;
    co_return;
}

void run_idle_tests();
void run_scheduler_tests();
} // namespace queue_test
