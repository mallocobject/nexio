#pragma once

#include "nexio/async/loop.hpp"
#include "nexio/async/task.hpp"
#include "nexio/util/expected.hpp"
#include "nexio/util/noncopyable.hpp"
#include <atomic>
#include <cstddef>
#include <exception>
#include <experimental/scope>
#include <latch>
#include <stop_token>
#include <thread>
#include <utility>
#include <vector>

namespace nexio::async {
class Runtime : util::noncopyable {
  public:
    static Runtime &instance() noexcept {
        static Runtime runtime;
        return runtime;
    }

    static constexpr bool
    valid_worker_count(std::size_t worker_count) noexcept {
        return worker_count > 0 &&
               worker_count <= static_cast<std::size_t>(std::latch::max());
    }

    template <typename T>
    [[nodiscard]] util::Expected<> run(Task<T> task,
                                       std::size_t worker_count = 1) {
        if (!valid_worker_count(worker_count) ||
            running_.test_and_set(std::memory_order_acquire)) {
            return util::Unexpected{
                util::make_error_code(util::Error::InvalidOperation)};
        }
        std::experimental::scope_exit reset{
            [this] { running_.clear(std::memory_order_release); }};
        if (!task.frame_) {
            return util::Unexpected{
                util::make_error_code(util::Error::EmptyTask)};
        }

        return run_workers(
            std::move(task.frame_), worker_count, complete_entry<T>);
    }

  private:
    Runtime() = default;
    ~Runtime() = default;

    struct EntryContext {
        std::stop_source stop;
        std::exception_ptr exception;
    };

    template <typename T>
    static util::Expected<> complete_entry(detail::TaskPromiseBase &base,
                                           void *context) noexcept {
        auto &entry = *static_cast<EntryContext *>(context);
        auto result = Task<T>::finish_root(base, &entry.exception);
        entry.stop.request_stop();
        return result;
    }

    struct Worker {
        util::Expected<> result;
        std::exception_ptr exception;

        void run(std::latch &ready,
                 std::stop_source &stop,
                 detail::InitialTask *initial) noexcept {
            if (!invoke(prepare_loop)) {
                stop.request_stop();
            }
            // 初始化失败的 Worker 也必须抵达屏障。
            ready.arrive_and_wait();
            if (stop.stop_requested()) {
                return;
            }

            auto &loop = detail::Loop::current();
            auto drive = [&] {
                return detail::drive_loop(
                    loop, detail::RunMode::Resident, stop.get_token(), initial);
            };
            if (invoke(drive)) {
                return;
            }

            stop.request_stop();
            if (loop.has_work()) {
                invoke([&] {
                    return detail::drive_loop(loop, detail::RunMode::Drain);
                });
            }
        }

      private:
        static util::Expected<> prepare_loop() {
            auto &loop = detail::Loop::current();
            if (!loop.empty()) {
                return util::Unexpected{
                    util::make_error_code(util::Error::InvalidOperation)};
            }
            return loop.prepare();
        }

        bool invoke(auto &&operation) noexcept {
            try {
                auto status = operation();
                if (!status && result) {
                    result = status;
                }
                return status.has_value();
            } catch (...) {
                if (!exception) {
                    exception = std::current_exception();
                }
                return false;
            }
        }
    };

    static util::Expected<>
    run_workers(detail::CoroutineFrame frame,
                std::size_t worker_count,
                detail::TaskCompletion::CompleteFn complete) {
        EntryContext entry;
        detail::InitialTask initial{std::move(frame), {complete, &entry}};
        std::vector<Worker> workers(worker_count);
        std::latch ready{static_cast<std::ptrdiff_t>(worker_count)};

        std::vector<std::jthread> threads;
        threads.reserve(worker_count - 1);
        // 创建线程失败时，先替未启动的 Worker 和调用线程抵达屏障，再 join。
        std::experimental::scope_exit abort_startup{[&] {
            entry.stop.request_stop();
            ready.count_down(worker_count - threads.size());
        }};
        for (std::size_t i = 1; i < worker_count; ++i) {
            threads.emplace_back(
                [&, i] { workers[i].run(ready, entry.stop, nullptr); });
        }
        abort_startup.release();

        workers.front().run(ready, entry.stop, &initial);
        for (auto &thread : threads) {
            thread.join();
        }
        if (entry.exception) {
            std::rethrow_exception(entry.exception);
        }
        util::Expected<> result;
        for (const auto &worker : workers) {
            if (worker.exception) {
                std::rethrow_exception(worker.exception);
            }
            if (!worker.result && result) {
                result = worker.result;
            }
        }
        return result;
    }

    std::atomic_flag running_{};
};
} // namespace nexio::async
