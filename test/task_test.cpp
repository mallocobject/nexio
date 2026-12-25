#include "nexio/async/io.hpp"
#include "nexio/async/loop.hpp"
#include "nexio/async/sleep.hpp"
#include "nexio/async/task.hpp"
#include "nexio/util/expected.hpp"
#include "nexio/util/logger.hpp"
#include <chrono>
#include <cstddef>
#include <iostream>
#include <system_error>
#include <unistd.h>
#include <utility>

using namespace std::chrono_literals;

enum class Error : int {
    Empty = -1,
    Success = 0,
};

inline const std::error_category &error_category() {
    static const struct : std::error_category {
        const char *name() const noexcept override {
            return "NexioCoreError";
        }

        std::string message(int ev) const override {
            switch (static_cast<Error>(ev)) {
                using enum Error;
            case Empty:
                return "Empty value";
            default:
                return "Unknown core error";
            }
        }
    } instance;
    return instance;
}

nexio::async::Task<int> task3() {
    // co_return std::unexpected{
    //     std::error_code{static_cast<int>(Error::Empty), error_category()}};
    co_return 42;
}

nexio::async::Task<int> task2() {
    auto result = co_await task3();
    if (!result) {
        co_return nexio::util::Unexpected{result.error()};
    }
    std::cout << "when happen error, need skip" << std::endl;
    std::cout << *result << std::endl;

    co_return *result;
}

nexio::async::Task<nexio::util::Expected<>> task1() {
    auto task = task2();
    auto exp = co_await std::move(task);

    auto _ = exp.transform_error([](std::error_code ec) {
        nexio::util::LOG_ERROR("{}", ec.message());
        return ec;
    });

    co_await nexio::async::sleep_for(2s);

    std::cout << "finish" << std::endl;
    co_return nexio::util::Expected<>{};
}

nexio::async::Task<> sleep_task3() {
    nexio::util::LOG_INFO("sleep_task3 begin");
    auto begin = std::chrono::high_resolution_clock::now();
    co_await nexio::async::sleep_for(3s);
    auto end = std::chrono::high_resolution_clock::now();
    auto delta_time =
        std::chrono::duration_cast<std::chrono::milliseconds>(end - begin);
    nexio::util::LOG_INFO("sleep_task3 end: {}", delta_time);
}

nexio::async::Task<> sleep_task2() {
    nexio::util::LOG_INFO("sleep_task2 begin");
    auto begin = std::chrono::high_resolution_clock::now();
    co_await nexio::async::sleep_for(2s);
    auto end = std::chrono::high_resolution_clock::now();
    auto delta_time =
        std::chrono::duration_cast<std::chrono::milliseconds>(end - begin);
    nexio::util::LOG_INFO("sleep_task2 end: {}", delta_time);
}

nexio::async::Task<> sleep_task1() {
    nexio::util::LOG_INFO("sleep_task1 begin");
    auto begin = std::chrono::high_resolution_clock::now();
    co_awaits sleep_task2();
    co_awaits sleep_task3();
    auto end = std::chrono::high_resolution_clock::now();
    auto delta_time =
        std::chrono::duration_cast<std::chrono::milliseconds>(end - begin);
    nexio::util::LOG_INFO("sleep_task1 end: {}", delta_time);
}

int main() {
    auto &loop = nexio::async::detail::Loop::current();
    if (auto submitted = nexio::async::spawn(sleep_task1()); !submitted) {
        nexio::util::LOG_ERROR("spawn failed: {}", submitted.error().message());
        return 1;
    }
    if (auto result = loop.run_until_idle(); !result) {
        nexio::util::LOG_ERROR("Loop::run_until_idle failed: {}",
                               result.error().message());
        return 1;
    }
}
