#include "vexio/async/io.hpp"
#include "vexio/async/loop.hpp"
#include "vexio/async/sleep.hpp"
#include "vexio/async/task.hpp"
#include "vexio/util/expected.hpp"
#include "vexio/util/logger.hpp"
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
            return "NetXCoreError";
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

vexio::async::Task<int> task3() {
    // co_return std::unexpected{
    //     std::error_code{static_cast<int>(Error::Empty), error_category()}};
    co_return 42;
}

vexio::async::Task<int> task2() {
    auto result = co_await task3();
    if (!result) {
        co_return vexio::util::Unexpected{result.error()};
    }
    std::cout << "when happen error, need skip" << std::endl;
    std::cout << *result << std::endl;

    co_return *result;
}

vexio::async::Task<vexio::util::Expected<>> task1() {
    auto task = task2();
    auto exp = co_await std::move(task);

    auto _ = exp.transform_error([](std::error_code ec) {
        vexio::util::LOG_ERROR("{}", ec.message());
        return ec;
    });

    co_await vexio::async::sleep_for(2s);

    std::cout << "finish" << std::endl;
    co_return vexio::util::Expected<>{};
}

vexio::async::Task<> sleep_task3() {
    vexio::util::LOG_INFO("sleep_task3 begin");
    auto begin = std::chrono::high_resolution_clock::now();
    co_await vexio::async::sleep_for(3s);
    auto end = std::chrono::high_resolution_clock::now();
    auto delta_time =
        std::chrono::duration_cast<std::chrono::milliseconds>(end - begin);
    vexio::util::LOG_INFO("sleep_task3 end: {}", delta_time);
}

vexio::async::Task<> sleep_task2() {
    vexio::util::LOG_INFO("sleep_task2 begin");
    auto begin = std::chrono::high_resolution_clock::now();
    co_await vexio::async::sleep_for(2s);
    auto end = std::chrono::high_resolution_clock::now();
    auto delta_time =
        std::chrono::duration_cast<std::chrono::milliseconds>(end - begin);
    vexio::util::LOG_INFO("sleep_task2 end: {}", delta_time);
}

vexio::async::Task<> sleep_task1() {
    vexio::util::LOG_INFO("sleep_task1 begin");
    auto begin = std::chrono::high_resolution_clock::now();
    co_awaits sleep_task2();
    co_awaits sleep_task3();
    auto end = std::chrono::high_resolution_clock::now();
    auto delta_time =
        std::chrono::duration_cast<std::chrono::milliseconds>(end - begin);
    vexio::util::LOG_INFO("sleep_task1 end: {}", delta_time);
}

int main() {
    auto &loop = vexio::async::Loop::current();
    if (auto submitted = vexio::async::spawn(sleep_task1()); !submitted) {
        vexio::util::LOG_ERROR("spawn failed: {}", submitted.error().message());
        return 1;
    }
    if (auto result = loop.run_until_idle(); !result) {
        vexio::util::LOG_ERROR("Loop::run_until_idle failed: {}",
                               result.error().message());
        return 1;
    }
}
