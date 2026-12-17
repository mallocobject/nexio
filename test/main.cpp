#include "catch_amalgamated.hpp"
#include "vexio/async/task.hpp"
#include "vexio/util/expected.hpp"
#include "vexio/util/logger.hpp"
#include "vexio/util/noncopyable.hpp"
#include <iostream>
#include <print>
#include <type_traits>

using namespace std::chrono_literals;

TEST_CASE() {
    // vexio::util::set_log_path(LOG_PATH, "vexio", 100 * 1000 * 1000, 3s,
    // 1024);
    vexio::util::set_log_threshold(vexio::util::LogLevel::TRACE);

    vexio::util::LOG_TRACE("hello world");
    vexio::util::LOG_DEBUG("hello world");
    vexio::util::LOG_INFO("hello world");
    vexio::util::LOG_WARN("hello world");
    vexio::util::LOG_ERROR("hello world");
    vexio::util::LOG_FATAL("hello world");
}

class Task : vexio::util::noncopyable {
  public:
    Task() = default;
    ~Task() = default;

    Task(Task &&);
    Task &operator=(Task &&);
};

TEST_CASE() {
    STATIC_CHECK(std::is_default_constructible_v<Task>);
    STATIC_CHECK_FALSE(std::is_copy_constructible_v<Task>);
    STATIC_CHECK_FALSE(std::is_copy_assignable_v<Task>);
    STATIC_CHECK(std::is_move_constructible_v<Task>);
    STATIC_CHECK(std::is_move_assignable_v<Task>);
}

TEST_CASE() {
    vexio::async::Task<int>::promise_type tp;

    tp.return_value(65);
    CHECK(tp.result() == 65);

    vexio::async::Task<>::promise_type tp2;

    tp2.return_void();
    CHECK(tp2.result().has_value());

    STATIC_CHECK(
        std::is_same_v<decltype(tp.result()), vexio::util::Expected<int> &>);
    STATIC_CHECK(
        std::is_same_v<decltype(tp2.result()), vexio::util::Expected<> &>);
}
