#include <chrono>
#include <nexio/async/runtime.hpp>
#include <nexio/async/sleep.hpp>
#include <nexio/async/when_any.hpp>
#include <nexio/util/logger.hpp>
#include <variant>

using namespace nexio;
using namespace std::chrono_literals;

async::Task<int> answer() {
    co_return 42;
}

async::Task<util::Expected<int>> load_value() {
    co_awaits async::sleep_for(10ms);
    co_return co_await answer();
}

async::Task<> report_slow_task() {
    // 入口任务退出时会请求停止。取消后不再打印提醒。
    if (co_await async::sleep_for(100ms)) {
        util::LOG_WARN("still waiting");
    }
}

async::Task<util::Expected<>> app() {
    const auto token = co_await async::current_stop_token();
    co_await async::spawn(report_slow_task(), token);

    auto winner = co_awaits async::when_any(load_value(), async::sleep_for(1s));
    if (winner.index() == 1) {
        co_return util::Unexpected{util::make_error_code(util::Error::Timeout)};
    }
    util::LOG_INFO("answer = {}", std::get<0>(winner));
    co_return {};
}

int main() {
    auto result = async::Runtime::instance().run(app(), 4);
    if (!result) {
        util::LOG_ERROR("runtime failed: {}", result.error().message());
        return 1;
    }
    return 0;
}
