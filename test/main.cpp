#include <chrono>
#include <nexio/async/runtime.hpp>
#include <nexio/async/sleep.hpp>
#include <nexio/async/when_any.hpp>
#include <nexio/http/server.hpp>
#include <nexio/util/logger.hpp>
#include <string_view>

namespace {
using namespace nexio;
using namespace std::chrono_literals;
using StreamTask = async::Task<util::Expected<>>;
using Reply = async::Task<util::Expected<http::Response>>;

Reply hello(const http::Request &) {
    co_return http::Response{}
        .with_status(200)
        .content_type("text/plain; charset=utf-8")
        .with_body("Hello, World!");
}

Reply chat(const http::Request &req) {
    if (req.body.empty()) {
        co_return http::Response{}
            .with_status(400)
            .content_type("application/json")
            .with_body(R"({"error":"empty prompt"})");
    }

    // 回调在路由协程返回后执行，按值保存需要回显的正文。
    co_return http::Response{}.with_sse(
        [prompt = req.body](http::SseWriter &sse) -> StreamTask {
            co_awaits sse.send_comment("keep-alive");
            const std::string_view messages[] = {prompt, "[DONE]"};
            for (auto message : messages) {
                auto winner = co_awaits async::when_any(async::sleep_for(80ms),
                                                        sse.wait_disconnect());
                if (winner.index() == 1) {
                    co_return {}; // 客户端已经断开
                }
                co_awaits sse.send_data(message);
            }
            co_return {};
        });
}

async::Task<util::Expected<>> gateway_main() {
    auto &server = http::Server::server();
    server.get("/", hello).post("/v1/chat", chat).listen(8081);
    co_return co_await server.serve();
}
} // namespace

int main() {
    auto result = nexio::async::Runtime::instance().run(gateway_main(), 4);
    if (!result) {
        nexio::util::LOG_ERROR("server failed: {}", result.error().message());
        return 1;
    }
    return 0;
}
