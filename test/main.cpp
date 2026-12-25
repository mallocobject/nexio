#include <nexio/http/server.hpp>

using namespace nexio;

#include <chrono>
#include <nexio/async/sleep.hpp>
#include <nexio/async/when_any.hpp>
#include <nexio/http/server.hpp>
#include <string>
#include <string_view>
#include <utility>

using namespace nexio;
using namespace std::chrono_literals;

int main() {
    auto exp =
        http::Server::server()
            .get("/",
                 [](const http::Request &)
                     -> async::Task<util::Expected<http::Response>> {
                     co_return http::Response{}
                         .with_status(200)
                         .content_type("text/plain; charset=utf-8")
                         .with_body("Hello, World!");
                 })
            .post("/v1/chat",
                  [](const http::Request &req)
                      -> async::Task<util::Expected<http::Response>> {
                      if (req.body.empty()) {
                          co_return http::Response{}
                              .with_status(400)
                              .content_type("application/json")
                              .with_body(R"({"error":"empty prompt"})");
                      }

                      // 按值移动所需数据，避免在流式回调中悬空引用外层局部变量
                      std::string prompt = req.body;
                      co_return http::Response{}.with_sse(
                          [prompt = std::move(prompt)](http::SseWriter &sse)
                              -> async::Task<util::Expected<>> {
                              co_awaits sse.send_comment("keep-alive");

                              const std::string_view chunks[] = {prompt,
                                                                 "[DONE]"};
                              for (const auto chunk : chunks) {
                                  auto raced = co_await async::when_any(
                                      async::sleep_for(80ms),
                                      sse.wait_disconnect());
                                  if (!raced || raced->index() == 1) {
                                      // 客户端已断开或服务停止，立即中止后续生成
                                      co_return {};
                                  }
                                  co_awaits sse.send_data(chunk);
                              }
                              co_return {};
                          });
                  })
            .listen(8081)
            .loop(4)
            .start();
    return exp ? 0 : 1;
}