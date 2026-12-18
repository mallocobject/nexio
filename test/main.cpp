#include "vexio/async/task.hpp"
#include "vexio/http/request.hpp"
#include "vexio/http/response.hpp"
#include "vexio/http/server.hpp"
#include "vexio/util/expected.hpp"
#include "vexio/vexio.hpp"
#include <print>

using namespace vexio;

// HTTP/1.1 200 OK
// Content-Type: text/html; charset=utf-8
// Content-Length: 13

// Hello, World!

int main() {
    util::set_log_threshold(util::LogLevel::INFO);
    http::Server server;
    auto exp = server
                   .get("/",
                        [](const http::Request &req)
                            -> async::Task<util::Expected<http::Response>> {
                            co_return http::Response{}
                                .with_status(200)
                                .content_type("text/html; charset=utf-8")
                                .with_body("Hello, World!");
                        })
                   .listen(8081)
                   .loop()
                   .start();

    if (!exp) {
        std::print("server exited, because {}", exp.error().message());
    }
}