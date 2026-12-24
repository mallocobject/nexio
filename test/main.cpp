#include "nexio/async/task.hpp"
#include "nexio/http/request.hpp"
#include "nexio/http/response.hpp"
#include "nexio/http/server.hpp"
#include "nexio/nexio.hpp"
#include "nexio/util/expected.hpp"
#include <print>

using namespace nexio;

// HTTP/1.1 200 OK
// Content-Type: text/html; charset=utf-8
// Content-Length: 13

// Hello, World!

int main() {
    util::set_log_threshold(util::LogLevel::INFO);
    auto exp = http::Server::server()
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