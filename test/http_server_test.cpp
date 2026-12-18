#include "vexio/http/server.hpp"
#include <functional>
#include <stdexcept>
#include <string>
#include <utility>

namespace {
using vexio::http::Request;
using vexio::http::Response;
using vexio::http::Server;
using vexio::util::Error;
using Reply = vexio::async::Task<vexio::util::Expected<Response>>;
using Handler = std::function<Reply(const Request &)>;

void check(bool ok, const char *message) {
    if (!ok) {
        throw std::runtime_error(message);
    }
}

void expect_error(Server &server, Error expected) {
    const auto result = server.start();
    check(!result && result.error() == vexio::util::make_error_code(expected),
          "start() did not return the first configuration error");
}

Reply ok(const Request &) {
    co_return Response{}.with_status(200);
}

void test_chaining() {
    Server server;
    Handler handler = [body = std::string{"hello"}](const Request &) -> Reply {
        co_return Response{}.with_status(200).with_body(body);
    };
    auto &configured = server.get("/users/:id", handler)
                           .post("/users/:id", ok)
                           .get("/users/:id", ok)
                           .loop(1);
    check(&configured == &server && handler,
          "chain moved the server or lvalue handler");
    // 通过后续配置错误确认前面的注册全部成功，无需启动监听。
    expect_error(configured.listen("bad", 80), Error::InvalidAddress);
}

void test_registration_errors() {
    Server conflict;
    Handler skipped = ok;
    conflict.get("/users/:id", ok)
        .get("/users/:name", ok)
        .post("/ignored", std::move(skipped))
        .listen("bad", 80);
    check(static_cast<bool>(skipped), "registration continued after a failure");
    expect_error(conflict, Error::InvalidRoute);

    Server invalid;
    expect_error(invalid.post("/files/*/tail", ok), Error::InvalidRoute);

    Server empty;
    expect_error(empty.get("/", Handler{}), Error::InvalidRoute);

    Server bad_address;
    expect_error(bad_address.listen("bad", 80).post("/", Handler{}),
                 Error::InvalidAddress);
}
} // namespace

int main() {
    test_chaining();
    test_registration_errors();
}
