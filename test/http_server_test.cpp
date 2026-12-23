#include "vexio/http/server.hpp"
#include <cstdio>
#include <functional>
#include <stdexcept>
#include <string>
#include <sys/wait.h>
#include <type_traits>
#include <unistd.h>
#include <utility>

namespace {
using vexio::http::Request;
using vexio::http::Response;
using vexio::http::Server;
using vexio::util::Error;
using Reply = vexio::async::Task<vexio::util::Expected<Response>>;
using Handler = std::function<Reply(const Request &)>;

static_assert(!std::is_default_constructible_v<Server>);
static_assert(!std::is_copy_constructible_v<Server>);
static_assert(!std::is_move_constructible_v<Server>);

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

void run_isolated(void (*fn)()) {
    std::fflush(nullptr);
    const auto child = ::fork();
    check(child >= 0, "fork failed");
    if (child == 0) {
        try {
            fn();
        } catch (const std::exception &e) {
            std::fprintf(stderr, "%s\n", e.what());
            ::_exit(1);
        } catch (...) {
            ::_exit(1);
        }
        ::_exit(0);
    }
    int status = 0;
    check(::waitpid(child, &status, 0) == child && WIFEXITED(status) &&
              WEXITSTATUS(status) == 0,
          "isolated singleton server test failed");
}

void test_chaining() {
    auto &server = Server::server();
    Handler handler = [body = std::string{"hello"}](const Request &) -> Reply {
        co_return Response{}.with_status(200).with_body(body);
    };
    auto &configured = server.get("/users/:id", handler)
                           .post("/users/:id", ok)
                           .get("/users/:id", ok)
                           .loop(1);
    check(&configured == &server && &server == &Server::server() && handler,
          "chain moved the server or lvalue handler");
    // 通过后续配置错误确认前面的注册全部成功，无需启动监听。
    expect_error(configured.listen("bad", 80), Error::InvalidAddress);
}

void test_conflict_error() {
    auto &conflict = Server::server();
    Handler skipped = ok;
    conflict.get("/users/:id", ok)
        .get("/users/:name", ok)
        .post("/ignored", std::move(skipped))
        .listen("bad", 80);
    check(static_cast<bool>(skipped), "registration continued after a failure");
    expect_error(conflict, Error::InvalidRoute);
}

void test_invalid_wildcard_error() {
    expect_error(Server::server().post("/files/*/tail", ok),
                 Error::InvalidRoute);
}

void test_empty_handler_error() {
    expect_error(Server::server().get("/", Handler{}), Error::InvalidRoute);
}

void test_bad_address_error() {
    expect_error(Server::server().listen("bad", 80).post("/", Handler{}),
                 Error::InvalidAddress);
}
} // namespace

int main() {
    run_isolated(test_chaining);
    run_isolated(test_conflict_error);
    run_isolated(test_invalid_wildcard_error);
    run_isolated(test_empty_handler_error);
    run_isolated(test_bad_address_error);
}
