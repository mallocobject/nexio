#include "nexio/async/loop.hpp"
#include "nexio/http/server.hpp"
#include <cstdio>
#include <functional>
#include <stdexcept>
#include <string>
#include <sys/wait.h>
#include <type_traits>
#include <unistd.h>
#include <utility>

namespace {
using nexio::http::Request;
using nexio::http::Response;
using nexio::http::Server;
using nexio::util::Error;
using Reply = nexio::async::Task<nexio::util::Expected<Response>>;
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
    check(!result && result.error() == nexio::util::make_error_code(expected),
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

void test_router_path_normalization() {
    using nexio::http::detail::Router;
    Router router;
    check(router.add("GET",
                     "/",
                     [](const Request &req) -> Reply {
                         co_return Response{}.with_status(200).with_body(
                             "root:" + req.url_path);
                     }) &&
              router.add("GET",
                         "/admin",
                         [](const Request &req) -> Reply {
                             co_return Response{}.with_status(200).with_body(
                                 "admin:" + req.url_path);
                         }) &&
              router.add("GET",
                         "/public/*",
                         [](const Request &req) -> Reply {
                             co_return Response{}.with_status(200).with_body(
                                 "public:" + req.url_path);
                         }) &&
              router.add("GET",
                         "/files/:name",
                         [](const Request &req) -> Reply {
                             const auto name = req.path("name").value_or("");
                             co_return Response{}.with_status(200).with_body(
                                 std::string{name} + "|" + req.url_path);
                         }),
          "router setup failed");

    auto run_dispatch = [&](std::string raw_path) {
        Request req;
        req.method = "GET";
        req.url_path = std::move(raw_path);
        nexio::util::Expected<Response> out;
        auto task = [&]() -> nexio::async::Task<> {
            out = co_await router.dispatch(req);
        };
        auto spawned = nexio::async::spawn(task());
        check(static_cast<bool>(spawned), "spawn failed");
        auto ran = nexio::async::detail::Loop::current().run_until_idle();
        check(static_cast<bool>(ran), "loop run failed");
        check(static_cast<bool>(out), "dispatch returned error");
        return std::pair{std::move(req.url_path), std::move(out->body)};
    };

    auto [p1, b1] = run_dispatch("/public/../admin");
    check(p1 == "/admin" && b1 == "admin:/admin",
          "traversal bypassed /public/* instead of routing to /admin");

    auto [p2, b2] = run_dispatch("/public/../../etc/passwd");
    check(p2 == "/etc/passwd" && b2 == "Not Found",
          "parent traversal escaped root or matched /public/*");

    auto [p3, b3] = run_dispatch("/../../");
    check(p3 == "/" && b3 == "root:/", "root clamping failed");

    auto [p4, b4] = run_dispatch("/public/./a//b/../c/");
    check(p4 == "/public/a/c" && b4 == "public:/public/a/c",
          "dot and slash normalization failed");

    auto [p5, b5] = run_dispatch("/files/..hidden");
    check(p5 == "/files/..hidden" && b5 == "..hidden|/files/..hidden",
          "segment starting with dots was corrupted");

    auto [p6, b6] = run_dispatch("/files/.../");
    check(p6 == "/files/..." && b6 == "...|/files/...",
          "triple-dot segment was corrupted");
}
} // namespace

int main() {
    test_router_path_normalization();
    run_isolated(test_chaining);
    run_isolated(test_conflict_error);
    run_isolated(test_invalid_wildcard_error);
    run_isolated(test_empty_handler_error);
    run_isolated(test_bad_address_error);
}
