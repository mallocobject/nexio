#include "nexio/async/runtime.hpp"
#include "nexio/http/server.hpp"
#include <cstdio>
#include <functional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <sys/wait.h>
#include <type_traits>
#include <unistd.h>
#include <utility>

namespace {
using nexio::async::Runtime;
using nexio::async::Task;
using nexio::http::Request;
using nexio::http::Response;
using nexio::http::Server;
using nexio::util::Error;
using nexio::util::Expected;
using Reply = Task<Expected<Response>>;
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
    const auto served = Runtime::instance().run(server.serve());
    check(!served && served.error() == nexio::util::make_error_code(expected),
          "serve() did not return the first configuration error");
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
                           .get("/users/:id", ok);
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

Task<> test_router_path_normalization() {
    nexio::http::detail::Router router;
    auto echo_path = [](std::string prefix) {
        return [prefix = std::move(prefix)](const Request &req) -> Reply {
            co_return Response{}.with_status(200).with_body(prefix +
                                                            req.url_path);
        };
    };
    check(router.add("GET", "/", echo_path("root:")) &&
              router.add("GET", "/admin", echo_path("admin:")) &&
              router.add("GET", "/public/*", echo_path("public:")) &&
              router.add("GET",
                         "/files/:name",
                         [](const Request &req) -> Reply {
                             const auto name = req.path("name").value_or("");
                             co_return Response{}.with_status(200).with_body(
                                 std::string{name} + "|" + req.url_path);
                         }),
          "router setup failed");

    const struct {
        const char *path;
        std::string_view normalized;
        std::string_view body;
    } cases[]{
        {"/public/../admin", "/admin", "admin:/admin"},
        {"/public/../../etc/passwd", "/etc/passwd", "Not Found"},
        {"/../../", "/", "root:/"},
        {"/public/./a//b/../c/", "/public/a/c", "public:/public/a/c"},
        {"/files/..hidden", "/files/..hidden", "..hidden|/files/..hidden"},
        {"/files/.../", "/files/...", "...|/files/..."},
    };
    for (const auto &[path, normalized, body] : cases) {
        Request req;
        req.method = "GET";
        req.url_path = path;
        auto response = co_await router.dispatch(req);
        check(response && req.url_path == normalized && response->body == body,
              path);
    }
}
} // namespace

int main() {
    check(Runtime::instance().run(test_router_path_normalization()).has_value(),
          "router test runtime failed");
    run_isolated(test_chaining);
    run_isolated(test_conflict_error);
    run_isolated(test_invalid_wildcard_error);
    run_isolated(test_empty_handler_error);
    run_isolated(test_bad_address_error);
}
