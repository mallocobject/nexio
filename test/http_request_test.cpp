#include "nexio/http/parser.hpp"
#include <stdexcept>
#include <string_view>

namespace {
using nexio::http::detail::Parser;

void check(bool ok, const char *message) {
    if (!ok) {
        throw std::runtime_error(message);
    }
}

void test_case_preservation() {
    Parser parser;
    constexpr std::string_view input =
        "GET /User/AbC?UserId=XyZ&userid=abc HTTP/1.1\r\n"
        "AuThOrIzAtIoN: Bearer AbC123\r\n"
        "Cookie: Session=XyZ\r\n"
        "CoNnEcTiOn: Keep-Alive,\tClOsE \t\r\n\r\n";
    for (char c : input) {
        check(parser.feed({&c, 1}) == 1, "fragmented request failed");
    }
    check(parser.completed(), "incomplete request");
    const auto &req = parser.req;
    check(req.url_path == "/User/AbC", "path case changed");
    check(req.query("UserId") == "XyZ" && req.query("userid") == "abc",
          "query case changed");
    check(req.header("authorization") == "Bearer AbC123" &&
              req.header("cookie") == "Session=XyZ",
          "header names or values changed unexpectedly");
    check(req.header("connection") == "Keep-Alive,\tClOsE \t",
          "connection value changed");
    check(req.has_header_token("connection", "KEEP-ALIVE") &&
              req.has_header_token("connection", "close") && !req.keep_alive,
          "close must take precedence");
}

void test_connection_options() {
    Parser parser;
    auto verify = [&](std::string_view input, bool keep_alive) {
        parser.clear();
        check(parser.feed(input) == input.size() && parser.completed(),
              "request parsing failed");
        check(parser.req.keep_alive == keep_alive, "wrong connection policy");
    };
    verify("GET / HTTP/1.1\r\nConnection: Close\r\n\r\n", false);
    verify("GET / HTTP/1.1\r\n\r\n", true);
    verify("GET / HTTP/1.1\r\nConnection: , x-close, closed, \t\r\n\r\n", true);
    verify("GET / HTTP/1.1\r\nConnection: CLOSE\r\n"
           "connection: Keep-Alive\r\n\r\n",
           false);
    verify("GET / HTTP/1.0\r\n\r\n", false);
    verify("GET / HTTP/1.0\r\nConnection: Keep-Alive\r\n\r\n", true);
    verify("GET / HTTP/1.0\r\nConnection: keep-alive, close\r\n\r\n", false);
}
} // namespace

int main() {
    test_case_preservation();
    test_connection_options();
}
