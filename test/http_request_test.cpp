#include "check.hpp"
#include "nexio/http/parser.hpp"
#include <string>
#include <string_view>

namespace {
using nexio::http::detail::Parser;
using nexio::test::check;
using namespace std::string_view_literals;

constexpr auto chunked_head =
    "POST /upload HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n"sv;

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

void test_header_boundaries() {
    Parser parser;
    const std::string value(Parser::kMaxHeaderValueLen - 7, 'x');
    const auto input =
        "POST / HTTP/1.1\r\nConnection: " + value +
        "\r\nConnection: close\r\nContent-Length: \t3 \t\r\n\r\nabc";
    for (char c : input) {
        check(parser.feed({&c, 1}) == 1, "fragmented header at length limit");
    }
    check(parser.completed() && !parser.req.keep_alive &&
              parser.req.body == "abc",
          "combined connection or padded content length parsed incorrectly");

    parser.clear();
    check(!parser.feed("GET / HTTP/1.1\r\nConnection: " + value +
                       "x\r\nConnection: close\r\n\r\n"),
          "combined connection value exceeded length limit");
    parser.clear();
    check(parser.feed("GET / HTTP/1.1\r\nX: ") &&
              parser.feed(std::string(Parser::kMaxHeaderValueLen, 'a')) &&
              !parser.feed("b"),
          "fragmented header value exceeded length limit");
}

void test_chunked_fragments() {
    constexpr auto request =
        "POST /upload?debug HTTP/1.1\r\n"
        "Transfer-Encoding: \tChUnKeD \t\r\nX-ID: original\r\n\r\n"
        "a ; tag = \"a;\\\"b\";flag;v=test\r\n0123456789\r\n"
        "0B\r\nA\0B\r\n0\r\n\r\nZ\r\n"
        "00;end\r\nX-ID: trailer\r\nX-Extra: ignored\r\n\r\n"sv;
    auto verify = [](const Parser &p) {
        check(p.completed() && p.req.keep_alive, "chunked request incomplete");
        check(p.req.body == "0123456789A\0B\r\n0\r\n\r\nZ"sv,
              "chunked binary body changed");
        check(p.req.query("debug") == "" &&
                  p.req.header("x-id") == "original" &&
                  !p.req.header("x-extra"),
              "query or trailers changed request headers");
    };
    Parser p;
    for (size_t i = 0; i < request.size(); ++i) {
        check(!p.completed() && p.feed(request.substr(i, 1)) == 1,
              "failed to consume fragmented chunked request");
    }
    verify(p);

    for (size_t split = 0; split <= request.size(); ++split) {
        p.clear();
        check(p.feed(request.substr(0, split)) == split &&
                  p.feed(request.substr(split)) == request.size() - split,
              "chunked request failed at a split boundary");
        verify(p);
    }
}

void test_chunked_pipeline() {
    nexio::tcp::Buffer buf;
    constexpr auto next =
        "POST /next HTTP/1.1\r\nContent-Length: 3\r\n\r\nabc"sv;
    buf.append(chunked_head);
    buf.append("5\r\nHello\r\n6\r\n World\r\n0\r\n\r\n");
    buf.append(next);
    Parser p;
    check(p.parse(buf) && p.completed() && p.req.body == "Hello World" &&
              buf.peek_string() == next,
          "chunked request consumed the next request");
    p.clear();
    check(p.parse(buf) && p.completed() && p.req.body == "abc" &&
              buf.readable_bytes() == 0,
          "content-length request after chunked failed");
    p.clear();
    check(p.feed(chunked_head) && p.feed("0\r\n") && !p.completed() &&
              p.feed("\r\n") == 2 && p.completed() && p.req.body.empty(),
          "empty chunked body ended at the wrong boundary");
}

void test_invalid_framing() {
    for (auto headers : {
             "Transfer-Encoding: chunked\r\nContent-Length: 3",
             "Content-Length: 0\r\nTransfer-Encoding: chunked",
             "Content-Length: 1\r\nContent-Length: 2",
             "Transfer-Encoding: chunked\r\ntransfer-encoding: chunked",
             "Transfer-Encoding: gzip, chunked",
             "Transfer-Encoding: chunked, gzip",
             "Transfer-Encoding: chunked, chunked",
             "Transfer-Encoding : chunked",
             "Transfer-Encoding:",
         }) {
        check(!Parser{}.feed(std::string{"POST / HTTP/1.1\r\n"} + headers +
                             "\r\n\r\n"),
              "accepted invalid request framing");
    }
    check(
        !Parser{}.feed("POST / HTTP/1.0\r\nTransfer-Encoding: chunked\r\n\r\n"),
        "accepted HTTP/1.0 chunked request");

    for (auto body : {
             "\r\n",
             "-1\r\n",
             "0x1\r\n",
             "G\r\n",
             "1x\r\n",
             "10000000000000000\r\n",
             "A00001\r\n",
             "1\n",
             "1\rX",
             "1\r\nx\n",
             "1\r\nx\rX",
             "1;\r\n",
             "1;foo=\r\n",
             "1;foo=\"unfinished\r\n",
             "1;foo=\"a\"b\r\n",
             "0\r\nBad Name: x\r\n",
             "0\r\nNoColon\r\n",
             "0\r\n\rX",
             "0\r\nContent-Length: 3\r\n",
             "0\r\nTransfer-Encoding: x\r\n",
         }) {
        Parser p;
        check(p.feed(chunked_head) && !p.feed(body),
              "accepted invalid chunk or trailer");
    }
}

void test_chunked_limits() {
    Parser p;
    auto reset = [&] {
        p.clear();
        check(p.feed(chunked_head) == chunked_head.size(), "bad chunked head");
    };
    reset();
    check(!p.feed(std::string(Parser::kMaxChunkLineLen + 1, '0')),
          "chunk size line length limit ignored");
    reset();
    const auto chunk = "1;" + std::string(1022, 'a') + "\r\nx\r\n";
    for (int i = 0; i < 16; ++i) {
        check(p.feed(chunk) == chunk.size(), "valid extension rejected");
    }
    check(!p.feed(chunk), "cumulative chunk extension limit ignored");
    reset();
    check(p.feed("0\r\n") == 3, "zero chunk rejected");
    for (size_t i = 0; i < Parser::kMaxHeaderCount; ++i) {
        check(p.feed("X: y\r\n") == 6, "valid trailer rejected");
    }
    check(!p.feed("X: y\r\n"), "trailer field count limit ignored");
    reset();
    const auto trailer = "X:" + std::string(4092, 'a') + "\r\n";
    check(p.feed("0\r\n") == 3, "zero chunk rejected");
    for (int i = 0; i < 4; ++i) {
        check(p.feed(trailer) == trailer.size(), "valid trailer rejected");
    }
    check(!p.feed("X: y\r\n"), "trailer byte limit ignored");

    reset();
    const std::string block(1024 * 1024, 'x');
    for (int i = 0; i < 10; ++i) {
        check(p.feed("100000\r\n") && p.feed(block) == block.size() &&
                  p.feed("\r\n"),
              "valid chunk rejected within body limit");
    }
    check(p.req.body.size() == Parser::kMaxBodyLen && !p.feed("1\r\n"),
          "cumulative decoded body limit ignored");
}
} // namespace

int main() {
    test_case_preservation();
    test_connection_options();
    test_header_boundaries();
    test_chunked_fragments();
    test_chunked_pipeline();
    test_invalid_framing();
    test_chunked_limits();
}
