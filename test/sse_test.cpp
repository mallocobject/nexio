#include "nexio/async/loop.hpp"
#include "nexio/async/sleep.hpp"
#include "nexio/async/task.hpp"
#include "nexio/async/when_any.hpp"
#include "nexio/http/response.hpp"
#include "nexio/http/sender.hpp"
#include "nexio/http/server.hpp"
#include "nexio/http/sse.hpp"
#include "nexio/net/stream.hpp"
#include "nexio/tcp/address.hpp"
#include "nexio/tcp/socket.hpp"
#include "nexio/util/expected.hpp"
#include "nexio/util/unique_fd.hpp"
#include <atomic>
#include <charconv>
#include <chrono>
#include <csignal>
#include <cstdio>
#include <cstring>
#include <fcntl.h>
#include <poll.h>
#include <stdexcept>
#include <string>
#include <string_view>
#include <sys/socket.h>
#include <sys/wait.h>
#include <thread>
#include <type_traits>
#include <unistd.h>
#include <utility>

namespace {
using namespace std::chrono_literals;
using nexio::async::Task;
using nexio::async::detail::Loop;
using nexio::http::Request;
using nexio::http::Response;
using nexio::http::Server;
using nexio::http::SseWriter;
using nexio::http::detail::ResponseType;
using nexio::http::detail::Sender;
using nexio::net::Stream;
using nexio::tcp::Address;
using nexio::tcp::Socket;
using nexio::util::Error;
using nexio::util::Expected;
using nexio::util::UniqueFd;

static_assert(std::is_nothrow_move_constructible_v<Response>);
static_assert(std::is_nothrow_move_assignable_v<Response>);
static_assert(!std::is_copy_constructible_v<SseWriter>);
static_assert(!std::is_move_constructible_v<SseWriter>);

void check(bool ok, const char *message) {
    if (!ok) {
        throw std::runtime_error(message);
    }
}

template <typename T>
T require(Expected<T> result) {
    if (!result) {
        throw std::system_error(result.error());
    }
    return std::move(result).value();
}

void require(Expected<> result) {
    if (!result) {
        throw std::system_error(result.error());
    }
}

struct SocketPair {
    Stream server;
    UniqueFd peer;
};

SocketPair make_pair() {
    int fds[2]{-1, -1};
    check(::socketpair(
              AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0, fds) == 0,
          "socketpair failed");
    UniqueFd server_fd{fds[0]};
    UniqueFd peer_fd{fds[1]};
    return {require(Stream::create(std::move(server_fd))), std::move(peer_fd)};
}

std::string read_all_until_eof(int fd, int timeout_ms = 3000) {
    std::string out;
    char buf[4096];
    const auto deadline = std::chrono::steady_clock::now() +
                          std::chrono::milliseconds(timeout_ms);
    while (true) {
        const auto remaining =
            std::chrono::duration_cast<std::chrono::milliseconds>(
                deadline - std::chrono::steady_clock::now())
                .count();
        check(remaining > 0, "timed out reading until EOF");
        pollfd pfd{fd, POLLIN, 0};
        const int rc = ::poll(&pfd, 1, static_cast<int>(remaining));
        check(rc == 1, "poll failed waiting for peer data");
        const ssize_t n = ::read(fd, buf, sizeof(buf));
        if (n > 0) {
            out.append(buf, static_cast<std::size_t>(n));
            continue;
        }
        if (n == 0) {
            return out;
        }
        if (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK) {
            continue;
        }
        throw std::runtime_error("read failed");
    }
}

std::string
read_until_contains(int fd, std::string_view marker, int timeout_ms = 3000) {
    std::string out;
    char buf[4096];
    const auto deadline = std::chrono::steady_clock::now() +
                          std::chrono::milliseconds(timeout_ms);
    while (out.find(marker) == std::string::npos) {
        const auto remaining =
            std::chrono::duration_cast<std::chrono::milliseconds>(
                deadline - std::chrono::steady_clock::now())
                .count();
        check(remaining > 0, "timed out waiting for marker");
        pollfd pfd{fd, POLLIN, 0};
        const int rc = ::poll(&pfd, 1, static_cast<int>(remaining));
        check(rc == 1, "poll failed waiting for marker");
        const ssize_t n = ::read(fd, buf, sizeof(buf));
        if (n > 0) {
            out.append(buf, static_cast<std::size_t>(n));
            continue;
        }
        if (n == 0) {
            break;
        }
        if (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK) {
            continue;
        }
        throw std::runtime_error("read failed");
    }
    return out;
}

void write_all(int fd, std::string_view data) {
    std::size_t off = 0;
    while (off < data.size()) {
        const ssize_t n = ::write(fd, data.data() + off, data.size() - off);
        if (n > 0) {
            off += static_cast<std::size_t>(n);
            continue;
        }
        if (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK) {
            pollfd pfd{fd, POLLOUT, 0};
            check(::poll(&pfd, 1, 3000) == 1, "poll failed waiting to write");
            continue;
        }
        throw std::runtime_error("write failed");
    }
}

std::string decode_chunked(std::string_view encoded) {
    std::string out;
    std::size_t pos = 0;
    while (true) {
        const auto crlf = encoded.find("\r\n", pos);
        check(crlf != std::string_view::npos, "missing chunk size CRLF");
        const auto hex = encoded.substr(pos, crlf - pos);
        std::size_t len = 0;
        const auto [ptr, ec] =
            std::from_chars(hex.data(), hex.data() + hex.size(), len, 16);
        check(ec == std::errc{} && ptr == hex.data() + hex.size(),
              "invalid chunk size hex");
        pos = crlf + 2;
        if (len == 0) {
            check(encoded.substr(pos) == "\r\n",
                  "missing terminating CRLF after 0-chunk");
            return out;
        }
        check(pos + len + 2 <= encoded.size(), "truncated chunk payload");
        out.append(encoded.substr(pos, len));
        pos += len;
        check(encoded.substr(pos, 2) == "\r\n", "missing chunk trailing CRLF");
        pos += 2;
    }
}

void test_response_headers_and_mode_switch() {
    auto res = Response{}.with_sse(
        [](SseWriter &) -> Task<Expected<>> { co_return {}; });
    check(res.type == ResponseType::Stream, "with_sse must set Stream type");
    const auto head = res.to_head_string();
    check(head.starts_with("HTTP/1.1 200 OK\r\n"), "wrong SSE status line");
    check(head.find("content-type: text/event-stream; charset=utf-8\r\n") !=
              std::string::npos,
          "missing SSE content-type");
    check(head.find("cache-control: no-cache\r\n") != std::string::npos,
          "missing cache-control");
    check(head.find("x-accel-buffering: no\r\n") != std::string::npos,
          "missing x-accel-buffering");
    check(head.find("transfer-encoding: chunked\r\n") != std::string::npos,
          "missing transfer-encoding: chunked");
    check(head.find("content-length:") == std::string::npos,
          "chunked response must not include content-length");

    // 切换回 Body 后不应残留 transfer-encoding，且应恢复 content-length。
    res.with_body("fallback");
    check(res.type == ResponseType::Body && !res.stream_handler,
          "with_body must clear stream state");
    const auto body_head = res.to_head_string();
    check(body_head.find("transfer-encoding:") == std::string::npos,
          "body response must not emit transfer-encoding");
    check(body_head.find("content-length: 8\r\n") != std::string::npos,
          "body response missing content-length");

    // 切回 Stream 后清除 body 并支持 clear()。
    res.with_stream([](SseWriter &) -> Task<Expected<>> { co_return {}; });
    check(res.type == ResponseType::Stream && res.body.empty(),
          "with_stream must clear body");
    res.clear();
    check(res.type == ResponseType::Body && !res.stream_handler,
          "clear must reset stream_handler");
}

void test_sse_writer_framing_and_validation() {
    auto pair = make_pair();
    Expected<bool> send_result;
    bool finished_checks_ok = false;

    auto res = Response{}.keep_alive(true).with_sse(
        [&](SseWriter &sse) -> Task<Expected<>> {
            // 空 chunk 不得提前发出 0\r\n\r\n。
            co_awaits sse.write_chunk("");
            // 单行零分配路径。
            co_awaits sse.send_data("hello");
            // 空 data 载荷。
            co_awaits sse.send_data("");
            // 多行 + CRLF + 尾随换行。
            co_awaits sse.send_data("line1\r\nline2\n\nline3\n");
            // 完整事件（event + id + retry + 多行 data）。
            co_awaits sse.send_event("delta", "a\rb", "evt-1", 1500);
            // 单行注释与多行注释。
            co_awaits sse.send_comment("keep-alive");
            co_awaits sse.send_comment("c1\nc2");

            // 非法 event/id 字段必须被拒绝。
            auto bad_event = co_await sse.send_event("bad\nevent", "x");
            auto bad_id_nl = co_await sse.send_event("ok", "x", "1\r2");
            auto bad_id_nul =
                co_await sse.send_event("ok", "x", std::string_view{"1\0x", 3});
            check(!bad_event &&
                      bad_event.error() ==
                          nexio::util::make_error_code(Error::InvalidOperation),
                  "event with newline must fail");
            check(!bad_id_nl &&
                      bad_id_nl.error() ==
                          nexio::util::make_error_code(Error::InvalidOperation),
                  "id with newline must fail");
            check(!bad_id_nul &&
                      bad_id_nul.error() ==
                          nexio::util::make_error_code(Error::InvalidOperation),
                  "id with NUL must fail");

            // 显式 finish 幂等，之后再次写入必须拒绝。
            co_awaits sse.finish();
            co_awaits sse.finish();
            auto after_finish = co_await sse.send_data("late");
            auto chunk_after_finish = co_await sse.write_chunk("late");
            check(!after_finish &&
                      after_finish.error() ==
                          nexio::util::make_error_code(Error::InvalidOperation),
                  "send_data after finish must fail");
            check(!chunk_after_finish &&
                      chunk_after_finish.error() ==
                          nexio::util::make_error_code(Error::InvalidOperation),
                  "write_chunk after finish must fail");
            finished_checks_ok = sse.finished() && !sse.should_close();
            co_return {};
        });

    auto runner = [&]() -> Task<> {
        send_result = co_await Sender::send(pair.server, res);
        pair.server.read_fd.reset();
        pair.server.write_fd.reset();
    };

    require(nexio::async::spawn(runner()));
    require(Loop::current().run_until_idle());

    check(finished_checks_ok, "writer finish state check failed");
    check(send_result && *send_result, "normal SSE should allow keep-alive");

    const auto raw = read_all_until_eof(pair.peer.get());
    const auto sep = raw.find("\r\n\r\n");
    check(sep != std::string::npos, "missing HTTP header separator");
    const auto head = raw.substr(0, sep + 4);
    const auto body = decode_chunked(std::string_view{raw}.substr(sep + 4));

    check(head.find("transfer-encoding: chunked\r\n") != std::string::npos,
          "wire response missing chunked header");
    check(head.find("content-length:") == std::string::npos,
          "wire response must not have content-length");

    const std::string expected =
        "data: hello\n\n"
        "data: \n\n"
        "data: line1\ndata: line2\ndata: \ndata: line3\ndata: \n\n"
        "event: delta\nid: evt-1\nretry: 1500\ndata: a\ndata: b\n\n"
        ": keep-alive\n\n"
        ": c1\n: c2\n\n";
    check(body == expected, "decoded SSE payload mismatch");
}

void test_mid_stream_error_omits_zero_chunk() {
    auto pair = make_pair();
    Expected<bool> send_result;

    auto res = Response{}.with_sse([](SseWriter &sse) -> Task<Expected<>> {
        co_awaits sse.send_data("part-1");
        co_return nexio::util::Unexpected{
            nexio::util::make_error_code(Error::BrokenPipe)};
    });

    auto runner = [&]() -> Task<> {
        send_result = co_await Sender::send(pair.server, res);
        pair.server.read_fd.reset();
        pair.server.write_fd.reset();
    };

    require(nexio::async::spawn(runner()));
    require(Loop::current().run_until_idle());

    check(!send_result && send_result.error() ==
                              nexio::util::make_error_code(Error::BrokenPipe),
          "stream handler error must propagate");

    const auto raw = read_all_until_eof(pair.peer.get());
    const auto sep = raw.find("\r\n\r\n");
    check(sep != std::string::npos, "missing header separator");
    const auto chunked = raw.substr(sep + 4);
    check(chunked == "e\r\ndata: part-1\n\n\r\n",
          "mid-stream error must not emit terminating 0-chunk");
}

void test_wait_disconnect_with_when_any() {
    auto pair = make_pair();
    Expected<bool> send_result;
    bool saw_disconnect = false;
    bool writer_marked_disconnected = false;

    auto res = Response{}.keep_alive(true).with_sse(
        [&](SseWriter &sse) -> Task<Expected<>> {
            co_awaits sse.send_data("first");
            auto raced = co_await nexio::async::when_any(
                nexio::async::sleep_for(5s), sse.wait_disconnect());
            if (!raced) {
                co_return nexio::util::Unexpected{raced.error()};
            }
            saw_disconnect = (raced->index() == 1);
            writer_marked_disconnected =
                sse.disconnected() && sse.should_close();
            co_return {};
        });

    auto server_task = [&]() -> Task<> {
        send_result = co_await Sender::send(pair.server, res);
        pair.server.read_fd.reset();
        pair.server.write_fd.reset();
    };

    auto peer_task = [&]() -> Task<> {
        co_await nexio::async::sleep_for(20ms);
        // 模拟客户端在收到首个 chunk 后发送冗余数据并断开连接。
        write_all(pair.peer.get(), "ignored");
        co_await nexio::async::sleep_for(10ms);
        pair.peer.reset();
    };

    require(nexio::async::spawn(server_task()));
    require(nexio::async::spawn(peer_task()));
    require(Loop::current().run_until_idle());

    check(saw_disconnect && writer_marked_disconnected,
          "wait_disconnect did not trigger on peer close");
    check(send_result && !*send_result,
          "disconnected SSE stream must tell Server not to keep-alive");
}

std::uint16_t pick_free_port() {
    UniqueFd fd{require(Socket::socket())};
    require(Socket::set_reuse_addr(fd));
    require(Socket::bind(fd, Address{0}));
    return require(Socket::get_socket_name(fd)).port();
}

UniqueFd connect_loopback(std::uint16_t port) {
    const auto addr = Address{port}.to_sockaddr_in();
    const auto deadline = std::chrono::steady_clock::now() + 3s;
    while (std::chrono::steady_clock::now() < deadline) {
        UniqueFd fd{::socket(AF_INET, SOCK_STREAM | SOCK_CLOEXEC, 0)};
        check(fd.get() >= 0, "socket failed");
        if (::connect(fd.get(),
                      reinterpret_cast<const sockaddr *>(&addr),
                      sizeof(addr)) == 0) {
            return fd;
        }
        std::this_thread::sleep_for(10ms);
    }
    throw std::runtime_error("timed out connecting to test HTTP server");
}

void test_http_server_sse_end_to_end() {
    const std::uint16_t port = pick_free_port();
    int notify_pipe[2]{-1, -1};
    check(::pipe2(notify_pipe, O_CLOEXEC) == 0, "pipe2 failed");

    std::fflush(nullptr);
    const pid_t child = ::fork();
    check(child >= 0, "fork failed");

    if (child == 0) {
        ::close(notify_pipe[0]);
        const int notify_wr = notify_pipe[1];
        auto &server = Server::server();
        auto result =
            server
                .get("/ping",
                     [](const Request &) -> Task<Expected<Response>> {
                         co_return Response{}
                             .with_status(200)
                             .content_type("text/plain")
                             .with_body("pong");
                     })
                .post("/v1/chat",
                      [](const Request &req) -> Task<Expected<Response>> {
                          if (req.body.empty()) {
                              co_return Response{}
                                  .with_status(400)
                                  .content_type("application/json")
                                  .with_body(R"({"error":"empty"})");
                          }
                          std::string prompt = req.body;
                          co_return Response{}.with_sse(
                              [prompt = std::move(prompt)](
                                  SseWriter &sse) -> Task<Expected<>> {
                                  co_awaits sse.send_comment("start");
                                  co_awaits sse.send_event(
                                      "token", prompt, "1");
                                  co_awaits sse.send_data("[DONE]");
                                  co_return {};
                              });
                      })
                .get("/stream-cancel",
                     [notify_wr](const Request &) -> Task<Expected<Response>> {
                         co_return Response{}.with_sse(
                             [notify_wr](SseWriter &sse) -> Task<Expected<>> {
                                 co_awaits sse.send_data("ready");
                                 auto raced = co_await nexio::async::when_any(
                                     nexio::async::sleep_for(10s),
                                     sse.wait_disconnect());
                                 if (raced && raced->index() == 1) {
                                     const char mark = 'D';
                                     if (::write(notify_wr, &mark, 1) != 1) {
                                         co_return {};
                                     }
                                 }
                                 co_return {};
                             });
                     })
                .listen("127.0.0.1", port)
                .loop(2)
                .start();
        ::close(notify_wr);
        ::_exit(result ? 0 : 1);
    }

    ::close(notify_pipe[1]);
    UniqueFd notify_rd{notify_pipe[0]};

    auto stop_child = [&] {
        ::kill(child, SIGTERM);
        int status = 0;
        (void)::waitpid(child, &status, 0);
    };

    try {
        // 1. POST 空 body 走普通 400 JSON 错误返回，随后同一 keep-alive 连接发
        // POST SSE，再复用发 GET /ping。
        {
            UniqueFd client = connect_loopback(port);

            write_all(client.get(),
                      "POST /v1/chat HTTP/1.1\r\n"
                      "Host: localhost\r\n"
                      "Content-Length: 0\r\n"
                      "Connection: keep-alive\r\n\r\n");
            const auto err_resp =
                read_until_contains(client.get(), R"({"error":"empty"})");
            check(err_resp.starts_with("HTTP/1.1 400 Bad Request\r\n"),
                  "empty body should return 400");

            constexpr std::string_view payload = R"({"prompt":"hi"})";
            const std::string sse_req = "POST /v1/chat HTTP/1.1\r\n"
                                        "Host: localhost\r\n"
                                        "Content-Length: " +
                                        std::to_string(payload.size()) +
                                        "\r\nConnection: keep-alive\r\n\r\n" +
                                        std::string{payload};
            write_all(client.get(), sse_req);
            const auto sse_raw =
                read_until_contains(client.get(), "\r\n0\r\n\r\n");
            const auto sep = sse_raw.find("\r\n\r\n");
            check(sep != std::string::npos, "missing SSE header separator");
            const auto sse_head = sse_raw.substr(0, sep + 4);
            check(sse_head.starts_with("HTTP/1.1 200 OK\r\n"),
                  "expected 200 OK for POST SSE");
            check(sse_head.find("transfer-encoding: chunked\r\n") !=
                      std::string::npos,
                  "POST SSE missing chunked header");
            check(sse_head.find("content-length:") == std::string::npos,
                  "POST SSE must not have content-length");
            const auto decoded =
                decode_chunked(std::string_view{sse_raw}.substr(sep + 4));
            check(decoded ==
                      ": start\n\n"
                      "event: token\nid: 1\ndata: {\"prompt\":\"hi\"}\n\n"
                      "data: [DONE]\n\n",
                  "POST SSE decoded events mismatch");

            // 有限 SSE 正常结束后，keep-alive 连接可继续处理下一个普通请求。
            write_all(client.get(),
                      "GET /ping HTTP/1.1\r\n"
                      "Host: localhost\r\n"
                      "Connection: close\r\n\r\n");
            const auto ping_raw = read_all_until_eof(client.get());
            check(ping_raw.starts_with("HTTP/1.1 200 OK\r\n") &&
                      ping_raw.ends_with("\r\n\r\npong"),
                  "keep-alive reuse after SSE failed");
        }

        // 分块 POST 和下一条 GET 一起发送，验证解码结果与请求边界。
        {
            UniqueFd client = connect_loopback(port);
            write_all(client.get(),
                      "POST /v1/chat HTTP/1.1\r\nHost: localhost\r\n"
                      "Transfer-Encoding: chunked\r\n\r\n"
                      "3;tag=first\r\nhel\r\n2\r\nlo\r\n0\r\nX-End: yes\r\n\r\n"
                      "GET /ping HTTP/1.1\r\nHost: localhost\r\n"
                      "Connection: close\r\n\r\n");
            const auto raw = read_all_until_eof(client.get());
            check(raw.starts_with("HTTP/1.1 200 OK\r\n") &&
                      raw.contains("data: hello\n\n") &&
                      raw.contains("\r\n0\r\n\r\nHTTP/1.1 200 OK\r\n") &&
                      raw.ends_with("\r\n\r\npong"),
                  "pipelined chunked POST and GET failed");
        }

        // GET SSE 推流中途客户端断开，服务端通过 wait_disconnect()
        // 立即感知。
        {
            UniqueFd client = connect_loopback(port);
            write_all(client.get(),
                      "GET /stream-cancel HTTP/1.1\r\n"
                      "Host: localhost\r\n"
                      "Connection: keep-alive\r\n\r\n");
            const auto first =
                read_until_contains(client.get(), "data: ready\n\n");
            check(first.find("data: ready\n\n") != std::string::npos,
                  "did not receive initial SSE chunk");

            // 主动断开客户端连接。
            client.reset();

            pollfd pfd{notify_rd.get(), POLLIN, 0};
            check(::poll(&pfd, 1, 2000) == 1,
                  "server did not detect SSE client disconnect in time");
            char mark = 0;
            check(::read(notify_rd.get(), &mark, 1) == 1 && mark == 'D',
                  "unexpected disconnect notification byte");
        }
    } catch (...) {
        stop_child();
        throw;
    }

    stop_child();
}
} // namespace

int main() {
    test_response_headers_and_mode_switch();
    test_sse_writer_framing_and_validation();
    test_mid_stream_error_omits_zero_chunk();
    test_wait_disconnect_with_when_any();
    test_http_server_sse_end_to_end();
}
