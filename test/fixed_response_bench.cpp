#include "nexio/async/io.hpp"
#include "nexio/async/runtime.hpp"
#include "nexio/tcp/socket.hpp"
#include "nexio/util/unique_fd.hpp"
#include <charconv>
#include <csignal>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <string_view>
#include <strings.h>
#include <system_error>

namespace {
using namespace nexio;
using tcp::Socket;
using util::UniqueFd;

// 只处理压测用的 GET /，响应与 Zedio 测试入口逐字节一致。
constexpr std::string_view keep_response =
    "HTTP/1.1 200 OK\r\ncontent-type: text/html; charset=utf-8\r\n"
    "connection: keep-alive\r\ncontent-length: 13\r\n\r\nHello, World!";
constexpr std::string_view close_response =
    "HTTP/1.1 200 OK\r\ncontent-type: text/html; charset=utf-8\r\n"
    "connection: close\r\ncontent-length: 13\r\n\r\nHello, World!";

bool wants_close(std::string_view headers) {
    while (!headers.empty()) {
        auto pos = headers.find("\r\n");
        auto line = headers.substr(0, pos);
        if (line.size() >= 11 &&
            ::strncasecmp(line.data(), "connection:", 11) == 0) {
            line.remove_prefix(11);
            while (!line.empty() &&
                   (line.front() == ' ' || line.front() == '\t')) {
                line.remove_prefix(1);
            }
            return line.size() == 5 &&
                   ::strncasecmp(line.data(), "close", 5) == 0;
        }
        if (pos == std::string_view::npos)
            break;
        headers.remove_prefix(pos + 2);
    }
    return false;
}

async::Task<> process(UniqueFd fd) {
    constexpr std::string_view request = "GET / HTTP/1.1\r\n";
    char buf[4096];
    std::size_t used = 0;
    while (used < sizeof(buf)) {
        auto got = co_await async::read(fd, buf + used, sizeof(buf) - used);
        if (!got || *got == 0) {
            co_return;
        }
        std::string_view data{buf, used + *got};
        for (;;) {
            const auto end = data.find("\r\n\r\n");
            if (end == std::string_view::npos) {
                break;
            }
            if (!data.starts_with(request)) {
                co_return;
            }
            const bool close = wants_close(
                data.substr(request.size(), end + 2 - request.size()));
            const auto response = close ? close_response : keep_response;
            auto sent =
                co_await async::write(fd, response.data(), response.size());
            if (!sent || close) {
                co_return;
            }
            data.remove_prefix(end + 4);
        }
        // 仅保留下一个请求尚未收齐的部分。
        used = data.size();
        if (used && data.data() != buf) {
            std::memmove(buf, data.data(), used);
        }
    }
}

async::Task<util::Expected<>> serve(std::uint16_t port) {
    UniqueFd listener{co_await Socket::socket()};
    co_await Socket::set_reuse_addr(listener);
    co_await Socket::bind(listener, tcp::Address{port});
    co_await Socket::listen(listener);

    const auto token = co_await async::detail::CurrentStopToken{};
    async::FdAwaiter<async::FdRegistration::ReadEvent> readable{listener};
    while (!token.stop_requested()) {
        co_awaits readable;
        while (!token.stop_requested()) {
            auto fd = Socket::accept(listener);
            if (fd) {
                co_await async::spawn(process(UniqueFd{*fd}), token);
            } else if (fd.error() == std::errc::operation_would_block) {
                break;
            } else if (fd.error() != std::errc::interrupted &&
                       fd.error() != std::errc::connection_aborted) {
                co_return util::Unexpected{fd.error()};
            }
        }
    }
    co_return {};
}

bool parse_positive(std::string_view arg, auto &value) {
    const auto *end = arg.data() + arg.size();
    const auto [ptr, ec] = std::from_chars(arg.data(), end, value);
    return ec == std::errc{} && ptr == end && value > 0;
}
} // namespace

int main(int argc, char **argv) {
    std::size_t workers = 1;
    std::uint16_t port = 8081;
    if (argc > 3 || (argc >= 2 && !parse_positive(argv[1], workers)) ||
        (argc == 3 && !parse_positive(argv[2], port)) ||
        !nexio::async::Runtime::valid_worker_count(workers)) {
        std::fprintf(stderr, "Usage: %s [workers] [port]\n", argv[0]);
        return 2;
    }
    std::signal(SIGPIPE, SIG_IGN);
    auto result = nexio::async::Runtime::instance().run(serve(port), workers);
    if (!result) {
        std::fprintf(
            stderr, "Benchmark failed: %s\n", result.error().message().c_str());
        return 1;
    }
}
