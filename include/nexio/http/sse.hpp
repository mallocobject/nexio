#pragma once

#include "nexio/async/task.hpp"
#include "nexio/net/stream.hpp"
#include "nexio/util/expected.hpp"
#include "nexio/util/noncopyable.hpp"
#include <array>
#include <atomic>
#include <charconv>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <string_view>

namespace nexio::http {
class SseWriter : util::noncopyable {
  public:
    explicit SseWriter(net::Stream &stream) noexcept : stream_(stream) {
    }

    ~SseWriter() = default;

    // 写入单个 HTTP/1.1 chunked 载荷；空载荷直接忽略，避免提前发出终止块。
    async::Task<util::Expected<>> write_chunk(std::string_view payload) {
        if (finished_) {
            co_return util::Unexpected{
                util::make_error_code(util::Error::InvalidOperation)};
        }
        if (payload.empty()) {
            co_return {};
        }

        char size_buf[20];
        const auto size_sv = format_chunk_size(size_buf, payload.size());
        const std::array<std::string_view, 3> parts{size_sv, payload, "\r\n"};
        co_return co_await write_parts(parts);
    }

    async::Task<util::Expected<>> send_data(std::string_view data) {
        return send_prefixed("data: ", data);
    }

    async::Task<util::Expected<>>
    send_event(std::string_view event,
               std::string_view data,
               std::string_view id = {},
               std::optional<std::uint64_t> retry_ms = std::nullopt) {
        if (finished_) {
            co_return util::Unexpected{
                util::make_error_code(util::Error::InvalidOperation)};
        }
        if (has_line_break(event) || has_invalid_id_char(id)) {
            co_return util::Unexpected{
                util::make_error_code(util::Error::InvalidOperation)};
        }
        if (event.empty() && id.empty() && !retry_ms) {
            co_return co_await send_data(data);
        }

        std::string payload;
        payload.reserve(event.size() + id.size() + data.size() + 64);
        if (!event.empty()) {
            payload += "event: ";
            payload += event;
            payload += '\n';
        }
        if (!id.empty()) {
            payload += "id: ";
            payload += id;
            payload += '\n';
        }
        if (retry_ms) {
            char retry_buf[24];
            const auto [ptr, ec] = std::to_chars(
                retry_buf, retry_buf + sizeof(retry_buf), *retry_ms);
            (void)ec;
            payload += "retry: ";
            payload.append(retry_buf,
                           static_cast<std::size_t>(ptr - retry_buf));
            payload += '\n';
        }
        append_prefixed_lines(payload, "data: ", data);
        payload += '\n';
        co_return co_await write_chunk(payload);
    }

    async::Task<util::Expected<>>
    send_comment(std::string_view comment = "ping") {
        return send_prefixed(": ", comment);
    }

    // 借助 Stream 独立的 read_fd 监听对端断开，可与推流逻辑配合 when_any 使用。
    // 对端断开或出现连接错误时返回成功；被取消时透传 Error::Cancelled。
    async::Task<util::Expected<>> wait_disconnect() {
        while (true) {
            auto read_exp = co_await stream_.read();
            if (!read_exp) {
                if (read_exp.error() ==
                    util::make_error_code(util::Error::Cancelled)) {
                    co_return util::Unexpected{read_exp.error()};
                }
                mark_disconnected();
                co_return {};
            }
            if (*read_exp == 0) {
                mark_disconnected();
                co_return {};
            }
            // 流式响应期间若对端发来额外字节，丢弃以防缓冲增长，结束后不再复用连接。
            read_discarded_ = true;
            stream_.read_buf.retrieve(stream_.read_buf.readable_bytes());
        }
    }

    // 幂等写出 chunked 终止块 0\r\n\r\n；若已观测到对端断开则直接跳过。
    async::Task<util::Expected<>> finish() {
        if (finished_) {
            co_return {};
        }
        finished_ = true;
        if (disconnected()) {
            co_return {};
        }
        auto result = co_await stream_.write("0\r\n\r\n");
        if (!result) {
            mark_disconnected();
        }
        co_return result;
    }

    [[nodiscard]] bool finished() const noexcept {
        return finished_;
    }

    [[nodiscard]] bool disconnected() const noexcept {
        return disconnected_.load(std::memory_order_relaxed);
    }

    [[nodiscard]] bool should_close() const noexcept {
        return disconnected() || read_discarded_;
    }

  private:
    void mark_disconnected() noexcept {
        disconnected_.store(true, std::memory_order_relaxed);
    }

    async::Task<util::Expected<>> send_prefixed(std::string_view prefix,
                                                std::string_view text) {
        if (finished_) {
            co_return util::Unexpected{
                util::make_error_code(util::Error::InvalidOperation)};
        }
        if (!has_line_break(text)) {
            constexpr std::string_view suffix = "\n\n";
            char size_buf[20];
            const auto size_sv = format_chunk_size(
                size_buf, prefix.size() + text.size() + suffix.size());
            const std::array<std::string_view, 5> parts{
                size_sv, prefix, text, suffix, "\r\n"};
            co_return co_await write_parts(parts);
        }

        std::string payload;
        payload.reserve(text.size() + prefix.size() * 2 + 16);
        append_prefixed_lines(payload, prefix, text);
        payload += '\n';
        co_return co_await write_chunk(payload);
    }
    static bool has_line_break(std::string_view text) noexcept {
        return text.find_first_of("\r\n") != std::string_view::npos;
    }

    static bool has_invalid_id_char(std::string_view text) noexcept {
        constexpr std::string_view forbidden{"\r\n\0", 3};
        return text.find_first_of(forbidden) != std::string_view::npos;
    }

    static std::string_view format_chunk_size(char (&buf)[20],
                                              std::size_t size) noexcept {
        auto [ptr, ec] = std::to_chars(buf, buf + sizeof(buf) - 2, size, 16);
        (void)ec;
        *ptr++ = '\r';
        *ptr++ = '\n';
        return {buf, static_cast<std::size_t>(ptr - buf)};
    }

    static void append_prefixed_lines(std::string &out,
                                      std::string_view prefix,
                                      std::string_view text) {
        std::size_t pos = 0;
        while (true) {
            const auto nl = text.find_first_of("\r\n", pos);
            out += prefix;
            if (nl == std::string_view::npos) {
                out += text.substr(pos);
                out += '\n';
                return;
            }
            out += text.substr(pos, nl - pos);
            out += '\n';
            pos = (text[nl] == '\r' && nl + 1 < text.size() &&
                   text[nl + 1] == '\n')
                      ? nl + 2
                      : nl + 1;
        }
    }

    async::Task<util::Expected<>>
    write_parts(std::span<const std::string_view> parts) {
        auto result = co_await stream_.write_many(parts);
        if (!result) {
            mark_disconnected();
        }
        co_return result;
    }

    net::Stream &stream_;
    bool finished_{false};
    std::atomic<bool> disconnected_{false};
    bool read_discarded_{false};
};
} // namespace nexio::http
