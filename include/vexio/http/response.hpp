#pragma once

#include "vexio/async/task.hpp"
#include "vexio/http/sse.hpp"
#include "vexio/util/expected.hpp"
#include "vexio/util/field_map.hpp"
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>

namespace vexio::http {
namespace detail {
enum class ResponseType : uint8_t { Body, File, Stream };

inline std::string_view code2msg(int code) noexcept {
    switch (code) {
    case 101:
        return "Switching Protocols";
    case 200:
        return "OK";
    case 201:
        return "Created";
    case 204:
        return "No Content";
    case 301:
        return "Moved Permanently";
    case 302:
        return "Found";
    case 304:
        return "Not Modified";
    case 400:
        return "Bad Request";
    case 401:
        return "Unauthorized";
    case 403:
        return "Forbidden";
    case 404:
        return "Not Found";
    case 405:
        return "Method Not Allowed";
    case 408:
        return "Request Timeout";
    case 500:
        return "Internal Server Error";
    case 502:
        return "Bad Gateway";
    case 503:
        return "Service Unavailable";
    default:
        return "Unknown";
    }
}

inline std::string_view
guess_mime_type(const std::filesystem::path &filepath) noexcept {
    const auto ext = filepath.extension().string();

    if (ext == ".html" || ext == ".htm") {
        return "text/html; charset=utf-8";
    } else if (ext == ".css") {
        return "text/css; charset=utf-8";
    } else if (ext == ".js" || ext == ".mjs") {
        return "application/javascript; charset=utf-8";
    } else if (ext == ".json") {
        return "application/json; charset=utf-8";
    } else if (ext == ".svg") {
        return "image/svg+xml; charset=utf-8";
    } else if (ext == ".png") {
        return "image/png";
    } else if (ext == ".jpg" || ext == ".jpeg") {
        return "image/jpeg";
    } else if (ext == ".gif") {
        return "image/gif";
    } else if (ext == ".webp") {
        return "image/webp";
    } else if (ext == ".ico") {
        return "image/x-icon";
    } else if (ext == ".txt") {
        return "text/plain; charset=utf-8";
    } else if (ext == ".mp4") {
        return "video/mp4";
    }

    return "application/octet-stream";
}

} // namespace detail

class Response {
  public:
    using StreamHandler =
        std::move_only_function<async::Task<util::Expected<>>(SseWriter &)>;

    Response() = default;
    Response(Response &&) noexcept = default;
    Response &operator=(Response &&) noexcept = default;
    ~Response() = default;

    template <typename Self>
    decltype(auto) with_status(this Self &&self, int code) noexcept {
        self.status_code = code;
        self.status_msg_ = detail::code2msg(code);
        return std::forward<Self>(self);
    }

    // 勿手动设置 content-length 或 transfer-encoding。
    template <typename Self>
    decltype(auto) with_header(this Self &&self,
                               std::string_view key,
                               std::string_view value) {
        self.header_params_[key] = value;
        return std::forward<Self>(self);
    }

    template <typename Self>
    decltype(auto) content_type(this Self &&self, std::string_view type) {
        return std::forward<Self>(self).with_header("content-type", type);
    }

    template <typename Self>
    decltype(auto) keep_alive(this Self &&self, bool on = false) {
        return std::forward<Self>(self).with_header(
            "connection", on ? "keep-alive" : "close");
    }

    template <typename Self>
    decltype(auto) with_file(this Self &&self,
                             const std::filesystem::path &filepath) {
        self.type = detail::ResponseType::File;
        self.body.clear();
        self.stream_handler = nullptr;
        self.filepath = filepath;
        return std::forward<Self>(self).content_type(
            detail::guess_mime_type(filepath));
    }

    template <typename Self>
    decltype(auto) with_body(this Self &&self, std::string_view entity) {
        self.type = detail::ResponseType::Body;
        self.filepath.clear();
        self.stream_handler = nullptr;
        self.body.assign(entity);
        return std::forward<Self>(self);
    }

    template <typename Self, typename Handler>
        requires std::is_invocable_r_v<async::Task<util::Expected<>>,
                                       Handler,
                                       SseWriter &>
    decltype(auto) with_stream(this Self &&self, Handler &&handler) {
        self.type = detail::ResponseType::Stream;
        self.body.clear();
        self.filepath.clear();
        self.stream_handler = std::forward<Handler>(handler);
        return std::forward<Self>(self);
    }

    template <typename Self, typename Handler>
        requires std::is_invocable_r_v<async::Task<util::Expected<>>,
                                       Handler,
                                       SseWriter &>
    decltype(auto) with_sse(this Self &&self, Handler &&handler) {
        return std::forward<Self>(self)
            .with_status(200)
            .content_type("text/event-stream; charset=utf-8")
            .with_header("cache-control", "no-cache")
            .with_header("x-accel-buffering", "no")
            .with_stream(std::forward<Handler>(handler));
    }

    std::string to_formatted_string() const {
        std::string result = to_head_string();
        return result + body;
    }

    std::string to_head_string() const {
        return to_head_string(body.size());
    }

    std::string to_head_string(std::size_t content_length) const {
        std::string result;
        result.reserve(64 + header_params_.size() * 24);

        result += version_;
        result += ' ';
        result += std::to_string(status_code);
        result += ' ';
        result += status_msg_;
        result += "\r\n";

        for (const auto &[key, value] : header_params_) {
            result += key;
            result += ": ";
            result += value;
            result += "\r\n";
        }

        // RFC 9110 §8.6 / RFC 9112 §6.3
        if (type == detail::ResponseType::Stream) {
            result += "transfer-encoding: chunked\r\n";
        } else if (status_code >= 200 && status_code != 204 &&
                   status_code != 304) {
            result += "content-length: ";
            result += std::to_string(content_length);
            result += "\r\n";
        }

        result += "\r\n";
        return result;
    }

    void clear() {
        type = detail::ResponseType::Body;
        body.clear();
        filepath.clear();
        stream_handler = nullptr;

        status_code = 404;
        status_msg_ = detail::code2msg(404);
        header_params_.clear();
    }

    detail::ResponseType type{detail::ResponseType::Body};
    std::string body;
    std::filesystem::path filepath;
    StreamHandler stream_handler;

  private:
    int status_code{404};
    std::string_view status_msg_{detail::code2msg(404)};
    static constexpr std::string_view version_{"HTTP/1.1"};
    util::FieldMap header_params_;
};
} // namespace vexio::http
