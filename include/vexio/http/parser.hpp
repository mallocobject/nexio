#pragma once

#include "vexio/http/request.hpp"
#include "vexio/tcp/buffer.hpp"
#include "vexio/util/logger.hpp"
#include <cctype>
#include <charconv>
#include <cstddef>
#include <cstdint>

namespace vexio::http::detail {
class Parser {
  public:
    static constexpr size_t kMaxMethodLen = 16; // 最长标准方法 CONNECT
    static constexpr size_t kMaxVersionLen = 16;
    static constexpr size_t kMaxUrlPathLen = 1024;
    static constexpr size_t kMaxQueryKeyLen = 1024;
    static constexpr size_t kMaxQueryValueLen = 4096;
    static constexpr size_t kMaxHeaderKeyLen = 256;
    static constexpr size_t kMaxHeaderValueLen = 4096;
    static constexpr size_t kMaxHeaderCount = 100;
    static constexpr size_t kMaxBodyLen = 10 * 1024 * 1024;

    enum class State : uint8_t {
        Start,
        Method,
        Path,
        QueryKey,
        QueryValue,
        Fragment,
        Version,
        ExpectLfAfterStatusLine,
        HeaderKey,
        HeaderValue,
        ExpectLfAfterHeader,
        ExpectDoubleLf,
        Body,
        Complete,
        Error
    };

    Parser() = default;
    Parser(Parser &&) noexcept = default;
    Parser &operator=(Parser &&) noexcept = default;
    ~Parser() = default;

    size_t body_remaining() const noexcept {
        VEXIO_ASSERT(state == State::Body, "parser is not in body state");
        return body_remaining_;
    }

    bool completed() const noexcept {
        return state == State::Complete;
    }

    bool parse(tcp::Buffer &buf) {
        auto consumed = feed(buf.peek_string());
        if (!consumed) {
            return false;
        }

        buf.retrieve(*consumed);
        return true;
    }

    std::optional<size_t> feed(std::string_view chunk) {
        constexpr size_t npos = std::string_view::npos;
        const size_t n = chunk.size();
        size_t i = 0;

        static auto append_capped =
            [](std::string &dst, std::string_view sv, size_t cap) {
                if (dst.size() + sv.size() > cap) {
                    return false;
                }
                dst.append(sv);
                return true;
            };

        while (i < n) {

            switch (state) {
                using enum State;
            case Start:
                while (i < n && (chunk[i] == '\r' || chunk[i] == '\n')) {
                    ++i;
                }
                if (i == n) {
                    return i;
                }
                if (!std::isalpha(static_cast<unsigned char>(chunk[i]))) {
                    return std::nullopt;
                }
                state = Method;
                break;
            case Method: {
                const size_t end = chunk.find_first_of(" \r\n", i);
                const size_t stop = (end == npos) ? n : end;
                if (!append_capped(
                        req.method, chunk.substr(i, stop - i), kMaxMethodLen)) {
                    return std::nullopt;
                }
                i = stop;
                if (i == n) {
                    return i;
                }
                if (chunk[i] != ' ') {
                    return std::nullopt;
                }
                ++i;
                state = Path;
                break;
            }
            case Path: {
                const size_t end = chunk.find_first_of("?# ", i);
                const size_t stop = (end == npos) ? n : end;
                if (!append_capped(req.url_path,
                                   chunk.substr(i, stop - i),
                                   kMaxUrlPathLen)) {
                    return std::nullopt;
                }
                i = stop;
                if (i == n) {
                    return i;
                }
                const char c = chunk[i++];
                if (c == '?') {
                    state = QueryKey;
                } else if (c == '#') {
                    state = Fragment;
                } else {
                    state = Version;
                }
                break;
            }
            case QueryKey: {
                const size_t end = chunk.find_first_of("= ", i);
                const size_t stop = (end == npos) ? n : end;
                if (!append_capped(
                        tmp_key_, chunk.substr(i, stop - i), kMaxQueryKeyLen)) {
                    return std::nullopt;
                }
                i = stop;
                if (i == n) {
                    return i;
                }
                state = (chunk[i] == '=') ? QueryValue : Version;
                ++i;
                break;
            }
            case QueryValue: {
                const size_t end = chunk.find_first_of("&# ", i);
                const size_t stop = (end == npos) ? n : end;
                if (!append_capped(tmp_value_,
                                   chunk.substr(i, stop - i),
                                   kMaxQueryValueLen)) {
                    return std::nullopt;
                }
                i = stop;
                if (i == n) {
                    return i;
                }
                req.query_params[tmp_key_] = tmp_value_;
                tmp_key_.clear();
                tmp_value_.clear();
                const char c = chunk[i++];
                if (c == '&') {
                    state = QueryKey;
                } else if (c == '#') {
                    state = Fragment;
                } else {
                    state = Version;
                }
                break;
            }
            case Fragment: {
                const size_t sp = chunk.find(' ', i);
                if (sp == npos) {
                    return n;
                }
                i = sp + 1;
                state = Version;
                break;
            }
            case Version: {
                const size_t cr = chunk.find('\r', i);
                const size_t stop = (cr == npos) ? n : cr;
                if (!append_capped(req.version,
                                   chunk.substr(i, stop - i),
                                   kMaxVersionLen)) {
                    return std::nullopt;
                }
                i = stop;
                if (i == n) {
                    return i;
                }
                ++i;
                state = ExpectLfAfterStatusLine;
                break;
            }
            case ExpectLfAfterStatusLine:
                if (chunk[i] != '\n') {
                    return std::nullopt;
                }
                ++i;
                state = HeaderKey;
                break;
            case HeaderKey: {
                const size_t end = chunk.find_first_of(":\r", i);
                const size_t stop = (end == npos) ? n : end;
                const size_t before = tmp_key_.size();
                if (!append_capped(tmp_key_,
                                   chunk.substr(i, stop - i),
                                   kMaxHeaderKeyLen)) {
                    return std::nullopt;
                }
                for (size_t k = before; k < tmp_key_.size(); ++k) {
                    tmp_key_[k] = ascii_lower(tmp_key_[k]);
                }
                i = stop;
                if (i == n) {
                    return i;
                }
                const char c = chunk[i++];
                state = (c == ':') ? HeaderValue : ExpectDoubleLf;
                break;
            }
            case HeaderValue: {
                if (tmp_value_.empty()) {
                    const size_t j = chunk.find_first_not_of(" \t", i);
                    if (j == npos) {
                        return n;
                    }
                    i = j;
                }
                const size_t cr = chunk.find('\r', i);
                const size_t stop = (cr == npos) ? n : cr;
                if (!append_capped(tmp_value_,
                                   chunk.substr(i, stop - i),
                                   kMaxHeaderValueLen)) {
                    return std::nullopt;
                }
                i = stop;
                if (i == n) {
                    return i;
                }
                if (req.header_params.size() >= kMaxHeaderCount) {
                    return std::nullopt;
                }
                auto &value = req.header_params[tmp_key_];
                if (tmp_key_ == "connection" && !value.empty()) {
                    // 多行 Connection 属于同一个选项列表，保留各项原始大小写。
                    if (!append_capped(value, ", ", kMaxHeaderValueLen) ||
                        !append_capped(value, tmp_value_, kMaxHeaderValueLen)) {
                        return std::nullopt;
                    }
                } else {
                    value = tmp_value_;
                }
                tmp_key_.clear();
                tmp_value_.clear();
                ++i;
                state = ExpectLfAfterHeader;
                break;
            }
            case ExpectLfAfterHeader:
                if (chunk[i] != '\n') {
                    return std::nullopt;
                }
                ++i;
                state = HeaderKey;
                break;

            case ExpectDoubleLf: {
                if (chunk[i] != '\n') {
                    return std::nullopt;
                }
                ++i;

                req.keep_alive =
                    !req.has_header_token("connection", "close") &&
                    (req.version == "HTTP/1.1" ||
                     (req.version == "HTTP/1.0" &&
                      req.has_header_token("connection", "keep-alive")));

                auto it = req.header_params.find("content-length");
                if (it == req.header_params.end()) {
                    state = Complete;
                    break;
                }

                unsigned long long len = 0;
                const char *first = it->second.data();
                const char *last = first + it->second.size();
                const auto [ptr, ec] = std::from_chars(first, last, len);
                if (ec != std::errc{} || ptr != last || len > kMaxBodyLen) {
                    return std::nullopt;
                }

                body_remaining_ = static_cast<size_t>(len);
                req.body.reserve(body_remaining_);
                state = (body_remaining_ > 0) ? Body : Complete;
                break;
            }
            case Body: {
                const size_t take = std::min(n - i, body_remaining_);
                req.body.append(chunk.substr(i, take));
                body_remaining_ -= take;
                i += take;
                if (body_remaining_ == 0) {
                    state = Complete;
                }
                break;
            }
            case Complete:
            case Error:
                return i;
            }
        }

        return i;
    }

    void clear() {
        state = State::Start;
        req.clear();
        tmp_key_.clear();
        tmp_value_.clear();
        body_remaining_ = 0;
    }

    State state{State::Start};
    Request req;

  private:
    std::string tmp_key_;
    std::string tmp_value_;
    size_t body_remaining_{0};
};
} // namespace vexio::http::detail
