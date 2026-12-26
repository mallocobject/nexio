#pragma once

#include "nexio/http/request.hpp"
#include "nexio/tcp/buffer.hpp"
#include <algorithm>
#include <cctype>
#include <charconv>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>

namespace nexio::http::detail {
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
    static constexpr size_t kMaxChunkLineLen = 1024;
    static constexpr size_t kMaxChunkExtensionsLen = 16 * 1024;
    static constexpr size_t kMaxTrailerLen = 16 * 1024;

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
        ChunkSize,
        ExpectLfAfterChunkSize,
        ChunkData,
        ExpectCrAfterChunkData,
        ExpectLfAfterChunkData,
        Trailer,
        ExpectLfAfterTrailer,
        Complete
    };

    Parser() = default;
    Parser(Parser &&) noexcept = default;
    Parser &operator=(Parser &&) noexcept = default;
    ~Parser() = default;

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
                const size_t end = chunk.find_first_of("=&# ", i);
                const size_t stop = (end == npos) ? n : end;
                if (!append_capped(
                        tmp_key_, chunk.substr(i, stop - i), kMaxQueryKeyLen)) {
                    return std::nullopt;
                }
                i = stop;
                if (i == n) {
                    return i;
                }
                const char c = chunk[i++];
                if (c == '=') {
                    state = QueryValue;
                    break;
                }
                // 无值参数也必须在复用 tmp_key_ 解析请求头前结算。
                if (!tmp_key_.empty()) {
                    req.query_params[tmp_key_].clear();
                    tmp_key_.clear();
                }
                state = c == '&' ? QueryKey : (c == '#' ? Fragment : Version);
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
                    if (!is_token_char(tmp_key_[k])) {
                        return std::nullopt;
                    }
                    tmp_key_[k] = ascii_lower(tmp_key_[k]);
                }
                i = stop;
                if (i == n) {
                    return i;
                }
                const char c = chunk[i++];
                if ((c == ':' && tmp_key_.empty()) ||
                    (c == '\r' && !tmp_key_.empty())) {
                    return std::nullopt;
                }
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
                if (req.header_params.size() >= kMaxHeaderCount ||
                    !valid_field_value(tmp_value_)) {
                    return std::nullopt;
                }
                if ((tmp_key_ == "transfer-encoding" ||
                     tmp_key_ == "content-length") &&
                    req.header_params.contains(tmp_key_)) {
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

                const auto length = req.header("content-length");
                if (auto coding = req.header("transfer-encoding")) {
                    // 只支持单一 chunked 编码，不接受有歧义的消息长度。
                    if (length || req.version != "HTTP/1.1" ||
                        !ascii_equal(trim_ows(*coding), "chunked")) {
                        return std::nullopt;
                    }
                    state = ChunkSize;
                    break;
                }
                if (!length) {
                    state = Complete;
                    break;
                }

                unsigned long long len = 0;
                const auto value = trim_ows(*length);
                const char *first = value.data();
                const char *last = first + value.size();
                const auto [ptr, ec] = std::from_chars(first, last, len);
                if (ec != std::errc{} || ptr != last || len > kMaxBodyLen) {
                    return std::nullopt;
                }

                body_remaining_ = static_cast<size_t>(len);
                req.body.reserve(body_remaining_);
                state = (body_remaining_ > 0) ? Body : Complete;
                break;
            }
            case ChunkSize:
            case Trailer: {
                // 复用请求头暂存区，仅缓存元数据行，块数据直接写入 body。
                const size_t end = chunk.find_first_of("\r\n", i);
                const size_t stop = end == npos ? n : end;
                constexpr size_t max_trailer_line =
                    kMaxHeaderKeyLen + 1 + kMaxHeaderValueLen;
                const size_t cap =
                    state == ChunkSize ? kMaxChunkLineLen : max_trailer_line;
                if (!append_capped(
                        tmp_value_, chunk.substr(i, stop - i), cap)) {
                    return std::nullopt;
                }
                i = stop;
                if (i == n) {
                    return i;
                }
                if (chunk[i++] != '\r') {
                    return std::nullopt;
                }
                state = state == ChunkSize ? ExpectLfAfterChunkSize
                                           : ExpectLfAfterTrailer;
                break;
            }
            case ExpectLfAfterChunkSize:
                if (chunk[i++] != '\n' || !parse_chunk_size(tmp_value_)) {
                    return std::nullopt;
                }
                tmp_value_.clear();
                state = body_remaining_ == 0 ? Trailer : ChunkData;
                break;
            case Body:
            case ChunkData: {
                const size_t take = std::min(n - i, body_remaining_);
                req.body.append(chunk.substr(i, take));
                body_remaining_ -= take;
                i += take;
                if (body_remaining_ == 0) {
                    state = state == Body ? Complete : ExpectCrAfterChunkData;
                }
                break;
            }
            case ExpectCrAfterChunkData:
                if (chunk[i++] != '\r') {
                    return std::nullopt;
                }
                state = ExpectLfAfterChunkData;
                break;
            case ExpectLfAfterChunkData:
                if (chunk[i++] != '\n') {
                    return std::nullopt;
                }
                state = ChunkSize;
                break;
            case ExpectLfAfterTrailer:
                if (chunk[i++] != '\n') {
                    return std::nullopt;
                }
                if (tmp_value_.empty()) {
                    state = Complete;
                    break;
                }
                if (!consume_trailer(tmp_value_)) {
                    return std::nullopt;
                }
                tmp_value_.clear();
                state = Trailer;
                break;
            case Complete:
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
        extension_bytes_ = trailer_bytes_ = trailer_count_ = 0;
    }

    State state{State::Start};
    Request req;

  private:
    static bool is_token_char(char c) noexcept {
        constexpr std::string_view punctuation{"!#$%&'*+-.^_`|~"};
        return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'z') ||
               (c >= 'A' && c <= 'Z') || punctuation.contains(c);
    }

    static bool valid_field_value(std::string_view value) noexcept {
        return std::ranges::all_of(value, [](unsigned char c) {
            return c == '\t' || (c >= 0x20 && c != 0x7f);
        });
    }

    static bool ascii_equal(std::string_view a, std::string_view b) noexcept {
        return std::ranges::equal(a, b, {}, ascii_lower, ascii_lower);
    }

    static void skip_ows(std::string_view &s) noexcept {
        while (s.starts_with(' ') || s.starts_with('\t')) {
            s.remove_prefix(1);
        }
    }

    static std::string_view trim_ows(std::string_view s) noexcept {
        skip_ows(s);
        while (s.ends_with(' ') || s.ends_with('\t')) {
            s.remove_suffix(1);
        }
        return s;
    }

    static bool consume_token(std::string_view &s) noexcept {
        const size_t before = s.size();
        while (!s.empty() && is_token_char(s.front())) {
            s.remove_prefix(1);
        }
        return s.size() != before;
    }

    static bool consume_extension_value(std::string_view &s) noexcept {
        if (!s.starts_with('"')) {
            return consume_token(s);
        }
        s.remove_prefix(1);
        while (!s.empty()) {
            const char c = s.front();
            s.remove_prefix(1);
            if (c == '"') {
                return true;
            }
            if (c == '\\') {
                if (s.empty()) {
                    return false;
                }
                s.remove_prefix(1);
            }
        }
        return false;
    }

    // 扩展只校验语法，不改变解码后的正文。
    static bool valid_extensions(std::string_view s) noexcept {
        if (!valid_field_value(s)) {
            return false;
        }
        while (!s.empty()) {
            skip_ows(s);
            if (!s.starts_with(';')) {
                return false;
            }
            s.remove_prefix(1);
            skip_ows(s);
            if (!consume_token(s)) {
                return false;
            }
            auto rest = s;
            skip_ows(rest);
            if (rest.starts_with('=')) {
                s = rest.substr(1);
                skip_ows(s);
                if (!consume_extension_value(s)) {
                    return false;
                }
            }
        }
        return true;
    }

    bool parse_chunk_size(std::string_view line) noexcept {
        const char *end = line.data() + line.size();
        const auto [ptr, ec] =
            std::from_chars(line.data(), end, body_remaining_, 16);
        if (ec != std::errc{} ||
            body_remaining_ > kMaxBodyLen - req.body.size()) {
            return false;
        }
        const std::string_view extensions{ptr, end};
        extension_bytes_ += extensions.size();
        return extension_bytes_ <= kMaxChunkExtensionsLen &&
               valid_extensions(extensions);
    }

    // 尾部字段单独计数并丢弃，不能覆盖请求头或更改消息边界。
    bool consume_trailer(std::string_view line) noexcept {
        trailer_bytes_ += line.size() + 2;
        const auto colon = line.find(':');
        if (++trailer_count_ > kMaxHeaderCount ||
            trailer_bytes_ > kMaxTrailerLen || colon == 0 ||
            colon > kMaxHeaderKeyLen) {
            return false;
        }
        const auto name = line.substr(0, colon);
        const auto value = line.substr(colon + 1);
        return std::ranges::all_of(name, is_token_char) &&
               !ascii_equal(name, "content-length") &&
               !ascii_equal(name, "transfer-encoding") &&
               value.size() <= kMaxHeaderValueLen && valid_field_value(value);
    }

    std::string tmp_key_;
    std::string tmp_value_;
    size_t body_remaining_{0};
    size_t extension_bytes_{0};
    size_t trailer_bytes_{0};
    size_t trailer_count_{0};
};
} // namespace nexio::http::detail
