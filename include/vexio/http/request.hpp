#pragma once

#include "vexio/util/field_map.hpp"
#include <algorithm>
#include <cstddef>
#include <optional>
#include <ranges>
#include <string>
#include <string_view>

namespace vexio::http {
namespace detail {
constexpr char ascii_lower(char c) noexcept {
    return c >= 'A' && c <= 'Z' ? static_cast<char>(c + ('a' - 'A')) : c;
}
} // namespace detail

class Request {
  public:
    Request() = default;
    Request(Request &&) noexcept = default;
    Request &operator=(Request &&) noexcept = default;
    ~Request() = default;

    /// 解析器将请求头名称转为小写，查询时使用小写名称。
    [[nodiscard]] std::optional<std::string_view>
    header(std::string_view key) const {
        return header_params.get(key);
    }

    /// 仅用于 Connection 等由逗号分隔、忽略大小写的 token 列表。
    [[nodiscard]] bool has_header_token(std::string_view key,
                                        std::string_view token) const {
        const auto value = header(key);
        if (!value || token.empty()) {
            return false;
        }
        for (auto part : std::views::split(*value, ',')) {
            std::string_view item{part};
            const auto first = item.find_first_not_of(" \t");
            if (first == std::string_view::npos) {
                continue;
            }
            const auto last = item.find_last_not_of(" \t");
            item = item.substr(first, last - first + 1);
            if (std::ranges::equal(item,
                                   token,
                                   {},
                                   detail::ascii_lower,
                                   detail::ascii_lower)) {
                return true;
            }
        }
        return false;
    }

    [[nodiscard]] std::optional<std::string_view>
    query(std::string_view key) const {
        return query_params.get(key);
    }

    [[nodiscard]] std::optional<std::string_view>
    path(std::string_view key) const {
        return path_params.get(key);
    }

    void clear() {
        method.clear();
        url_path.clear();
        version.clear();
        header_params.clear();
        query_params.clear();
        path_params.clear();
        body.clear();
        keep_alive = false;
        ctx_len = 0;
    }

    std::string method;
    std::string url_path;
    std::string version;

    util::FieldMap header_params;
    util::FieldMap query_params;
    util::FieldMap path_params;

    std::string body;
    bool keep_alive{false};
    size_t ctx_len;
};
} // namespace vexio::http
