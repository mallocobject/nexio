#pragma once

#include "nexio/async/task.hpp"
#include "nexio/http/radix_tree.hpp"
#include "nexio/http/request.hpp"
#include "nexio/http/response.hpp"
#include "nexio/util/expected.hpp"
#include <cstddef>
#include <cstring>
#include <functional>
#include <string>
#include <string_view>
#include <type_traits>
#include <unordered_map>
#include <utility>

namespace nexio::http::detail {
// 就地归一化请求路径：折叠重复 '/'、'.' 与 '..'，去除非根路径尾随 '/'。
inline void normalize_url_path(std::string &path) {
    if (path.empty()) {
        path = "/";
        return;
    }

    auto is_normalized = [](std::string_view p) noexcept {
        if (p == "/") {
            return true;
        }
        if (p.front() != '/' || p.back() == '/') {
            return false;
        }
        std::size_t pos = 1;
        while (pos < p.size()) {
            const auto slash = p.find('/', pos);
            const auto end =
                (slash == std::string_view::npos) ? p.size() : slash;
            const auto seg = p.substr(pos, end - pos);
            if (seg.empty() || seg == "." || seg == "..") {
                return false;
            }
            pos = end + 1;
        }
        return true;
    };
    if (is_normalized(path)) {
        return;
    }

    if (path.front() != '/') {
        path.insert(path.begin(), '/');
    }

    const std::size_t len = path.size();
    std::size_t r = 0;
    std::size_t w = 0;

    while (r < len) {
        while (r < len && path[r] == '/') {
            ++r;
        }
        if (r == len) {
            break;
        }
        auto end = path.find('/', r);
        if (end == std::string::npos) {
            end = len;
        }
        const std::string_view seg{path.data() + r, end - r};
        if (seg == ".") {
            // 忽略当前目录段。
        } else if (seg == "..") {
            while (w > 0 && path[w - 1] != '/') {
                --w;
            }
            if (w > 0) {
                --w;
            }
        } else {
            path[w++] = '/';
            if (w != r) {
                std::memmove(path.data() + w, path.data() + r, seg.size());
            }
            w += seg.size();
        }
        r = end;
    }

    if (w == 0) {
        path.assign("/");
    } else {
        path.resize(w);
    }
}

template <typename Handler>
concept RouteHandler =
    std::is_invocable_r_v<async::Task<util::Expected<Response>>,
                          Handler,
                          const Request &>;

class Router {
    using HttpHandler =
        std::function<async::Task<util::Expected<Response>>(const Request &)>;

  public:
    Router() = default;
    ~Router() = default;
    Router(Router &&) noexcept = default;
    Router &operator=(Router &&) noexcept = default;

    template <RouteHandler Handler>
    [[nodiscard]] bool add(const std::string &method,
                           std::string_view pattern,
                           Handler &&handler) {
        HttpHandler fn{std::forward<Handler>(handler)};
        return fn && routes_[method].insert(pattern, std::move(fn));
    }

    auto dispatch(Request &req) const -> async::Task<util::Expected<Response>> {
        normalize_url_path(req.url_path);
        if (auto route = routes_.find(req.method); route != routes_.end()) {
            if (auto *handler =
                    route->second.search(req.url_path, req.path_params)) {
                return (*handler)(req);
            }
        }

        return not_found();
    }

  private:
    static async::Task<util::Expected<Response>> not_found() {
        co_return Response{}.with_status(404).with_body("Not Found");
    }

    std::unordered_map<std::string, RadixTree<HttpHandler>> routes_;
};
} // namespace nexio::http::detail
