#pragma once

#include "vexio/async/task.hpp"
#include "vexio/http/radix_tree.hpp"
#include "vexio/http/request.hpp"
#include "vexio/http/response.hpp"
#include "vexio/util/expected.hpp"
#include <functional>
#include <string>
#include <string_view>
#include <type_traits>
#include <unordered_map>
#include <utility>

namespace vexio::http::detail {
class Router {
    using HttpHandler =
        std::function<async::Task<util::Expected<Response>>(const Request &)>;

  public:
    Router() = default;
    ~Router() = default;
    Router(Router &&) noexcept = default;
    Router &operator=(Router &&) noexcept = default;

    template <typename Handler>
        requires std::is_invocable_r_v<async::Task<util::Expected<Response>>,
                                       Handler,
                                       const Request &>
    [[nodiscard]] bool add(const std::string &method,
                           std::string_view pattern,
                           Handler &&handler) {
        HttpHandler fn{std::forward<Handler>(handler)};
        return fn && routes_[method].insert(pattern, std::move(fn));
    }

    auto dispatch(Request &req) const -> async::Task<util::Expected<Response>> {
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
} // namespace vexio::http::detail
