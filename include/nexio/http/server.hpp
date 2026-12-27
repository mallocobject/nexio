#pragma once

#include "nexio/async/sleep.hpp"
#include "nexio/async/task.hpp"
#include "nexio/async/when_any.hpp"
#include "nexio/http/parser.hpp"
#include "nexio/http/request.hpp"
#include "nexio/http/response.hpp"
#include "nexio/http/router.hpp"
#include "nexio/http/sender.hpp"
#include "nexio/net/server.hpp"
#include "nexio/net/stream.hpp"
#include "nexio/util/expected.hpp"
#include "nexio/util/logger.hpp"
#include <cstddef>
#include <string>
#include <string_view>
#include <utility>
#include <variant>

namespace nexio::http {
class Server : public net::Server {
    friend class net::Server;

  public:
    static Server &server() {
        static Server http_server{};
        return http_server;
    }

    // 同方法、同路径的路由可覆盖。注册失败由 serve() 返回。
    template <detail::RouteHandler Handler>
    Server &get(std::string_view pattern, Handler &&handler) {
        return add_route("GET", pattern, std::forward<Handler>(handler));
    }

    template <detail::RouteHandler Handler>
    Server &post(std::string_view pattern, Handler &&handler) {
        return add_route("POST", pattern, std::forward<Handler>(handler));
    }

  private:
    Server() = default;

    template <typename Handler>
    Server &add_route(const std::string &method,
                      std::string_view pattern,
                      Handler &&handler) {
        if (!has_config_error() &&
            !router_.add(method, pattern, std::forward<Handler>(handler))) {
            record_config_error(
                util::make_error_code(util::Error::InvalidRoute));
            util::LOG_ERROR(
                "Failed to register HTTP route {} {}", method, pattern);
        }
        return *this;
    }

    static std::string error_response(int status) {
        return Response{}
            .with_status(status)
            .keep_alive(false)
            .to_formatted_string();
    }

    async::Task<util::Expected<>> handle_client(net::Stream &stream) {
        detail::Parser parser;
        while (true) {
            std::size_t received;
            if (has_timeout()) {
                auto result = co_awaits async::when_any(
                    stream.read(), async::sleep_for(timeout_));
                if (result.index() == 1) {
                    if (auto sent = co_await stream.write(error_response(408));
                        !sent) {
                        util::LOG_ERROR("write error fd={}: {}",
                                        stream.write_fd.get(),
                                        sent.error().message());
                    }
                    co_return {};
                }
                received = std::get<0>(result);
            } else {
                received = co_awaits stream.read();
            }
            if (received == 0) {
                co_return {};
            }

            while (stream.read_buf.readable_bytes() > 0) {
                if (!parser.parse(stream.read_buf)) {
                    co_await stream.write(error_response(400));
                    co_return {};
                }
                if (!parser.completed()) {
                    break;
                }

                auto &req = parser.req;
                auto response = co_await router_.dispatch(req);
                if (!response) {
                    const auto &ec = response.error();
                    util::LOG_ERROR("{}, {}", ec.value(), ec.message());
                    co_await stream.write(error_response(500));
                    co_return {};
                }

                response->keep_alive(req.keep_alive);
                const bool keep_alive =
                    co_awaits detail::Sender::send(stream, *response);
                if (!req.keep_alive || !keep_alive) {
                    co_return {};
                }
                parser.clear();
            }
        }
    }

    detail::Router router_;
};
} // namespace nexio::http
