#pragma once

#include "vexio/async/sleep.hpp"
#include "vexio/async/task.hpp"
#include "vexio/async/when_any.hpp"
#include "vexio/http/parser.hpp"
#include "vexio/http/request.hpp"
#include "vexio/http/response.hpp"
#include "vexio/http/router.hpp"
#include "vexio/net/server.hpp"
#include "vexio/net/stream.hpp"
#include "vexio/util/expected.hpp"
#include "vexio/util/logger.hpp"
#include <cstddef>
#include <string>
#include <string_view>
#include <type_traits>
#include <utility>

namespace vexio::http {
class Server : public net::Server {
    friend class net::Server;

  public:
    static Server &server() {
        static Server http_server{};

        return http_server;
    }

    // 同方法、同路径的路由可覆盖。注册失败由 start() 返回。
    template <typename Handler>
        requires std::is_invocable_r_v<async::Task<util::Expected<Response>>,
                                       Handler,
                                       const Request &>
    Server &get(std::string_view pattern, Handler &&handler) {
        return add_route("GET", pattern, std::forward<Handler>(handler));
    }

    template <typename Handler>
        requires std::is_invocable_r_v<async::Task<util::Expected<Response>>,
                                       Handler,
                                       const Request &>
    Server &post(std::string_view pattern, Handler &&handler) {
        return add_route("POST", pattern, std::forward<Handler>(handler));
    }

    async::Task<util::Expected<>> handle_client(net::Stream &stream) {
        detail::Parser parser;

        while (true) {
            bool idle_timeout = false;
            util::Expected<size_t> read_exp;

            if (has_timeout()) {
                auto raced = co_await async::when_any(
                    stream.read(), async::sleep_for(timeout_));
                if (!raced) {
                    co_return std::unexpected{raced.error()};
                }
                if (raced->index() == 1) {
                    idle_timeout = true;
                } else {
                    read_exp = std::move(std::get<0>(*raced));
                }
            } else {
                read_exp = co_await stream.read();
            }

            if (idle_timeout) {
                if (auto exp =
                        co_await stream.write(Response{}
                                                  .with_status(408)
                                                  .keep_alive(false)
                                                  .to_formatted_string());
                    !exp) {
                    util::LOG_ERROR("write error fd={}: {}",
                                    stream.write_fd.get(),
                                    exp.error().message());
                }
                co_return {};
            }
            if (!read_exp) {
                co_return util::Unexpected{read_exp.error()};
            }

            if (*read_exp == 0) {
                co_return {};
            }

            while (stream.read_buf.readable_bytes() > 0) {
                if (!parser.parse(stream.read_buf)) {
                    co_await stream.write(
                        "HTTP/1.1 400 Bad Request\r\nConnection:close\r\n\r\n");

                    co_return {};
                }

                if (parser.completed()) {
                    auto &req = parser.req;
                    auto res_exp = co_await router_.dispatch(req);

                    // TODO
                    if (!res_exp) {
                        const std::error_code &ec = res_exp.error();
                        util::LOG_ERROR("{}, {}", ec.value(), ec.message());
                        // co_await s.write(
                        // 	"HTTP/1.1 500 Internal Server Error\r\nConnection: "
                        // 	"close\r\n\r\n");
                        co_await stream.write(Response{}
                                                  .with_status(500)
                                                  .keep_alive(false)
                                                  .to_formatted_string());
                        co_return {};
                    }

                    Response res = std::move(*res_exp);

                    res.keep_alive(req.keep_alive);

                    std::string head = res.to_head_string();
                    std::array<std::string_view, 2> parts{head, res.body};
                    co_awaits stream.write_many(parts);

                    if (!req.keep_alive) {
                        co_return {};
                    }

                    parser.clear();
                }
            }
        }

        co_return {};
    }

  private:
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

    detail::Router router_;
};
} // namespace vexio::http
