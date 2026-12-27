#pragma once

#include "nexio/async/io.hpp"
#include "nexio/async/sleep.hpp"
#include "nexio/async/task.hpp"
#include "nexio/net/stream.hpp"
#include "nexio/tcp/address.hpp"
#include "nexio/tcp/socket.hpp"
#include "nexio/util/expected.hpp"
#include "nexio/util/logger.hpp"
#include "nexio/util/noncopyable.hpp"
#include "nexio/util/unique_fd.hpp"
#include <atomic>
#include <chrono>
#include <csignal>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <experimental/scope>
#include <fcntl.h>
#include <functional>
#include <limits>
#include <optional>
#include <semaphore>
#include <stop_token>
#include <string_view>
#include <system_error>
#include <utility>

namespace nexio::net {
class Server : util::noncopyable {
  public:
    static constexpr std::chrono::hours NO_TIMEOUT{24 * 365};

    static constexpr std::size_t UNLIMITED_CONNECTIONS =
        std::numeric_limits<std::size_t>::max();

    virtual ~Server() = default;

    // 回调随监听协程迁移，fd 仅供借用。
    auto &on_accept(this auto &self,
                    std::function<void(int, const tcp::Address &)> cb) {
        if (!self.sticky_error_) {
            self.on_accept_ = std::move(cb);
        }
        return self;
    }

    auto &set_max_num_connections(this auto &self, int n) {
        if (!self.sticky_error_ && n >= 0) {
            if (n > std::counting_semaphore<>::max()) {
                self.record_config_error(
                    util::make_error_code(util::Error::InvalidOperation));
            } else {
                self.slots_.emplace(n);
            }
        }
        return self;
    }

    // 仅记录地址，启动监听时再创建 socket。
    auto &listen(this auto &self, const tcp::Address &local) {
        if (!self.sticky_error_) {
            self.local_addr_ = local;
        }
        return self;
    }

    auto &listen(this auto &self, std::string_view ip, uint16_t port) {
        if (self.sticky_error_) {
            return self;
        }
        auto address = tcp::Address::parse(ip, port);
        if (!address) {
            self.record_config_error(address.error());
            return self;
        }
        return self.listen(*address);
    }

    auto &listen(this auto &self, uint16_t port) {
        return self.listen(tcp::Address{port});
    }

    template <typename Rep, typename Period>
    auto &timeout(this auto &self,
                  std::chrono::duration<Rep, Period> duration) {
        if (!self.sticky_error_) {
            self.timeout_ =
                std::chrono::duration_cast<std::chrono::nanoseconds>(duration);
        }
        return self;
    }

    // 连接任务借用 Server，调用方应让它存活到 Runtime::run 返回。
    async::Task<util::Expected<>> serve(this auto &self) {
        if (self.running_.test_and_set(std::memory_order_acquire)) {
            co_return util::Unexpected{
                util::make_error_code(util::Error::AlreadyStarted)};
        }
        std::experimental::scope_exit reset{
            [&self] { self.running_.clear(std::memory_order_release); }};

        if (self.sticky_error_) {
            co_return util::Unexpected{self.sticky_error_};
        }
        if (!self.local_addr_) {
            co_return util::Unexpected{
                util::make_error_code(util::Error::InvalidOperation)};
        }

        util::UniqueFd listener{co_await tcp::Socket::socket()};
        co_await tcp::Socket::set_reuse_addr(listener);
        co_await tcp::Socket::bind(listener, *self.local_addr_);
        if (self.local_addr_->port() == 0) {
            self.local_addr_ = co_await tcp::Socket::get_socket_name(listener);
        }
        co_await tcp::Socket::listen(listener);
        std::signal(SIGPIPE, SIG_IGN);
        co_return co_await self.server_loop(listener.get());
    }

  protected:
    Server() = default;

    [[nodiscard]] bool has_config_error() const noexcept {
        return static_cast<bool>(sticky_error_);
    }

    // 派生类的配置错误也由 serve() 统一返回，保留首个错误。
    void record_config_error(std::error_code error) noexcept {
        if (!sticky_error_) {
            sticky_error_ = error;
        }
    }

    [[nodiscard]] bool has_timeout() const noexcept {
        return timeout_ < NO_TIMEOUT;
    }

    async::Task<util::Expected<>> server_loop(this auto &self, int listen_fd) {
        if (self.local_addr_) {
            util::LOG_INFO("Nexio-Server listening on {}",
                           self.local_addr_->to_formatted_string());
        }
        constexpr auto retry_delay = std::chrono::milliseconds(100);
        AcceptReserve reserve;
        async::ReadAwaiter readable{listen_fd};
        const auto token = co_await async::current_stop_token();

        while (true) {
            reserve.replenish();
            co_awaits readable;

            // 排空接入队列，持续有新连接时也响应取消。
            while (!token.stop_requested()) {
                tcp::Address peer;
                auto accepted = tcp::Socket::accept(listen_fd, &peer);
                if (accepted) {
                    auto result = self.dispatch_client(
                        util::UniqueFd{*accepted}, peer, token);
                    if (result) {
                        continue;
                    }
                    const auto ec = result.error();
                    util::LOG_WARN("Server dispatch failed: {}", ec.message());
                    if (ec !=
                        util::make_error_code(util::Error::ResourceExhausted)) {
                        continue;
                    }
                    co_awaits async::sleep_for(retry_delay);
                    break;
                }

                const auto ec = accepted.error();
                if (ec == std::errc::operation_would_block) {
                    break;
                }
                if (ec == std::errc::interrupted ||
                    ec == std::errc::connection_aborted) {
                    continue;
                }
                if (ec ==
                        util::make_error_code(util::Error::InvalidOperation) ||
                    ec == std::errc::invalid_argument ||
                    ec == std::errc::not_a_socket) {
                    co_return util::Unexpected{ec};
                }

                if (ec ==
                    util::make_error_code(util::Error::ResourceExhausted)) {
                    reserve.drop_pending(listen_fd);
                }
                util::LOG_WARN("Server accept failed: {}", ec.message());
                co_awaits async::sleep_for(retry_delay);
                break;
            }
        }
    }

    std::chrono::nanoseconds timeout_{NO_TIMEOUT};

  private:
    // 每个连接占用两个 fd。耗尽时临时释放预留 fd，接收并关闭一个排队连接。
    struct AcceptReserve {
        util::UniqueFd fds[2];

        void replenish() {
            for (auto &fd : fds) {
                if (fd.get() < 0) {
                    fd.reset(::open("/dev/null", O_RDONLY | O_CLOEXEC));
                }
            }
        }

        void drop_pending(int listen_fd) {
            if (fds[0].get() >= 0 || fds[1].get() >= 0) {
                fds[0].reset();
                fds[1].reset();
                if (auto pending = tcp::Socket::accept(listen_fd)) {
                    (void)tcp::Socket::close(*pending);
                }
            }
            replenish();
        }
    };

    struct Slot : util::noncopyable {
        explicit Slot(std::counting_semaphore<> *slots) noexcept
            : slots(slots) {
        }

        Slot(Slot &&other) noexcept
            : slots(std::exchange(other.slots, nullptr)) {
        }

        ~Slot() {
            if (slots) {
                slots->release();
            }
        }

        std::counting_semaphore<> *slots;
    };

    struct Connection {
        Slot slot;
        Stream stream;
    };

    util::Expected<> dispatch_client(this auto &self,
                                     util::UniqueFd read_fd,
                                     const tcp::Address &peer,
                                     std::stop_token token) {
        if (self.slots_ && !self.slots_->try_acquire()) {
            return {};
        }
        Slot slot{self.slots_ ? &*self.slots_ : nullptr};

        auto stream = Stream::create(std::move(read_fd));
        if (!stream) {
            return util::Unexpected{stream.error()};
        }

        if (auto exp = tcp::Socket::set_no_delay(stream->read_fd); !exp) {
            return exp;
        }
        if (self.on_accept_) {
            try {
                self.on_accept_(stream->read_fd, peer);
            } catch (...) {
                util::LOG_WARN("on_accept callback failed");
                return {};
            }
        }
        return async::spawn(
            self.serve_client(Connection{std::move(slot), std::move(*stream)}),
            std::move(token));
    }

    async::Task<void> serve_client(this auto &self, Connection connection) {
        try {
            if (auto result = co_await self.handle_client(connection.stream);
                !result && result.error() !=
                               util::make_error_code(util::Error::Cancelled)) {
                util::LOG_WARN("Client error: {}", result.error().message());
            }
        } catch (const std::exception &e) {
            util::LOG_WARN("Client handler failed: {}", e.what());
        } catch (...) {
            util::LOG_WARN("Client handler failed with an unknown exception");
        }
    }

    std::atomic_flag running_{};
    std::optional<tcp::Address> local_addr_;
    std::error_code sticky_error_;
    std::optional<std::counting_semaphore<>> slots_;
    std::function<void(int, const tcp::Address &)> on_accept_;
};
} // namespace nexio::net
