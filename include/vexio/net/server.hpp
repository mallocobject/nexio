#pragma once

#include "vexio/async/io.hpp"
#include "vexio/async/loop.hpp"
#include "vexio/async/poller.hpp"
#include "vexio/async/sleep.hpp"
#include "vexio/async/task.hpp"
#include "vexio/net/stream.hpp"
#include "vexio/tcp/address.hpp"
#include "vexio/tcp/socket.hpp"
#include "vexio/util/expected.hpp"
#include "vexio/util/logger.hpp"
#include "vexio/util/noncopyable.hpp"
#include "vexio/util/unique_fd.hpp"
#include <atomic>
#include <chrono>
#include <csignal>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <fcntl.h>
#include <functional>
#include <latch>
#include <limits>
#include <optional>
#include <semaphore>
#include <string_view>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

namespace vexio::net {
class Server : util::noncopyable {
  public:
    static constexpr std::chrono::hours NO_TIMEOUT{24 * 365};

    static constexpr size_t UNLIMITED_CONNECTIONS =
        std::numeric_limits<size_t>::max();

    virtual ~Server() = default;

    // 多个 async::Loop 可能并发调用回调，fd 仅供借用。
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
                self.sticky_error_ =
                    util::make_error_code(util::Error::InvalidOperation);
            } else {
                self.slots_.emplace(n);
            }
        }
        return self;
    }

    // 等 loop 数量确定后，在 start 中一次性创建所有监听 socket。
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
            self.sticky_error_ = address.error();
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

    auto &loop(this auto &self, size_t loop_count = 1) {
        if (!self.sticky_error_) {
            if (loop_count == 0 ||
                loop_count > static_cast<size_t>(std::latch::max())) {
                self.sticky_error_ =
                    util::make_error_code(util::Error::InvalidOperation);
            } else {
                self.loop_count_ = loop_count;
            }
        }
        return self;
    }

    // 阻塞运行，调用线程的 async::Loop 必须空闲且没有待处理任务。
    // 配置和派生对象必须在所有 async::Loop 退出前保持有效。
    util::Expected<> start(this auto &self) try {
        if (self.sticky_error_) {
            return util::Unexpected{self.sticky_error_};
        }
        if (!self.local_addr_) {
            return util::Unexpected{
                util::make_error_code(util::Error::InvalidOperation)};
        }

        auto listeners = self.make_listeners();
        if (!listeners) {
            return util::Unexpected{listeners.error()};
        }

        std::signal(SIGPIPE, SIG_IGN);
        std::vector<util::Expected<>> results(self.loop_count_);

        // 所有线程和 epoll 实例都创建成功后，才允许任一线程进入 accept。
        std::latch ready{static_cast<std::ptrdiff_t>(self.loop_count_)};
        std::atomic<bool> failed{false};
        auto run_loop = [&](size_t i) {
            async::Loop *loop = nullptr;
            try {
                loop = &async::Loop::current();
                results[i] = loop->prepare();
                // 运行失败时只能清理本次启动拥有的协程。
                if (results[i] && !loop->empty()) {
                    results[i] = util::Unexpected{
                        util::make_error_code(util::Error::InvalidOperation)};
                }
            } catch (const std::system_error &e) {
                results[i] = util::Unexpected{e.code()};
            } catch (...) {
                results[i] = util::Unexpected{
                    util::make_error_code(util::Error::ResourceExhausted)};
            }
            if (!results[i]) {
                failed = true;
            }
            ready.arrive_and_wait();
            if (failed) {
                return;
            }

            try {
                if (i == 0) {
                    util::LOG_INFO("Vexio-Server listening on {}",
                                   self.local_addr_->to_formatted_string());
                }
                auto submitted = async::spawn(
                    *loop,
                    self.run_listener(std::move((*listeners)[i]), results[i]));
                if (!submitted) {
                    results[i] = util::Unexpected{submitted.error()};
                } else if (auto result = loop->run(); !result) {
                    results[i] = result;
                }
            } catch (const std::system_error &e) {
                results[i] = util::Unexpected{e.code()};
            } catch (...) {
                results[i] = util::Unexpected{
                    util::make_error_code(util::Error::InvalidOperation)};
            }
            if (!results[i]) {
                // 监听任务借用了 self 和 results，不能在 start 返回后恢复。
                loop->discard_pending();
                util::LOG_ERROR("Server loop {} failed: {}",
                                i,
                                results[i].error().message());
            }
        };

        std::vector<std::jthread> threads;
        threads.reserve(self.loop_count_ - 1);
        try {
            for (size_t i = 1; i < self.loop_count_; ++i) {
                threads.emplace_back(run_loop, i);
            }
        } catch (const std::system_error &e) {
            failed = true;
            ready.count_down(self.loop_count_ - threads.size());
            return util::Unexpected{e.code()};
        } catch (...) {
            failed = true;
            ready.count_down(self.loop_count_ - threads.size());
            return util::Unexpected{
                util::make_error_code(util::Error::ResourceExhausted)};
        }
        run_loop(0);
        for (auto &thread : threads) {
            thread.join();
        }
        for (const auto &result : results) {
            if (!result) {
                return result;
            }
        }
        return {};
    } catch (const std::system_error &e) {
        return util::Unexpected{e.code()};
    }

  protected:
    Server() = default;

    [[nodiscard]] bool has_config_error() const noexcept {
        return static_cast<bool>(sticky_error_);
    }

    // 派生类的配置错误也由 start() 统一返回，保留首个错误。
    void record_config_error(std::error_code error) noexcept {
        if (!sticky_error_) {
            sticky_error_ = error;
        }
    }

    [[nodiscard]] bool has_timeout() const noexcept {
        return timeout_ < NO_TIMEOUT;
    }

    template <typename Self>
    async::Task<util::Expected<>> server_loop(this Self &self, int listen_fd) {
        // 每个连接需要一个读 fd 和一个指向同一 socket 的写 fd。
        util::UniqueFd idle[2];
        auto replenish = [&idle] {
            for (auto &fd : idle) {
                if (fd.get() < 0) {
                    fd.reset(::open("/dev/null", O_RDONLY | O_CLOEXEC));
                }
            }
        };
        async::FdAwaiter<async::FdRegistration::ReadEvent> readable{listen_fd};
        constexpr size_t kAcceptBatch = 64;

        while (true) {
            replenish();
            co_awaits readable;

            // 达到上限后重新等待，让其他 ready 协程获得执行机会。
            for (size_t i = 0; i < kAcceptBatch; ++i) {
                tcp::Address peer;
                auto accepted = tcp::Socket::accept(listen_fd, &peer);
                if (accepted) {
                    auto result =
                        self.dispatch_client(util::UniqueFd{*accepted}, peer);
                    if (!result) {
                        util::LOG_WARN("Server dispatch failed: {}",
                                       result.error().message());
                        if (result.error() ==
                            util::make_error_code(
                                util::Error::ResourceExhausted)) {
                            co_awaits async::sleep_for(
                                std::chrono::milliseconds(100));
                            break;
                        }
                    }
                    continue;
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

                // fd 耗尽时释放预留名额，尝试接收并关闭一个排队连接。
                if (ec ==
                    util::make_error_code(util::Error::ResourceExhausted)) {
                    if (idle[0].get() >= 0 || idle[1].get() >= 0) {
                        idle[0].reset();
                        idle[1].reset();
                        if (auto pending = tcp::Socket::accept(listen_fd)) {
                            (void)tcp::Socket::close(*pending);
                        }
                    }
                    replenish();
                }
                util::LOG_WARN("Server accept failed: {}", ec.message());
                co_awaits async::sleep_for(std::chrono::milliseconds(100));
                break;
            }
        }
    }

    std::chrono::nanoseconds timeout_{NO_TIMEOUT};

  private:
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

    util::Expected<std::vector<util::UniqueFd>> make_listeners() {
        std::vector<util::UniqueFd> listeners;
        listeners.reserve(loop_count_);
        auto local = *local_addr_;
        for (size_t i = 0; i < loop_count_; ++i) {
            auto socket = tcp::Socket::socket();
            if (!socket) {
                return util::Unexpected{socket.error()};
            }
            const int fd = listeners.emplace_back(*socket).get();
            if (auto r = tcp::Socket::set_reuse_addr(fd); !r) {
                return util::Unexpected{r.error()};
            }
            if (loop_count_ > 1) {
                if (auto r = tcp::Socket::set_reuse_port(fd); !r) {
                    return util::Unexpected{r.error()};
                }
            }
            if (auto r = tcp::Socket::bind(fd, local); !r) {
                return util::Unexpected{r.error()};
            }
            if (local.port() == 0) {
                auto bound = tcp::Socket::get_socket_name(fd);
                if (!bound) {
                    return util::Unexpected{bound.error()};
                }
                local = *bound;
            }
            if (auto r = tcp::Socket::listen(fd); !r) {
                return util::Unexpected{r.error()};
            }
        }
        local_addr_ = local;
        return listeners;
    }

    template <typename Self>
    async::Task<void> run_listener(this Self &self,
                                   util::UniqueFd listener,
                                   util::Expected<> &result) {
        result = co_await self.server_loop(listener);
    }

    template <typename Self>
    util::Expected<> dispatch_client(this Self &self,
                                     util::UniqueFd read_fd,
                                     const tcp::Address &peer) {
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
        auto submitted = async::spawn(
            async::Loop::current(),
            self.serve_client(Connection{std::move(slot), std::move(*stream)}));
        if (!submitted) {
            return util::Unexpected{submitted.error()};
        }

        return {};
    }

    template <typename Self>
    async::Task<void> serve_client(this Self &self, Connection connection) {
        try {
            if (auto result = co_await self.handle_client(connection.stream);
                !result) {
                util::LOG_WARN("Client error: {}", result.error().message());
            }
        } catch (const std::exception &e) {
            util::LOG_WARN("Client handler failed: {}", e.what());
        } catch (...) {
            util::LOG_WARN("Client handler failed with an unknown exception");
        }
    }

    std::optional<tcp::Address> local_addr_;
    size_t loop_count_{1};
    std::error_code sticky_error_;
    std::optional<std::counting_semaphore<>> slots_;
    std::function<void(int, const tcp::Address &)> on_accept_;
};
} // namespace vexio::net
