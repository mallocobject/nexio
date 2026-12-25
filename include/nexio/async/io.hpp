#pragma once

#include "nexio/async/loop.hpp"
#include "nexio/async/poller.hpp"
#include "nexio/async/task.hpp"
#include "nexio/util/expected.hpp"
#include <cerrno>
#include <coroutine>
#include <cstddef>
#include <cstdint>
#include <sys/types.h>
#include <unistd.h>

namespace nexio::async {
enum class FdEvent : std::uint32_t {
    Read = detail::FdRegistration::ReadEvent,
    Write = detail::FdRegistration::WriteEvent,
};

// 同一 fd 同时只允许一个非阻塞未决等待，等待结束前不得关闭。
template <FdEvent Event>
struct FdAwaiter {
    explicit FdAwaiter(int fd) noexcept : fd_(fd) {
    }

    bool await_ready() const noexcept {
        return false;
    }

    template <typename P>
    bool await_suspend(std::coroutine_handle<P> handle) {
        return detail::current_reactor().wait(
            handle.promise(),
            detail::FdRegistration{.fd_ = fd_,
                                   .flags_ = static_cast<std::uint32_t>(Event) |
                                             EPOLLONESHOT},
            result_);
    }

    util::Expected<> await_resume() noexcept {
        return result_;
    }

  private:
    int fd_;
    util::Expected<> result_;
};

using ReadAwaiter = FdAwaiter<FdEvent::Read>;
using WriteAwaiter = FdAwaiter<FdEvent::Write>;

inline Task<util::Expected<size_t>> read(int fd, void *buf, size_t nbytes) {
    const auto token = co_await current_stop_token();
    while (true) {
        co_awaits ReadAwaiter{fd};
        if (token.stop_requested()) {
            co_return util::Unexpected{
                util::make_error_code(util::Error::Cancelled)};
        }

        const ssize_t n = ::read(fd, buf, nbytes);
        if (n >= 0) {
            co_return static_cast<size_t>(n);
        }

        if (errno != EINTR && errno != EAGAIN && errno != EWOULDBLOCK) {
            co_return util::Unexpected{util::from_errno(errno)};
        }
    }
}

inline Task<util::Expected<size_t>>
write(int fd, const void *buf, size_t nbytes) {
    const auto token = co_await current_stop_token();
    const char *data = reinterpret_cast<const char *>(buf);
    size_t written = 0;

    while (written < nbytes) {
        if (token.stop_requested()) {
            co_return util::Unexpected{
                util::make_error_code(util::Error::Cancelled)};
        }
        const ssize_t n = ::write(fd, data + written, nbytes - written);

        if (n > 0) {
            written += static_cast<size_t>(n);
            continue;
        }

        if (n == 0) {
            co_return util::Unexpected{util::from_errno(EIO)};
        }

        if (errno == EINTR) {
            continue;
        }

        if (errno != EAGAIN && errno != EWOULDBLOCK) {
            co_return util::Unexpected{util::from_errno(errno)};
        }

        co_awaits WriteAwaiter{fd};
    }

    co_return written;
}
} // namespace nexio::async
