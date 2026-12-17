#pragma once

#include "vexio/async/expected.hpp"
#include "vexio/async/io.hpp"
#include "vexio/async/loop.hpp"
#include "vexio/async/poller.hpp"
#include "vexio/tcp/address.hpp"
#include "vexio/tcp/buffer.hpp"
#include "vexio/tcp/socket.hpp"
#include "vexio/util/noncopyable.hpp"
#include "vexio/util/unique_fd.hpp"
#include <cerrno>
#include <fcntl.h>
#include <utility>

namespace vexio::detail {

// 非阻塞字节流，non_block 由传递者保证
class Stream : noncopyable {
  public:
    Stream(Stream &&other) noexcept
        : read_fd(std::move(other.read_fd)),
          write_fd(std::move(other.write_fd)), sock_addr(other.sock_addr),
          read_buf(std::move(other.read_buf)),
          write_buf(std::move(other.write_buf)),
          read_awaiter_(std::move(other.read_awaiter_)),
          write_awaiter_(std::move(other.write_awaiter_)) {
    }

    Stream &operator=(Stream &&) = delete;

    ~Stream() = default;

    static Expected<Stream> create(UniqueFd &&fd) {
        UniqueFd w_fd{::fcntl(fd, F_DUPFD_CLOEXEC, 0)};
        if (w_fd == -1) {
            return Unexpected{from_errno(errno)};
        }

        return Stream{std::move(fd), std::move(w_fd)};
    }

    static Stream create(UniqueFd &&reader, UniqueFd &&writer) {
        VEXIO_ASSERT(reader >= 0 && writer >= 0, "invalid stream descriptors");
        VEXIO_ASSERT(reader != writer, "stream requires distinct descriptors");

        return Stream{std::move(reader), std::move(writer)};
    }

    void set_local_addr(const Address &addr) {
        sock_addr = addr;
    }

    Task<Expected<>> shutdown() {
        if (write_fd < 0) {
            co_return Expected<>{};
        }

        co_await co_await flush();

        auto result = Socket::shutdown(write_fd, SHUT_WR);
        write_fd.reset();

        co_return result;
    }

    // 返回 0 表示对端断开，EOF
    Task<Expected<std::size_t>> read() {
        while (true) {
            auto result = read_buf.read_fd(read_fd);
            if (!result) {
                if (result.error() == make_error_code(Error::BrokenPipe)) {
                    co_return std::size_t{0};
                }
                co_return result;
            }
            if (*result != 0) {
                co_return *result;
            }
            co_await co_await read_awaiter_;
        }
    }

    Task<Expected<>> write(std::string_view data) {
        const char *ptr = data.data();
        size_t remaining = data.size();

        // 缓冲里没有积压时才绕过它直写 fd；否则直接写会插到积压数据前面，
        if (write_buf.readable_bytes() == 0) {
            while (remaining > 0) {
                const ssize_t n = ::write(write_fd, ptr, remaining);
                if (n > 0) {
                    ptr += n;
                    remaining -= static_cast<size_t>(n);
                    continue;
                }
                if (n == 0) [[unlikely]] {
                    co_return Unexpected{make_error_code(Error::BrokenPipe)};
                }
                if (errno == EINTR) {
                    continue;
                }
                if (errno == EWOULDBLOCK || errno == EAGAIN) {
                    write_buf.append(ptr, remaining);
                    remaining = 0;
                    break;
                }
                co_return Unexpected{from_errno(errno)};
            }
        } else if (!data.empty()) {
            write_buf.append(data);
        }

        if (write_buf.readable_bytes() == 0) {
            co_return Expected<>{};
        }
        co_return co_await flush();
    }

    Task<Expected<>> write_many(std::span<const std::string_view> parts) {
        constexpr size_t kMaxIov = 8;

        if (write_buf.readable_bytes() == 0 && parts.size() <= kMaxIov) {
            std::array<iovec, kMaxIov> iov{};
            size_t cnt = 0;
            for (const auto part : parts) {
                if (part.empty()) {
                    continue;
                }
                iov[cnt].iov_base = const_cast<char *>(part.data());
                iov[cnt].iov_len = part.size();
                ++cnt;
            }

            size_t done = 0;
            if (cnt > 0) {
                const ssize_t n =
                    ::writev(write_fd, iov.data(), static_cast<int>(cnt));
                if (n > 0) {
                    done = static_cast<size_t>(n);
                } else if (n == 0) [[unlikely]] {
                    co_return Unexpected{make_error_code(Error::BrokenPipe)};
                } else if (errno != EINTR && errno != EWOULDBLOCK &&
                           errno != EAGAIN) {
                    co_return Unexpected{from_errno(errno)};
                }
            }

            size_t skip = done;
            for (const auto part : parts) {
                if (skip >= part.size()) {
                    skip -= part.size();
                    continue;
                }
                write_buf.append(part.substr(skip));
                skip = 0;
            }

            // 一次 writev 全发完
            if (write_buf.readable_bytes() == 0) {
                co_return Expected<>{};
            }
        } else {
            for (const auto part : parts) {
                write_buf.append(part);
            }
        }

        co_return co_await flush();
    }

    UniqueFd read_fd{-1};
    UniqueFd write_fd{-1};

    Address sock_addr{};

    Buffer read_buf{};
    Buffer write_buf{};

  private:
    Stream(UniqueFd &&fd1, UniqueFd &&fd2)
        : read_fd(std::move(fd1)), write_fd(std::move(fd2)),
          read_awaiter_(read_fd), write_awaiter_(write_fd) {
    }

    Task<Expected<>> flush() {
        while (write_buf.readable_bytes() > 0) {
            const ssize_t n =
                ::write(write_fd, write_buf.peek(), write_buf.readable_bytes());
            if (n > 0) {
                write_buf.retrieve(static_cast<size_t>(n));
                continue;
            }
            if (n == 0) [[unlikely]] {
                co_return Unexpected{make_error_code(Error::BrokenPipe)};
            }
            if (errno == EINTR) {
                continue;
            }
            if (errno == EWOULDBLOCK || errno == EAGAIN) {
                // 等待可写
                co_await co_await write_awaiter_;
                continue;
            }
            co_return Unexpected{from_errno(errno)};
        }

        co_return Expected<>{};
    }

    FdAwaiter<FdRegistration::ReadEvent> read_awaiter_;
    FdAwaiter<FdRegistration::WriteEvent> write_awaiter_;
};
} // namespace vexio::detail
