#pragma once

#include "vexio/util/expected.hpp"
#include "vexio/util/noncopyable.hpp"
#include "vexio/util/unique_fd.hpp"
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <span>
#include <sys/epoll.h>
#include <vector>

namespace vexio::async {
namespace detail {
enum class WaitId : std::uint64_t { null = 0 };

inline util::Expected<WaitId> allocate_wait_id(WaitId &next) {
    const auto id = next;
    if (id == WaitId::null) [[unlikely]] {
        return util::Unexpected{
            util::make_error_code(util::Error::ResourceExhausted)};
    }
    next = static_cast<WaitId>(static_cast<std::uint64_t>(id) + 1);
    return id;
}
} // namespace detail

struct FdRegistration {
    inline static constexpr std::uint32_t ReadEvent{EPOLLIN};
    inline static constexpr std::uint32_t WriteEvent{EPOLLOUT};

    int fd_{-1};
    detail::WaitId wait_id_{detail::WaitId::null};
    std::uint32_t flags_{EPOLLONESHOT};
};

namespace detail {
class Poller : util::noncopyable {
  public:
    [[nodiscard]] util::Expected<> prepare() {
        if (epfd_ >= 0) {
            return {};
        }
        events_.resize(64);
        epfd_.reset(::epoll_create1(EPOLL_CLOEXEC));
        if (epfd_ == -1) {
            return util::Unexpected{util::from_errno(errno)};
        }
        return {};
    }

    util::Expected<> add(const FdRegistration &event) {
        if (registered_ == events_.size()) {
            const auto size = events_.size();
            events_.resize(size < 1024 ? size * 2 : size + size / 2);
        }
        return ctl(EPOLL_CTL_ADD, event).transform([this]() { ++registered_; });
    }

    util::Expected<> remove(const FdRegistration &event) {
        return ctl(EPOLL_CTL_DEL, event).transform([this]() { --registered_; });
    }

    // 视图借用事件缓冲区，在下次轮询或注册导致扩容前有效。
    auto wait(int timeout_ms) -> util::Expected<std::span<const epoll_event>> {
        const int count = ::epoll_wait(epfd_,
                                       events_.data(),
                                       static_cast<int>(events_.size()),
                                       timeout_ms);
        if (count < 0) {
            if (errno == EINTR) {
                return {};
            }
            return util::Unexpected{util::from_errno(errno)};
        }
        return std::span<const epoll_event>{events_.data(),
                                            static_cast<std::size_t>(count)};
    }

  private:
    util::Expected<> ctl(int op, const FdRegistration &event) {
        epoll_event ev{};
        ev.events = event.flags_;
        ev.data.u64 = static_cast<std::uint64_t>(event.wait_id_);

        if (::epoll_ctl(epfd_, op, event.fd_, &ev) == -1) {
            return util::Unexpected{util::from_errno(errno)};
        }

        return {};
    }

    util::UniqueFd epfd_;
    std::size_t registered_{0};
    std::vector<epoll_event> events_;
};
} // namespace detail
} // namespace vexio::async
