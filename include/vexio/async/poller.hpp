#pragma once

#include "vexio/util/expected.hpp"
#include "vexio/util/noncopyable.hpp"
#include <algorithm>
#include <cerrno>
#include <cstddef>
#include <cstdint>
#include <span>
#include <sys/epoll.h>
#include <system_error>
#include <unistd.h>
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
        epfd_ = ::epoll_create1(EPOLL_CLOEXEC);
        if (epfd_ == -1) {
            return util::Unexpected{util::from_errno(errno)};
        }
        return {};
    }

    ~Poller() {
        if (epfd_ >= 0) {
            ::close(epfd_);
        }
    }

    util::Expected<> add(const FdRegistration &event) {
        if (evs_.size() <= registered_) {
            const size_t grow = evs_.size() < 1024
                                    ? evs_.size() * 2
                                    : evs_.size() + evs_.size() / 2;
            evs_.resize(std::max<size_t>(grow, 64));
        }

        return ctl(EPOLL_CTL_ADD, event).transform([this]() { ++registered_; });
    }

    util::Expected<> modify(const FdRegistration &event) {
        return ctl(EPOLL_CTL_MOD, event);
    }

    util::Expected<> remove(const FdRegistration &event) {
        return ctl(EPOLL_CTL_DEL, event).transform([this]() {
            this->registered_--;
        });
    }

    // The returned view is valid until the next wait() or Poller destruction.
    auto wait(int timeout_ms) -> util::Expected<std::span<const WaitId>> {
        if (evs_.empty()) {
            evs_.resize(64);
        }

        const int n = ::epoll_wait(
            epfd_, evs_.data(), static_cast<int>(evs_.size()), timeout_ms);

        if (n == -1) {
            if (errno == EINTR) {
                return {};
            }
            return util::Unexpected{util::from_errno(errno)};
        } else if (n == 0) {
            return {};
        }

        const auto count = static_cast<std::size_t>(n);
        if (ready_.size() < count) {
            const std::size_t size = ready_.size();
            const auto grow = size < 1024 ? size * 2 : size + size / 2;
            ready_.resize(std::max({count, grow, std::size_t{64}}));
        }

        for (std::size_t i = 0; i < count; ++i) {
            ready_[i] = static_cast<WaitId>(evs_[i].data.u64);
        }

        return std::span<const WaitId>{ready_.data(), count};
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

    int epfd_{-1};
    size_t registered_{0};
    std::vector<epoll_event> evs_;
    std::vector<WaitId> ready_;
};
} // namespace detail
} // namespace vexio::async
