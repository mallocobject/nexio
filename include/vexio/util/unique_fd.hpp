#pragma once

#include "vexio/util/noncopyable.hpp"
#include <unistd.h>
#include <utility>

namespace vexio::detail {
class UniqueFd : noncopyable {
  public:
    explicit UniqueFd(int fd = -1) noexcept : fd_(fd) {
    }

    UniqueFd(UniqueFd &&other) noexcept : fd_(other.release()) {
    }

    UniqueFd &operator=(UniqueFd &&other) noexcept {
        if (this != &other) {
            reset(other.release());
        }

        return *this;
    }

    ~UniqueFd() {
        reset();
    }

    [[nodiscard]] int get() const noexcept {
        return fd_;
    }

    operator int() const noexcept {
        return fd_;
    }

    bool operator==(const UniqueFd &other) const noexcept {
        return fd_ == other.fd_;
    }

    bool operator==(int fd) const noexcept {
        return fd_ == fd;
    }

    auto operator<=>(int fd) const noexcept {
        return fd_ <=> fd;
    }

    int release() noexcept {
        return std::exchange(fd_, -1);
    }

    void reset(int fd = -1) noexcept {
        const int old = std::exchange(fd_, fd);
        if (old >= 0 && old != fd) {
            (void)::close(old);
        }
    }

  private:
    int fd_;
};
} // namespace vexio::detail
