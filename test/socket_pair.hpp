#pragma once

#include "check.hpp"
#include "nexio/util/unique_fd.hpp"
#include <array>
#include <sys/socket.h>

namespace nexio::test {
using SocketPair = std::array<util::UniqueFd, 2>;

inline SocketPair socket_pair() {
    int fds[2];
    check(::socketpair(
              AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0, fds) == 0,
          "socketpair failed");
    return {util::UniqueFd{fds[0]}, util::UniqueFd{fds[1]}};
}
} // namespace nexio::test
