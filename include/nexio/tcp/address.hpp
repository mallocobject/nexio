#pragma once

#include "nexio/util/endian.hpp"
#include "nexio/util/expected.hpp"
#include <array>
#include <bit>
#include <charconv>
#include <concepts>
#include <cstddef>
#include <cstdint>
#include <format>
#include <functional>
#include <netinet/in.h>
#include <optional>
#include <string>
#include <string_view>
#include <sys/socket.h>
#include <system_error>
#include <utility>

namespace nexio::tcp {
namespace detail {
// xxx.xxx.xxx.xxx -> [xxx, xxx, xxx, xxx]
inline std::optional<std::array<std::byte, 4>>
parse_ipv4(std::string_view text) noexcept {
    std::array<std::byte, 4> out{};

    std::size_t pos = 0;
    for (std::size_t i = 0; i < 4; ++i) {
        const auto dot = text.find('.', pos);
        const bool is_last = (i == 3);

        if (is_last ? (dot != std::string_view::npos)
                    : (dot == std::string_view::npos)) {
            return std::nullopt;
        }

        const auto part =
            is_last ? text.substr(pos) : text.substr(pos, dot - pos);
        if (part.empty() || part.size() > 3) {
            return std::nullopt;
        }
        if (part.size() > 1 && part.front() == '0') {
            return std::nullopt;
        }

        unsigned value = 0;
        const auto *first = part.data();
        const auto *last = first + part.size();
        const auto [ptr, ec] = std::from_chars(first, last, value);
        if (ec != std::errc{} || ptr != last || value > 255) {
            return std::nullopt;
        }

        out[i] = static_cast<std::byte>(value);
        pos = dot + 1;
    }

    return out;
}

} // namespace detail

class Address {
  public:
    using Octets = std::array<std::byte, 4>;

    constexpr Address() noexcept = default;

    constexpr Address(Octets ip, uint16_t port) noexcept
        : addr_{.sin_family = AF_INET,
                .sin_port = util::host2be(port),
                .sin_addr = {.s_addr = std::bit_cast<std::uint32_t>(ip)},
                .sin_zero = {}} {
    }

    explicit constexpr Address(std::uint16_t port,
                               bool loopback_only = true) noexcept
        : Address(loopback_only ? Octets{std::byte{127},
                                         std::byte{0},
                                         std::byte{0},
                                         std::byte{1}}
                                : Octets{},
                  port) {
    }

    [[nodiscard]] static util::Expected<Address>
    parse(std::string_view ip, std::uint16_t port) noexcept {
        if (auto parsed = detail::parse_ipv4(ip)) {
            return Address{*parsed, port};
        }
        return util::Unexpected{
            util::make_error_code(util::Error::InvalidAddress)};
    }

    explicit constexpr Address(const sockaddr_in &sa) noexcept : addr_(sa) {
    }

    constexpr Octets octets() const noexcept {
        return std::bit_cast<Octets>(addr_.sin_addr.s_addr);
    }

    constexpr std::uint16_t port() const noexcept {
        return util::be2host(addr_.sin_port);
    }

    std::string ip() const {
        const auto o = octets();
        return std::format("{}.{}.{}.{}",
                           std::to_integer<unsigned>(o[0]),
                           std::to_integer<unsigned>(o[1]),
                           std::to_integer<unsigned>(o[2]),
                           std::to_integer<unsigned>(o[3]));
    }

    std::string to_formatted_string() const {
        return std::format("{}:{}", ip(), port());
    }

    constexpr sockaddr_in to_sockaddr_in() const noexcept {
        return addr_;
    }

    constexpr bool operator==(const Address &other) const noexcept {
        return addr_.sin_family == other.addr_.sin_family &&
               addr_.sin_port == other.addr_.sin_port &&
               addr_.sin_addr.s_addr == other.addr_.sin_addr.s_addr;
    }

  private:
    sockaddr_in addr_{}; // 0.0.0.0:0
};

namespace detail {
// const int rc = with_sockaddr(addr, [&](const sockaddr *sa, socklen_t len) {
//     return ::bind(fd, sa, len);
// });
template <typename Fn>
decltype(auto) with_sockaddr(const Address &addr, Fn &&fn)
    requires std::invocable<Fn, const struct sockaddr *, socklen_t>
{
    const sockaddr_in sa = addr.to_sockaddr_in();
    // return std::forward<Fn>(fn)(reinterpret_cast<const struct sockaddr
    // *>(&sa),
    //                             static_cast<socklen_t>(sizeof(sa)));

    return std::invoke(std::forward<Fn>(fn),
                       reinterpret_cast<const sockaddr *>(&sa),
                       static_cast<socklen_t>(sizeof(sa)));
}
} // namespace detail
} // namespace nexio::tcp

template <>
struct std::formatter<nexio::tcp::Address, char>
    : std::formatter<std::string, char> {
    auto format(const nexio::tcp::Address &addr,
                std::format_context &ctx) const {
        return std::format_to(ctx.out(), "{}:{}", addr.ip(), addr.port());
    }
};
