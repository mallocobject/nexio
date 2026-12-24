#pragma once

#include <bit>
#include <cstdint>
#include <type_traits>

namespace nexio::util {
template <typename T>
    requires((std::is_integral_v<T> && !std::is_same_v<T, bool>) ||
             std::is_floating_point_v<T>)
constexpr T host2be(T x) noexcept {
    if constexpr (sizeof(T) == 1) {
        return x;
    } else if constexpr (std::endian::native == std::endian::big) {
        return x;
    } else if constexpr (std::is_integral_v<T>) {
        return std::byteswap(x);
    } else {
        static_assert(sizeof(T) == 4 || sizeof(T) == 8,
                      "host2be: floating point only supports 4/8 bytes");
        if constexpr (sizeof(T) == 4) {
            return std::bit_cast<T>(
                std::byteswap(std::bit_cast<std::uint32_t>(x)));
        } else {
            return std::bit_cast<T>(
                std::byteswap(std::bit_cast<std::uint64_t>(x)));
        }
    }
}

template <typename T>
    requires((std::is_integral_v<T> && !std::is_same_v<T, bool>) ||
             std::is_floating_point_v<T>)
constexpr T be2host(T x) noexcept {
    return host2be(x);
}
} // namespace nexio::util