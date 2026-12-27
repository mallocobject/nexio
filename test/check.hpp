#pragma once

#include "nexio/util/expected.hpp"
#include <stdexcept>
#include <system_error>
#include <utility>

namespace nexio::test {
inline void check(bool condition, const char *message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

template <typename T>
T require(util::Expected<T> result, const char *operation = nullptr) {
    if (!result) {
        if (operation) {
            throw std::system_error(result.error(), operation);
        }
        throw std::system_error(result.error());
    }
    return std::move(result).value();
}
} // namespace nexio::test
