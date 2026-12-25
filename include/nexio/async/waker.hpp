#pragma once

#include "nexio/util/logger.hpp"
#include <type_traits>

namespace nexio::async::detail {
struct Waker {
    using WakeFn = void (*)(void *) noexcept;

    WakeFn wake_fn{nullptr};
    void *context{nullptr};

    constexpr explicit operator bool() const noexcept {
        return wake_fn != nullptr;
    }

    void operator()() const noexcept {
        NEXIO_ASSERT(wake_fn != nullptr, "invoking an empty waker");
        wake_fn(context);
    }
};
static_assert(std::is_trivially_copyable_v<Waker>);
} // namespace nexio::async::detail
