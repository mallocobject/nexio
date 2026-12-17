#pragma once

namespace vexio::util {
class noncopyable {
  public:
    noncopyable(const noncopyable &) = delete;
    noncopyable &operator=(const noncopyable &) = delete;

  protected:
    noncopyable() = default;
    ~noncopyable() noexcept = default;
};
} // namespace vexio::util