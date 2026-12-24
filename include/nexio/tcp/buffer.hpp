#pragma once

#include "nexio/util/endian.hpp"
#include "nexio/util/expected.hpp"
#include "nexio/util/logger.hpp"
#include "nexio/util/noncopyable.hpp"

#include <algorithm>
#include <array>
#include <bit>
#include <cerrno>
#include <concepts>
#include <cstddef>
#include <optional>
#include <ranges>
#include <span>
#include <string>
#include <string_view>
#include <sys/types.h>
#include <sys/uio.h>
#include <utility>
#include <vector>

namespace nexio::tcp {

// 字节流读缓冲区：prepend / append / retrieve 三段式布局
//
//   [0, rptr_)          已读空间，留给 prepend 往回填协议头
//   [rptr_, wptr_)      可读数据
//   [wptr_, data_.size())  可写空间
class Buffer : util::noncopyable {
  public:
    static constexpr std::size_t kShrinkThreshold = 16 * 1024;
    static constexpr std::size_t kInitBufferSize = 1024;
    static constexpr std::size_t kPrependSize = 32;
    static constexpr std::array<std::byte, 2> kCRLF{std::byte{'\r'},
                                                    std::byte{'\n'}};

    Buffer() : data_(kInitBufferSize) {
    }

    Buffer(Buffer &&other) noexcept
        : data_(std::move(other.data_)), rptr_(std::exchange(other.rptr_, 0)),
          wptr_(std::exchange(other.wptr_, 0)) {
    }

    Buffer &operator=(Buffer &&other) noexcept {
        if (this == &other) {
            return *this;
        }

        data_ = std::move(other.data_);
        rptr_ = std::exchange(other.rptr_, 0);
        wptr_ = std::exchange(other.wptr_, 0);

        return *this;
    }

    void swap(Buffer &other) noexcept {
        data_.swap(other.data_);
        std::swap(rptr_, other.rptr_);
        std::swap(wptr_, other.wptr_);
    }

    // ------------------------------ 容量查询 ------------------------------

    [[nodiscard]] std::size_t readable_bytes() const noexcept {
        NEXIO_ASSERT(wptr_ >= rptr_, "Buffer read offset exceeds write offset");
        return wptr_ - rptr_;
    }

    [[nodiscard]] std::size_t writable_bytes() const noexcept {
        NEXIO_ASSERT(data_.size() >= wptr_,
                     "Buffer write offset exceeds capacity");
        return data_.size() - wptr_;
    }

    [[nodiscard]] std::size_t prependable_bytes() const noexcept {
        return rptr_;
    }

    [[nodiscard]] std::size_t capacity() const noexcept {
        return data_.size();
    }

    // ------------------------------ 区间视图 ------------------------------

    [[nodiscard]] std::span<const std::byte> readable() const noexcept {
        return {data_.data() + rptr_, readable_bytes()};
    }

    [[nodiscard]] std::span<std::byte> writable() noexcept {
        return {data_.data() + wptr_, writable_bytes()};
    }

    [[nodiscard]] const char *peek() const noexcept {
        return reinterpret_cast<const char *>(data_.data() + rptr_);
    }

    [[nodiscard]] std::string_view peek_string() const noexcept {
        return {peek(), readable_bytes()};
    }

    // -------------------------------- 取出 --------------------------------

    void retrieve(std::size_t len) noexcept {
        NEXIO_ASSERT(len <= readable_bytes(),
                     "Buffer::retrieve: not enough readable data");
        if (len < readable_bytes()) {
            rptr_ += len;
        } else {
            retrieve_all();
        }
    }

    [[nodiscard]] std::string retrieve_string(std::size_t len) {
        NEXIO_ASSERT(len <= readable_bytes(),
                     "Buffer::retrieve_string: not enough readable data");
        std::string result(peek(), len);
        retrieve(len);
        return result;
    }

    // -------------------------------- 写入 --------------------------------

    void append(std::span<const std::byte> data) {
        ensure_writable_bytes(data.size());
        std::ranges::copy(data,
                          data_.begin() + static_cast<std::ptrdiff_t>(wptr_));
        wptr_ += data.size();
    }

    void append(std::string_view data) {
        append(std::as_bytes(std::span{data}));
    }

    void append(const char *data, std::size_t len) {
        append(std::string_view{data, len});
    }

    void prepend(std::span<const std::byte> data) {
        NEXIO_ASSERT(data.size() <= prependable_bytes(),
                     "Buffer::prepend: not enough prependable space");

        rptr_ -= data.size();
        std::ranges::copy(data,
                          data_.begin() + static_cast<std::ptrdiff_t>(rptr_));
    }

    void prepend(std::string_view data) {
        prepend(std::as_bytes(std::span{data}));
    }

    // 保证至少 len 字节可写（必要时扩容或把数据搬到头部）
    void ensure_writable_bytes(std::size_t len) {
        if (len > writable_bytes()) {
            extend_space(len);
        }
    }

    void shrink(std::size_t extra_size) {
        Buffer tmp;
        tmp.ensure_writable_bytes(readable_bytes() + extra_size);
        tmp.append(readable());
        swap(tmp);
    }

    // 供高频调用（例如每处理完一个请求就调一次）
    void try_shrink() {
        const std::size_t target =
            kPrependSize + readable_bytes() + kInitBufferSize;
        if (data_.size() > std::max(target, kShrinkThreshold)) {
            shrink(kInitBufferSize); // 留出裕量
        }
    }

    // ------------------------------- 整数 --------------------------------

    template <std::integral T>
        requires(!std::same_as<T, bool>)
    void append_integer(T x) {
        append(
            std::bit_cast<std::array<std::byte, sizeof(T)>>(util::host2be(x)));
    }

    template <std::integral T>
        requires(!std::same_as<T, bool>)
    void prepend_integer(T x) {
        prepend(
            std::bit_cast<std::array<std::byte, sizeof(T)>>(util::host2be(x)));
    }

    template <std::integral T>
        requires(!std::same_as<T, bool>)
    [[nodiscard]] util::Expected<T> peek_integer() const noexcept {
        if (readable_bytes() < sizeof(T)) [[unlikely]] {
            return util::Unexpected{
                util::make_error_code(util::Error::InsufficientData)};
        }
        std::array<std::byte, sizeof(T)> raw{};
        std::ranges::copy(readable().first(sizeof(T)), raw.begin());
        return util::be2host(std::bit_cast<T>(raw));
    }

    template <std::integral T>
        requires(!std::same_as<T, bool>)
    [[nodiscard]] util::Expected<T> retrieve_integer() noexcept {
        auto result = peek_integer<T>();
        if (result) {
            retrieve(sizeof(T));
        }
        return result;
    }

    // ------------------------------- 查找 --------------------------------

    // 返回 CRLF 在可读区间里的起始偏移，没找到返回 nullopt
    // 返回偏移而非裸指针，避免 extend_space 扩容导致返回的指针失效
    [[nodiscard]] std::optional<std::size_t>
    find_CRLF(std::size_t offset = 0) const noexcept {
        const auto view = readable();
        if (offset > view.size()) {
            return std::nullopt;
        }

        const auto hay = view.subspan(offset);
        const auto it = std::ranges::search(hay, kCRLF).begin();
        if (it == hay.end()) {
            return std::nullopt;
        }
        return static_cast<std::size_t>(it - hay.begin()) + offset;
    }

    // ------------------------------- 读取 --------------------------------

    [[nodiscard]] util::Expected<std::size_t> read_fd(int fd) {
        // readv 的第二个 iovec 指向这里，用来一次性把内核缓冲读空
        thread_local std::array<std::byte, 65536> extra_buf{};

        const std::size_t room = writable_bytes();

        std::array<iovec, 2> vec{};
        vec[0].iov_base = data_.data() + wptr_;
        vec[0].iov_len = room;
        vec[1].iov_base = extra_buf.data();
        vec[1].iov_len = extra_buf.size();

        const ssize_t n = ::readv(fd, vec.data(), static_cast<int>(vec.size()));

        if (n < 0) {
            if (errno == EWOULDBLOCK || errno == EAGAIN) {
                return 0;
            }
            return util::Unexpected{util::from_errno(errno)};
        }

        if (n == 0) {
            return util::Unexpected{
                util::make_error_code(util::Error::BrokenPipe)};
        }

        const auto total = static_cast<std::size_t>(n);
        if (total <= room) {
            wptr_ += total;
        } else {
            // 主缓冲被写满，多出来的部分在 extra_buf 里
            wptr_ = data_.size();
            append(std::span<const std::byte>{extra_buf.data(), total - room});
        }

        return total;
    }

  private:
    void retrieve_all() noexcept {
        rptr_ = wptr_ = kPrependSize;
    }

    void extend_space(std::size_t len) {
        // 可写 + 已读预留区仍不够 len + kPrependSize 时只能扩容
        // 否则把可读数据搬到 kPrependSize 处，复用前面已经读掉的空间
        if (writable_bytes() + prependable_bytes() < len + kPrependSize) {
            data_.resize(wptr_ + len);
        } else {
            const std::size_t readable = readable_bytes();
            std::ranges::copy(std::span{data_.data() + rptr_, readable},
                              data_.begin() +
                                  static_cast<std::ptrdiff_t>(kPrependSize));
            rptr_ = kPrependSize;
            wptr_ = rptr_ + readable;
        }
    }

    std::vector<std::byte> data_;
    std::size_t rptr_{kPrependSize};
    std::size_t wptr_{kPrependSize};
};
} // namespace nexio::tcp
