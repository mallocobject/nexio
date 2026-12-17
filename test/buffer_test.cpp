#include "vexio/tcp/buffer.hpp"
#include "vexio/util/expected.hpp"
#include <cerrno>
#include <csignal>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <fcntl.h>
#include <limits>
#include <new>
#include <stdexcept>
#include <string>
#include <string_view>
#include <sys/wait.h>
#include <system_error>
#include <unistd.h>
#include <utility>

namespace {
using vexio::tcp::Buffer;
using namespace std::string_view_literals;

void check(bool condition, const char *message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

void check_layout(Buffer &buffer) {
    const auto capacity = buffer.capacity();
    const auto prefix = buffer.prependable_bytes();
    check(prefix <= capacity, "prependable bytes exceed capacity");
    const auto readable = buffer.readable_bytes();
    check(readable <= capacity - prefix, "readable bytes exceed capacity");
    check(buffer.writable_bytes() == capacity - prefix - readable,
          "writable bytes disagree with capacity");
    check(buffer.readable().size() == readable &&
              buffer.writable().size() == buffer.writable_bytes(),
          "span sizes disagree with buffer offsets");
}

void test_append_prepend_retrieve() {
    Buffer buffer;
    check_layout(buffer);
    check(buffer.readable_bytes() == 0 &&
              buffer.prependable_bytes() == Buffer::kPrependSize,
          "wrong initial offsets");

    buffer.append("a\0b", 3);
    buffer.append("tail"sv);
    buffer.prepend("head:"sv);
    check(buffer.peek_string() == "head:a\0btail"sv,
          "append/prepend changed the bytes");
    check(buffer.retrieve_string(7) == "head:a\0"sv,
          "retrieve_string did not preserve embedded NUL");
    buffer.retrieve(0);
    check(buffer.peek_string() == "btail"sv,
          "wrong data after partial retrieve");
    check(buffer.retrieve_string(5) == "btail"sv &&
              buffer.prependable_bytes() == Buffer::kPrependSize,
          "draining the buffer did not restore the reserved prefix");
    check_layout(buffer);
}

void test_prepend_limit() {
    Buffer buffer;
    const std::string header(buffer.prependable_bytes(), 'x');
    buffer.prepend(header);
    check(buffer.prependable_bytes() == 0 && buffer.peek_string() == header,
          "prepend did not use the full prefix");
#ifndef NDEBUG
    const auto child = ::fork();
    check(child >= 0, "fork failed");
    if (child == 0) {
        std::signal(SIGTRAP, [](int signal) { ::_exit(signal); });
        buffer.prepend("x"sv);
        ::_exit(0);
    }
    int status = 0;
    check(::waitpid(child, &status, 0) == child && WIFEXITED(status) &&
              WEXITSTATUS(status) == SIGTRAP,
          "prepend did not assert on insufficient space");
#endif
}

void test_compact_and_grow() {
    Buffer buffer;
    const auto original_capacity = buffer.capacity();
    const std::string tail(128, 'b');
    const std::size_t consumed = buffer.writable_bytes() - tail.size();
    buffer.append(std::string(consumed, 'a') + tail);
    buffer.retrieve(consumed);

    const std::string next(200, 'c');
    buffer.append(next);
    check(buffer.capacity() == original_capacity &&
              buffer.prependable_bytes() == Buffer::kPrependSize &&
              buffer.peek_string() == tail + next,
          "compaction did not reuse the consumed prefix");

    const std::string large(original_capacity * 2, 'd');
    buffer.append(large);
    check(buffer.capacity() > original_capacity &&
              buffer.peek_string() == tail + next + large,
          "growth did not preserve the readable data");
    check_layout(buffer);
}

void test_shrink() {
    Buffer buffer;
    constexpr auto tail = "end"sv;
    const std::string large(Buffer::kShrinkThreshold * 2, 'a');
    buffer.append(large);
    buffer.append(tail);
    buffer.try_shrink();
    check(buffer.peek_string().ends_with(tail) &&
              buffer.readable_bytes() == large.size() + tail.size(),
          "try_shrink lost live data");
    const auto large_capacity = buffer.capacity();
    buffer.retrieve(large.size());
    buffer.try_shrink();
    check(buffer.capacity() < large_capacity &&
              buffer.writable_bytes() >= Buffer::kInitBufferSize &&
              buffer.peek_string() == tail,
          "try_shrink did not reclaim capacity and retain spare room");
    const auto small_capacity = buffer.capacity();
    buffer.try_shrink();
    check(buffer.capacity() == small_capacity,
          "try_shrink changed a small buffer");

    buffer.ensure_writable_bytes(8192);
    const auto grown_capacity = buffer.capacity();
    buffer.shrink(2048);
    check(buffer.capacity() < grown_capacity &&
              buffer.writable_bytes() >= 2048 && buffer.peek_string() == tail,
          "shrink did not respect the requested spare room");
    check_layout(buffer);
}

void test_integers() {
    Buffer buffer;
    buffer.append_integer(std::int32_t{-2});
    buffer.append_integer(std::uint64_t{0x0123456789abcdef});
    buffer.prepend_integer(std::uint16_t{0x0123});
    check(buffer.peek_string() ==
              "\x01\x23\xff\xff\xff\xfe\x01\x23\x45\x67\x89\xab\xcd\xef"sv,
          "encoded integers have the wrong network byte order");
    check(buffer.peek_integer<std::uint16_t>() == 0x0123 &&
              buffer.readable_bytes() == 14,
          "peek_integer consumed or changed the header");
    check(buffer.retrieve_integer<std::uint16_t>() == 0x0123 &&
              buffer.retrieve_integer<std::int32_t>() == -2 &&
              buffer.retrieve_integer<std::uint64_t>() == 0x0123456789abcdef &&
              buffer.readable_bytes() == 0,
          "retrieve_integer did not round-trip the payload");
    buffer.append_integer(std::uint8_t{42});
    const auto insufficient =
        vexio::util::make_error_code(vexio::util::Error::InsufficientData);
    const auto peek = buffer.peek_integer<std::uint16_t>();
    check(!peek && peek.error() == insufficient && buffer.readable_bytes() == 1,
          "peek_integer did not preserve a truncated field");
    const auto read = buffer.retrieve_integer<std::uint16_t>();
    check(!read && read.error() == insufficient && buffer.readable_bytes() == 1,
          "retrieve_integer did not preserve a truncated field");
    buffer.append_integer(std::uint8_t{1});
    check(buffer.retrieve_integer<std::uint16_t>() == 0x2a01 &&
              buffer.readable_bytes() == 0,
          "could not retry after receiving the missing byte");
    check_layout(buffer);
}

void test_crlf() {
    Buffer buffer;
    buffer.append("abc\r"sv);
    check(!buffer.find_CRLF(), "a trailing CR matched by itself");
    buffer.append("\n\r\nlast\rx"sv);
    check(buffer.find_CRLF() == 3 && buffer.find_CRLF(4) == 5,
          "CRLF across appends or search offset was incorrect");
    check(!buffer.find_CRLF(6) && !buffer.find_CRLF(buffer.readable_bytes()) &&
              !buffer.find_CRLF(buffer.readable_bytes() + 1),
          "CRLF matched at an incomplete or out-of-range position");
    buffer.retrieve(5);
    check(buffer.find_CRLF() == 0,
          "CRLF offset was not relative to readable data");
}

void test_move_and_swap() {
    Buffer source;
    source.append("skip payload"sv);
    source.retrieve(5);
    Buffer moved{std::move(source)};
    check(moved.peek_string() == "payload"sv &&
              moved.prependable_bytes() == Buffer::kPrependSize + 5,
          "move constructor did not preserve readable bytes or offsets");
    check_layout(moved);

    Buffer assigned;
    assigned.append("previous"sv);
    assigned = std::move(moved);
    check(assigned.peek_string() == "payload"sv,
          "move assignment did not replace the payload");

    Buffer other;
    other.append("other"sv);
    assigned.swap(other);
    check(assigned.peek_string() == "other"sv &&
              other.peek_string() == "payload"sv,
          "swap did not exchange data and offsets together");
    check_layout(assigned);
    check_layout(other);
}

void test_move_constructed_source_reuse() {
    Buffer source;
    source.append("original"sv);
    Buffer destination{std::move(source)};
    source.append("x"sv);
    check(source.retrieve_string(1) == "x"sv,
          "reuse after move construction did not preserve newly appended data");
    check_layout(source);
}

void test_move_assigned_source_reuse() {
    Buffer source;
    source.append("original"sv);
    Buffer destination;
    destination = std::move(source);
    source.retrieve(0);
    check_layout(source);
}

void test_unrepresentable_capacity() {
    Buffer buffer;
    buffer.append("payload"sv);
    const auto required = std::numeric_limits<std::size_t>::max();
    try {
        buffer.ensure_writable_bytes(required);
    } catch (const std::length_error &) {
        check(buffer.peek_string() == "payload"sv,
              "failed reservation changed data");
        return;
    } catch (const std::bad_alloc &) {
        check(buffer.peek_string() == "payload"sv,
              "failed allocation changed data");
        return;
    }
    check(buffer.writable_bytes() >= required,
          "ensure_writable_bytes succeeded without making the requested room");
}

class Pipe {
  public:
    Pipe() {
        if (::pipe2(fds_, O_NONBLOCK | O_CLOEXEC) != 0) {
            throw std::system_error(errno, std::system_category(), "pipe2");
        }
    }

    Pipe(const Pipe &) = delete;
    Pipe &operator=(const Pipe &) = delete;

    ~Pipe() {
        ::close(fds_[0]);
        if (fds_[1] >= 0) {
            ::close(fds_[1]);
        }
    }

    int read_end() const {
        return fds_[0];
    }

    void write(std::string_view data) const {
        const auto count = ::write(fds_[1], data.data(), data.size());
        check(count == static_cast<ssize_t>(data.size()),
              "short test pipe write");
    }

    void close_writer() {
        check(::close(std::exchange(fds_[1], -1)) == 0,
              "could not close test pipe writer");
    }

  private:
    int fds_[2];
};

void test_read_fd() {
    Pipe pipe;
    Buffer buffer;
    buffer.append("prefix:"sv);
    const auto empty_read = buffer.read_fd(pipe.read_end());
    check(empty_read && *empty_read == 0 && buffer.peek_string() == "prefix:"sv,
          "EAGAIN did not return zero and preserve the buffer");

    pipe.write("ok"sv);
    const auto small_read = buffer.read_fd(pipe.read_end());
    check(small_read && *small_read == 2 &&
              buffer.peek_string() == "prefix:ok"sv,
          "read_fd did not append data that fits in the main buffer");

    const std::string payload = std::string(1200, 'a') + std::string(848, 'b');
    check(payload.size() > buffer.writable_bytes(),
          "test payload fits in the first iovec");
    pipe.write(payload);
    const auto large_read = buffer.read_fd(pipe.read_end());
    check(large_read && *large_read == payload.size() &&
              buffer.peek_string() == "prefix:ok" + payload,
          "read_fd did not merge bytes from both iovecs");
    check_layout(buffer);

    pipe.close_writer();
    const auto eof = buffer.read_fd(pipe.read_end());
    check(!eof &&
              eof.error() == vexio::util::make_error_code(
                                 vexio::util::Error::BrokenPipe) &&
              buffer.peek_string() == "prefix:ok" + payload,
          "EOF did not return BrokenPipe and retain unread data");
    const auto invalid = buffer.read_fd(-1);
    check(!invalid &&
              invalid.error() == vexio::util::make_error_code(
                                     vexio::util::Error::InvalidOperation),
          "bad descriptor did not return InvalidOperation");
}
} // namespace

int main() {
    const struct {
        const char *name;
        void (*run)();
    } cases[]{
        {"append, prepend, retrieve", test_append_prepend_retrieve},
        {"prepend limit", test_prepend_limit},
        {"compaction and growth", test_compact_and_grow},
        {"shrink", test_shrink},
        {"network-order integers", test_integers},
        {"CRLF", test_crlf},
        {"move and swap", test_move_and_swap},
        {"read_fd", test_read_fd},
        {"reuse after move construction", test_move_constructed_source_reuse},
        {"reuse after move assignment", test_move_assigned_source_reuse},
        {"unrepresentable capacity", test_unrepresentable_capacity},
    };

    int failures = 0;
    for (const auto &test : cases) {
        try {
            test.run();
            std::printf("PASS %s\n", test.name);
        } catch (const std::exception &error) {
            std::printf("FAIL %s: %s\n", test.name, error.what());
            ++failures;
        }
    }
    return failures == 0 ? 0 : 1;
}
