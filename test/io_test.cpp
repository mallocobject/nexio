#include "check.hpp"
#include "nexio/async/io.hpp"
#include "nexio/async/runtime.hpp"
#include "socket_pair.hpp"
#include <array>
#include <string_view>
#include <unistd.h>

namespace {
using namespace nexio;
using namespace std::string_view_literals;
constexpr auto message = "hello\0nexio!"sv;

async::Task<util::Expected<>> send_message(int fd) {
    const auto sent =
        co_awaits async::write(fd, message.data(), message.size());
    test::check(sent == message.size(), "short write");
    co_return {};
}

async::Task<util::Expected<>> receive_message(int reader, int writer) {
    co_await async::spawn(send_message(writer));
    std::array<char, message.size()> data;
    std::size_t received = 0;
    while (received < data.size()) {
        const auto n = co_awaits async::read(
            reader, data.data() + received, data.size() - received);
        test::check(n != 0, "unexpected EOF");
        received += n;
    }
    test::check(std::string_view{data.data(), received} == message,
                "read changed message bytes");
    co_return {};
}
} // namespace

int main() {
    ::alarm(10);
    for (auto workers : {1, 2}) {
        auto [reader, writer] = nexio::test::socket_pair();
        nexio::test::require(nexio::async::Runtime::instance().run(
            receive_message(reader, writer), workers));
    }
}
