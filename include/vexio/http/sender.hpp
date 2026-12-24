#pragma once

#include "vexio/async/task.hpp"
#include "vexio/http/response.hpp"
#include "vexio/http/sse.hpp"
#include "vexio/net/stream.hpp"
#include "vexio/util/expected.hpp"
#include "vexio/util/unique_fd.hpp"
#include <array>
#include <cerrno>
#include <cstddef>
#include <fcntl.h>
#include <string>
#include <string_view>
#include <sys/stat.h>
#include <utility>

namespace vexio::http::detail {
class Sender {
  public:
    static async::Task<util::Expected<bool>> send(net::Stream &stream,
                                                  Response &res) {
        if (res.type == ResponseType::Stream) {
            const auto head = res.to_head_string();
            co_awaits stream.write(head);

            SseWriter writer{stream};
            if (res.stream_handler) {
                co_awaits res.stream_handler(writer);
            }
            co_awaits writer.finish();
            co_return !writer.should_close();
        }

        if (res.type == ResponseType::File) {
            util::UniqueFd file{::open(res.filepath.c_str(),
                                       O_RDONLY | O_CLOEXEC | O_NONBLOCK)};
            struct stat st {};
            if (file < 0 || ::fstat(file, &st) < 0) {
                file_error(res, errno);
            } else if (!S_ISREG(st.st_mode)) {
                file_error(res, ENOENT);
            } else {
                const auto size = static_cast<std::size_t>(st.st_size);
                res.with_status(200);
                const auto head = res.to_head_string(size);
                co_awaits stream.write(head);
                if (size == 0) {
                    co_return true;
                }
                // 响应头已经写出，后续错误直接交给连接处理协程。
                co_awaits stream.send_file(std::move(file), size);
                co_return true;
            }
        }

        const auto head = res.to_head_string();
        const std::array<std::string_view, 2> parts{head, res.body};
        co_awaits stream.write_many(parts);
        co_return true;
    }

  private:
    static void file_error(Response &res, int error) {
        int status = 500;
        switch (error) {
        case ENOENT:
        case ENOTDIR:
            status = 404;
            break;
        case EACCES:
        case EPERM:
            status = 403;
            break;
        case EMFILE:
        case ENFILE:
        case ENOMEM:
            status = 503;
            break;
        }
        res.with_status(status)
            .content_type("text/html; charset=utf-8")
            .with_body("<h1>" + std::to_string(status) + " " +
                       std::string(code2msg(status)) + "</h1>");
    }
};
} // namespace vexio::http::detail
