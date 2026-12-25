#pragma once

#include <cerrno>
#include <expected>
#include <system_error>

namespace nexio::util {
enum class Error : int {
    Success = 0,
    Timeout = 1,           // 操作超时
    Cancelled,             // 操作被取消
    BrokenPipe,            // 对端关闭连接
    ConnectionReset,       // 连接重置
    ConnectionAborted,     // 连接中止
    AlreadyStarted,        // 资源已注册或任务已启动 (EEXIST)
    InvalidOperation,      // 无效操作 (ENOENT, EBADF, EPERM)
    ResourceExhausted,     // 系统资源耗尽 (EMFILE, ENFILE, ENOSPC)
    EmptyTask,             // 提交的任务没有协程帧
    InsufficientData = 11, // 可读数据不足，保留原有错误码
    InvalidAddress,        // 地址格式无效
    InvalidRoute,          // 路由注册失败
};

namespace detail {
inline const std::error_category &error_category() {
    static const struct : std::error_category {
        const char *name() const noexcept override {
            return "NexioCoreError";
        }

        std::string message(int ev) const override {
            switch (static_cast<Error>(ev)) {
                using enum Error;
            case Success:
                return "Success";
            case Timeout:
                return "Operation timed out";
            case Cancelled:
                return "Operation was cancelled";
            case BrokenPipe:
                return "Broken pipe / Remote closed";
            case ConnectionReset:
                return "Connection reset by peer";
            case ConnectionAborted:
                return "Connection aborted";
            case AlreadyStarted:
                return "Task or operation already started (EEXIST)";
            case InvalidOperation:
                return "Invalid operation for current state "
                       "(ENOENT/EBADF/EPERM)";
            case ResourceExhausted:
                return "System resource (FD/Memory/Watch) exhausted";
            case EmptyTask:
                return "cannot start an empty task";
            case InsufficientData:
                return "Insufficient readable data";
            case InvalidAddress:
                return "Invalid address";
            case InvalidRoute:
                return "Route registration failed";
            default:
                return "Unknown core error";
            }
        }
    } instance;
    return instance;
}
} // namespace detail

inline std::error_code make_error_code(Error e) {
    return {static_cast<int>(e), detail::error_category()};
}

inline std::error_code from_errno(int err) {
    if (err == 0)
        return {};

    switch (err) {
        using enum Error;
    case ETIMEDOUT:
        return make_error_code(Timeout);

    case ECANCELED:
        return make_error_code(Cancelled);

    case EPIPE:
        return make_error_code(BrokenPipe);

    case ECONNRESET:
        return make_error_code(ConnectionReset);

    case EMFILE:
    case ENFILE:
        return make_error_code(ResourceExhausted);

    case EEXIST:
        return make_error_code(AlreadyStarted);

    case ENOENT:
        return make_error_code(InvalidOperation);

    case ENOSPC:
        return make_error_code(ResourceExhausted);

    case EBADF:
        return make_error_code(InvalidOperation);

    case EPERM:
        return make_error_code(InvalidOperation);

    case ENOBUFS:
    case ENOMEM:
        return make_error_code(ResourceExhausted);

    default:
        std::error_code ec(err, std::system_category());
        return ec;
    }
}

template <typename T = void>
using Expected = std::expected<T, std::error_code>;

using Unexpected = std::unexpected<std::error_code>;
} // namespace nexio::util
