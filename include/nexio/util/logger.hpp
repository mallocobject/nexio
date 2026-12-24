#pragma once

#if defined(_MSC_VER) && !defined(_CRT_SECURE_NO_WARNINGS)
#define _CRT_SECURE_NO_WARNINGS
#endif

#include <algorithm>
#include <atomic>
#include <cassert>
#include <cerrno>
#include <chrono>
#include <concepts>
#include <condition_variable>
#include <csignal>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <format>
#include <functional>
#include <iostream>
#include <list>
#include <memory>
#include <mutex>
#include <source_location>
#include <stdexcept>
#include <string>
#include <string_view>
#include <syncstream>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

#ifdef _WIN32
#define NEXIO_DETAIL_FWRITE_UNLOCKED _fwrite_nolock
#else
#define NEXIO_DETAIL_FWRITE_UNLOCKED fwrite_unlocked
#endif

#if defined(ERROR)
#undef ERROR
#endif

#define NEXIO_DETAIL_FOREACH_LOG_LEVEL(f)                                      \
    f(TRACE) f(DEBUG) f(INFO) f(WARN) f(ERROR) f(FATAL)

namespace nexio::util {
enum class LogLevel : std::uint8_t {
#define NEXIO_DETAIL_LOG_FUNCTION(name) name,
    NEXIO_DETAIL_FOREACH_LOG_LEVEL(NEXIO_DETAIL_LOG_FUNCTION)
#undef NEXIO_DETAIL_LOG_FUNCTION
};

namespace detail {
inline void debug_break() noexcept {
#if defined(_MSC_VER)
    __debugbreak();
#elif defined(__GNUC__)
    std::raise(SIGTRAP);
#endif
}

struct LogBlock {
    inline constexpr static size_t kCap = 64 * 1024;

    void append_from(std::string_view &message) noexcept {
        const size_t bytes = std::min(message.size(), remaining());
        std::memcpy(data + len, message.data(), bytes);
        len += bytes;
        message.remove_prefix(bytes);
    }

    size_t remaining() const noexcept {
        return kCap - len;
    }

    size_t len{0};
    char data[kCap]{0};
};

inline void throw_system_error(const std::string &operation) {
    throw std::system_error(errno, std::system_category(), operation);
}

inline void throw_runtime_error(const std::string &message) {
    throw std::runtime_error(message);
}

inline std::filesystem::path to_platform_path(const std::string &utf8_path) {
#ifdef _WIN32
    return std::filesystem::path(std::u8string(
        reinterpret_cast<const char8_t *>(utf8_path.data()), utf8_path.size()));
#else
    return std::filesystem::path(utf8_path);
#endif
}

inline FILE *open_append_binary(const std::string &utf8_path) {
#ifdef _WIN32
    return _wfopen(to_platform_path(utf8_path).c_str(), L"ab");
#else
    return std::fopen(to_platform_path(utf8_path).c_str(), "ab");
#endif
}

class FileAppender {
  public:
    explicit FileAppender(std::string path) : path_(std::move(path)) {
        file_ = open_append_binary(path_);
        if (!file_) {
            throw_system_error("Failed to open log file");
        }
    }

    ~FileAppender() {
        if (file_) {

            fclose(file_);
            file_ = nullptr;
        }
    }

    FileAppender(const FileAppender &) = delete;

    size_t written_bytes() const noexcept {
        return written_bytes_;
    }

    void reset_written_bytes() noexcept {
        written_bytes_ = 0;
    }

    void append(std::string_view data) {
        append(data.data(), data.size());
    }

    void append(const char *data, size_t len);

    void flush();

  private:
    std::string path_;
    FILE *file_{nullptr};
    size_t written_bytes_{0};
};

inline void FileAppender::append(const char *data, size_t len) {
    if (!data || !file_ || len == 0) {
        return;
    }

    const size_t written = NEXIO_DETAIL_FWRITE_UNLOCKED(data, 1, len, file_);

    if (written != len) {
        if (ferror(file_)) {
            throw_system_error("Failed to write log file");
        }
        throw_runtime_error("Partial write to log file");
    }

    written_bytes_ += len;
}

inline void FileAppender::flush() {
    if (!file_) {
        return;
    }

    if (fflush(file_) != 0) {
        throw_system_error("Failed to flush log file");
    }
}

class FileManager {
  public:
    explicit FileManager(
        std::string dir,
        std::string prefix,
        size_t roll_size = 100 * 1024 * 1024,
        std::chrono::seconds flush_interval = std::chrono::seconds(3),
        size_t check_per_count = 1024)
        : dir_(std::move(dir)), prefix_(std::move(prefix)),
          roll_size_(roll_size), flush_interval_(flush_interval),
          check_per_count_(check_per_count) {
        roll_file();
    }

    void append(std::string_view data) {
        append(data.data(), data.size());
    }

    void append(const char *data, size_t len);

    void flush() {
        file_->flush();
    }

  private:
    void roll_file(std::chrono::system_clock::time_point now =
                       std::chrono::system_clock::now());
    const std::string dir_;
    const std::string prefix_;
    const size_t roll_size_;
    const std::chrono::seconds flush_interval_;
    const size_t check_per_count_;

    size_t count_{0};

    std::unique_ptr<FileAppender> file_;
    std::string current_path_;
    int same_second_count_{0};

    std::chrono::time_point<std::chrono::system_clock, std::chrono::days>
        last_day_;
    std::chrono::time_point<std::chrono::system_clock, std::chrono::seconds>
        last_roll_second_;
    std::chrono::time_point<std::chrono::system_clock, std::chrono::seconds>
        last_flush_second_;
};

inline void FileManager::append(const char *data, size_t len) {
    file_->append(data, len);
    if (file_->written_bytes() > roll_size_) {
        roll_file();
        file_->reset_written_bytes();
    } else {
        count_++;
        if (count_ >= check_per_count_) {
            count_ = 0;
            auto now = std::chrono::system_clock::now();
            auto now_day = std::chrono::floor<std::chrono::days>(now);
            if (now_day != last_day_) {
                roll_file(now);
            } else if (now - last_flush_second_ >= flush_interval_) {
                last_flush_second_ =
                    std::chrono::floor<std::chrono::seconds>(now);
                file_->flush();
            }
        }
    }
}

inline void FileManager::roll_file(std::chrono::system_clock::time_point now) {
    last_roll_second_ = last_flush_second_ =
        std::chrono::floor<std::chrono::seconds>(now);
    last_day_ = std::chrono::floor<std::chrono::days>(now);

    std::chrono::zoned_time zt{std::chrono::current_zone(), last_roll_second_};

    std::string path =
        std::format("{}/{}{:%Y-%m-%dT%H-%M-%S}.log", dir_, prefix_, zt);
    if (path == current_path_) {
        path = std::format("{}/{}{:%Y-%m-%dT%H-%M-%S}-{}.log",
                           dir_,
                           prefix_,
                           zt,
                           ++same_second_count_);
    } else {
        same_second_count_ = 0;
        current_path_ = path;
    }

    file_ = std::make_unique<FileAppender>(path);
}

struct ProducerCtx {
    using Blocks = std::list<LogBlock>;

    // Called with mutex held. Reserve any extra blocks before copying the
    // message so an allocation failure cannot leave a partial record pending.
    bool append(std::string_view message) {
        const size_t space = pending.empty() ? 0 : pending.back().remaining();
        if (space != 0 && message.size() <= space) {
            pending.back().append_from(message);
            return pending.back().remaining() == 0;
        }

        const bool filled_block =
            space != 0 || message.size() >= LogBlock::kCap;
        Blocks extra;
        size_t needed = message.size() - space;
        while (needed != 0) {
            if (recycled.empty()) {
                extra.emplace_back();
            } else {
                extra.splice(extra.end(), recycled, recycled.begin());
                extra.back().len = 0;
            }
            needed -= std::min(needed, LogBlock::kCap);
        }

        if (space != 0) {
            pending.back().append_from(message);
        }
        for (auto &block : extra) {
            block.append_from(message);
        }
        pending.splice(pending.end(), extra);
        return filled_block;
    }

    std::mutex mutex;
    Blocks pending;
    Blocks recycled;
};

class AsyncLogger {
  public:
    explicit AsyncLogger(
        std::string dir,
        std::string prefix,
        size_t roll_size = 100 * 1024 * 1024,
        std::chrono::seconds flush_interval = std::chrono::seconds(3),
        size_t check_per_count = 1024) {
        thread_ = std::jthread([this,
                                dir = std::move(dir),
                                prefix = std::move(prefix),
                                roll_size,
                                flush_interval,
                                check_per_count] {
            run(dir, prefix, roll_size, flush_interval, check_per_count);
        });
    }

    AsyncLogger(AsyncLogger &&) = delete;

    ~AsyncLogger() {
        wait_for_done();
    }

    void append_message(std::string_view msg);

    void wait_for_done() {
        std::lock_guard join_lock(join_mtx_);
        if (!thread_.joinable()) {
            return;
        }
        {
            std::lock_guard lock(cv_mtx_);
            accepting_.store(false, std::memory_order_release);
            done_ = true;
        }
        cv_.notify_one();
        thread_.join();
    }

  private:
    ProducerCtx *register_producer();

    void run(const std::string &dir,
             const std::string &prefix,
             size_t roll_size,
             std::chrono::seconds flush_interval,
             size_t check_per_count);

    void drain(FileManager &out_file, bool trim_recycled);

    inline static std::uint64_t next_instance_id() noexcept {
        static std::atomic<std::uint64_t> seq{0};
        return seq.fetch_add(1, std::memory_order_relaxed);
    }

    const std::uint64_t id_{next_instance_id()};

    std::atomic<bool> accepting_{true};
    std::mutex cv_mtx_;
    std::condition_variable cv_;
    bool has_work_{false};
    bool done_{false};

    std::mutex reg_mtx_;
    std::vector<std::unique_ptr<ProducerCtx>> producers_;

    std::mutex join_mtx_;
    std::jthread thread_;
};

inline ProducerCtx *AsyncLogger::register_producer() {
    std::lock_guard lock(reg_mtx_);
    if (!accepting_.load(std::memory_order_acquire)) {
        return nullptr;
    }
    return producers_.emplace_back(std::make_unique<ProducerCtx>()).get();
}

inline void AsyncLogger::append_message(std::string_view msg) {
    if (msg.empty() || !accepting_.load(std::memory_order_acquire)) {
        return;
    }

    struct CachedProducer {
        std::uint64_t owner_id;
        ProducerCtx *ctx;
    };
    thread_local CachedProducer producer{0, nullptr};
    if (producer.owner_id != id_ || producer.ctx == nullptr) {
        producer = {id_, register_producer()};
        if (producer.ctx == nullptr) {
            return;
        }
    }

    bool filled_block;
    {
        std::lock_guard lock(producer.ctx->mutex);
        // The final drain takes the same lock. Any submission accepted here
        // must finish copying before the writer can take its last batch.
        if (!accepting_.load(std::memory_order_acquire)) {
            return;
        }
        filled_block = producer.ctx->append(msg);
    }

    if (filled_block) {
        {
            std::lock_guard lock(cv_mtx_);
            has_work_ = true;
        }
        cv_.notify_one();
    }
}

inline void AsyncLogger::drain(FileManager &out_file, bool trim_recycled) {
    constexpr size_t idle_recycle_limit = 2;
    std::vector<ProducerCtx *> snapshot;
    {
        std::lock_guard lock(reg_mtx_);
        snapshot.reserve(producers_.size());
        for (const auto &ctx : producers_) {
            snapshot.push_back(ctx.get());
        }
    }

    bool wrote_blocks = false;
    for (auto *ctx : snapshot) {
        ProducerCtx::Blocks blocks;
        {
            std::lock_guard lock(ctx->mutex);
            if (ctx->pending.empty() &&
                (!trim_recycled ||
                 ctx->recycled.size() <= idle_recycle_limit)) {
                continue;
            }
            blocks.splice(blocks.end(), ctx->pending);
        }

        for (const auto &block : blocks) {
            out_file.append(block.data, block.len);
        }
        wrote_blocks |= !blocks.empty();

        std::lock_guard lock(ctx->mutex);
        ctx->recycled.splice(ctx->recycled.end(), blocks);
        if (trim_recycled && ctx->recycled.size() > idle_recycle_limit) {
            // Release the excess after dropping the producer's lock.
            blocks.swap(ctx->recycled);
            for (size_t i = 0; i < idle_recycle_limit; ++i) {
                ctx->recycled.splice(
                    ctx->recycled.end(), blocks, blocks.begin());
            }
        }
    }
    if (wrote_blocks) {
        out_file.flush();
    }
}

inline void AsyncLogger::run(const std::string &dir,
                             const std::string &prefix,
                             size_t roll_size,
                             std::chrono::seconds flush_interval,
                             size_t check_per_count) {
    try {
        FileManager out_file(
            dir, prefix, roll_size, flush_interval, check_per_count);
        bool done;
        do {
            bool idle;
            {
                std::unique_lock lock(cv_mtx_);
                idle = !cv_.wait_for(lock, flush_interval, [this] {
                    return has_work_ || done_;
                });
                has_work_ = false;
                done = done_;
            }
            drain(out_file, idle);
        } while (!done);
    } catch (const std::exception &e) {
        accepting_.store(false, std::memory_order_release);
        std::fprintf(stderr, "file logging disabled: %s\n", e.what());
    }
}

#ifdef _WIN32
extern "C" {
__declspec(dllimport) void *__stdcall GetStdHandle(unsigned long n_std_handle);
__declspec(dllimport) int __stdcall GetConsoleMode(void *h_console_handle,
                                                   unsigned long *lp_mode);
__declspec(dllimport) int __stdcall SetConsoleMode(void *h_console_handle,
                                                   unsigned long dw_mode);
}
#endif

inline constexpr const char
    level_ansi_colors[static_cast<std::uint8_t>(LogLevel::FATAL) + 1][6] = {
        "\033[90m", "\033[36m", "\033[32m", "\033[33m", "\033[31m", "\033[35m"};

inline constexpr std::string_view log_level_to_string(LogLevel lv) {
    switch (lv) {
#define NEXIO_DETAIL_LOG_FUNCTION(name)                                        \
    case LogLevel::name:                                                       \
        return #name;
        NEXIO_DETAIL_FOREACH_LOG_LEVEL(NEXIO_DETAIL_LOG_FUNCTION)
#undef NEXIO_DETAIL_LOG_FUNCTION
    }
    return "UNKNOWN";
}

inline constexpr LogLevel log_level_from_string(std::string_view lv) {
#define NEXIO_DETAIL_LOG_FUNCTION(name)                                        \
    if (lv == #name)                                                           \
        return LogLevel::name;
    NEXIO_DETAIL_FOREACH_LOG_LEVEL(NEXIO_DETAIL_LOG_FUNCTION)
#undef NEXIO_DETAIL_LOG_FUNCTION

    return LogLevel::INFO;
}

inline std::string env_utf8(const char *name) {
#ifdef _WIN32
    std::wstring wname;
    for (const char *p = name; *p != '\0'; ++p) {
        wname.push_back(static_cast<wchar_t>(static_cast<unsigned char>(*p)));
    }
    const wchar_t *const value = ::_wgetenv(wname.c_str());
    if (value == nullptr) {
        return {};
    }
    const std::u8string utf8 = std::filesystem::path(value).u8string();
    return std::string(reinterpret_cast<const char *>(utf8.data()),
                       utf8.size());
#else
    const char *const value = std::getenv(name);
    return value != nullptr ? std::string(value) : std::string{};
#endif
}

inline bool detect_ansi_support() noexcept {
#ifdef _WIN32
    constexpr unsigned long std_output_handle =
        static_cast<unsigned long>(-11); // STD_OUTPUT_HANDLE
    constexpr unsigned long enable_virtual_terminal_processing = 0x0004;

    const void *const invalid_handle =
        reinterpret_cast<const void *>(static_cast<std::intptr_t>(-1));

    void *const handle = GetStdHandle(std_output_handle);
    if (handle == nullptr || handle == invalid_handle) {
        return false;
    }

    unsigned long mode = 0;
    if (GetConsoleMode(handle, &mode) == 0) {
        return false;
    }
    if ((mode & enable_virtual_terminal_processing) != 0) {
        return true;
    }
    return SetConsoleMode(handle, mode | enable_virtual_terminal_processing) !=
           0;
#else
    return true;
#endif
}

inline bool ansi_colors_enabled() noexcept {
    static const bool enabled = detect_ansi_support();
    return enabled;
}

inline const char *level_color(LogLevel lv) noexcept {
    return ansi_colors_enabled()
               ? level_ansi_colors[static_cast<std::uint8_t>(lv)]
               : "";
}

template <typename T>
class WithSourceLocation {
  public:
    template <typename U>
        requires std::constructible_from<T, U>
    consteval WithSourceLocation(
        U &&inner, std::source_location loc = std::source_location::current())
        : inner_(std::forward<U>(inner)), loc_(std::move(loc)) {
    }

    constexpr const T &format() const noexcept {
        return inner_;
    }

    constexpr const std::source_location &location() const noexcept {
        return loc_;
    }

  private:
    T inner_;
    std::source_location loc_;
};

inline std::atomic<std::shared_ptr<AsyncLogger>> g_log_file{
    []() -> std::shared_ptr<AsyncLogger> {
        const std::string path = env_utf8("LOG_PATH");
        if (!path.empty()) {
            return std::make_shared<AsyncLogger>(path, "");
        }
        return nullptr;
    }()};

inline std::atomic<LogLevel> g_log_threshold{[]() -> LogLevel {
    const std::string lv = env_utf8("LOG_LEVEL");
    if (!lv.empty()) {
        return log_level_from_string(lv);
    }
#if defined(NDEBUG)
    return LogLevel::INFO;
#else
    return LogLevel::DEBUG;
#endif
}()};

// hook function, empty implement in default case
inline auto g_log_callback = std::function<void(LogLevel, std::string_view)>{};

// query zone only once
inline const std::chrono::time_zone *cached_zone() {
    static const std::chrono::time_zone *zone = std::chrono::current_zone();
    return zone;
}

inline void
output_log(LogLevel lv, std::string_view msg, const std::source_location &loc) {
    if (lv < g_log_threshold.load(std::memory_order_relaxed)) {
        return;
    }

    const auto log_file = g_log_file.load(std::memory_order_acquire);
    if (!log_file && g_log_callback) {
        g_log_callback(lv, msg);
        return;
    }

    thread_local std::uint64_t tid =
        std::hash<std::thread::id>{}(std::this_thread::get_id());

    std::chrono::zoned_time now{cached_zone(),
                                std::chrono::floor<std::chrono::seconds>(
                                    std::chrono::system_clock::now())};
    std::string fmsg = std::format("[{}][{}]\t[{}]\t{}:{} {}()\t{}",
                                   now,
                                   tid,
                                   log_level_to_string(lv),
                                   loc.file_name(),
                                   loc.line(),
                                   loc.function_name(),
                                   msg);

    if (log_file) {
        log_file->append_message(fmsg + '\n');
    }

    if (g_log_callback) {
        g_log_callback(lv, msg);
    } else {
        const char *color = level_color(lv);
        std::osyncstream sync_out(std::cout);
        if (color[0] != '\0') {
            sync_out << color << fmsg << "\033[0m" << std::endl;
        } else {
            sync_out << fmsg << std::endl;
        }
    }
}

template <typename... Args>
constexpr void log_fmt(LogLevel lv,
                       WithSourceLocation<std::format_string<Args...>> fmt,
                       Args &&...args) {
    if (lv < detail::g_log_threshold) {
        return;
    }

    auto msg = std::vformat(fmt.format().get(), std::make_format_args(args...));

    output_log(lv, msg, fmt.location());
}
} // namespace detail

inline void set_log_path(const std::string &dir,
                         const std::string &prefix,
                         size_t roll_size,
                         std::chrono::seconds flush_interval,
                         size_t check_per_count) {
    auto logger = std::make_shared<detail::AsyncLogger>(
        dir, prefix, roll_size, flush_interval, check_per_count);
    detail::g_log_file.store(std::move(logger), std::memory_order_release);
}

inline void set_log_threshold(LogLevel lv) {
    detail::g_log_threshold.store(lv, std::memory_order_relaxed);
}

#define NEXIO_DETAIL_LOG_FUNCTION(name)                                        \
    template <typename... Args>                                                \
    constexpr void LOG_##name(                                                 \
        detail::WithSourceLocation<std::format_string<Args...>> fmt,           \
        Args &&...args) {                                                      \
        return detail::log_fmt(                                                \
            LogLevel::name, std::move(fmt), std::forward<Args>(args)...);      \
    }
NEXIO_DETAIL_FOREACH_LOG_LEVEL(NEXIO_DETAIL_LOG_FUNCTION)
#undef NEXIO_DETAIL_LOG_FUNCTION

#undef NEXIO_DETAIL_FOREACH_LOG_LEVEL
#undef NEXIO_DETAIL_FWRITE_UNLOCKED
} // namespace nexio::util

#if defined(NDEBUG)

#define NEXIO_ASSERT(x, ...) ((void)0)

#else

#define NEXIO_ASSERT(x, ...)                                                   \
    do {                                                                       \
        if (!(x)) [[unlikely]] {                                               \
            ::nexio::util::LOG_ERROR("Assertion Failed: {}", __VA_ARGS__);     \
            ::nexio::util::detail::debug_break();                              \
            std::abort();                                                      \
        }                                                                      \
    } while (false)

#endif
