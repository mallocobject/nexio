#include "vexio/util/logger.hpp"

#include <array>
#include <barrier>
#include <fstream>
#include <iterator>
#include <set>

namespace {

namespace fs = std::filesystem;
using namespace std::chrono_literals;

class LogDirectory {
  public:
    LogDirectory() {
        const auto stamp =
            std::chrono::steady_clock::now().time_since_epoch().count();
        const auto base = fs::temp_directory_path();
        for (unsigned attempt = 0;; ++attempt) {
            path = base / std::format("vexio-logger-{}-{}", stamp, attempt);
            if (fs::create_directory(path)) {
                break;
            }
        }
    }

    ~LogDirectory() {
        std::error_code error;
        fs::remove_all(path, error);
    }

    std::string utf8_path() const {
        const auto bytes = path.u8string();
        return {reinterpret_cast<const char *>(bytes.data()), bytes.size()};
    }

    fs::path path;
};

void require(bool condition, const char *message) {
    if (!condition) {
        throw std::runtime_error(message);
    }
}

fs::path wait_for_bytes(const fs::path &dir, size_t bytes) {
    const auto deadline = std::chrono::steady_clock::now() + 5s;
    do {
        for (const auto &entry : fs::directory_iterator(dir)) {
            if (entry.file_size() >= bytes) {
                return entry.path();
            }
        }
        std::this_thread::sleep_for(10ms);
    } while (std::chrono::steady_clock::now() < deadline);
    throw std::runtime_error("timed out waiting for file log");
}

void full_block_wakes_writer_and_shutdown_drains() {
    LogDirectory dir;
    vexio::util::detail::AsyncLogger logger(
        dir.utf8_path(), "wake-", 4 * 1024 * 1024, 30s);
    const std::string full(vexio::util::detail::LogBlock::kCap, 'x');
    logger.append_message(full);
    const auto path = wait_for_bytes(dir.path, full.size());

    const std::string tail = "remaining data\n";
    logger.append_message(tail);
    const auto expected_size = full.size() + tail.size();
    std::barrier start{2};
    const auto stop = [&](bool &drained) {
        start.arrive_and_wait();
        logger.wait_for_done();
        std::error_code error;
        drained = fs::file_size(path, error) == expected_size && !error;
    };
    bool first_drained = false;
    bool second_drained = false;
    std::jthread first(stop, std::ref(first_drained));
    std::jthread second(stop, std::ref(second_drained));
    first.join();
    second.join();
    require(first_drained && second_drained,
            "a shutdown caller returned before the final flush");

    logger.append_message("after shutdown");
    std::ifstream file(path, std::ios::binary);
    const std::string written{std::istreambuf_iterator<char>(file),
                              std::istreambuf_iterator<char>()};
    require(written == full + tail, "unexpected bytes after shutdown");
}

void partial_block_flushes_on_schedule() {
    LogDirectory dir;
    vexio::util::detail::AsyncLogger logger(
        dir.utf8_path(), "periodic-", 1024 * 1024, 1s);
    logger.append_message("partial\n");
    wait_for_bytes(dir.path, 8);
}

std::string record(unsigned producer, unsigned sequence) {
    const auto bytes = sequence % 19 == 0
                           ? 2 * vexio::util::detail::LogBlock::kCap + 37
                           : 1931;
    return std::format("{} {} {}\n",
                       producer,
                       sequence,
                       std::string(bytes, static_cast<char>('a' + producer)));
}

void batches_preserve_each_producers_records() {
    LogDirectory dir;
    vexio::util::detail::AsyncLogger logger(
        dir.utf8_path(), "ordering-", 32 * 1024 * 1024, 30s);
    constexpr unsigned producer_count = 4;
    constexpr unsigned record_count = 90;
    std::vector<std::jthread> producers;
    for (unsigned id = 0; id < producer_count; ++id) {
        producers.emplace_back([&, id] {
            for (unsigned seq = 0; seq < record_count; ++seq) {
                logger.append_message(record(id, seq));
            }
        });
    }
    for (auto &producer : producers) {
        producer.join();
    }
    logger.wait_for_done();

    std::ifstream file(wait_for_bytes(dir.path, 1), std::ios::binary);
    std::array<unsigned, producer_count> next{};
    for (std::string line; std::getline(file, line);) {
        require(!line.empty() && line.front() >= '0' &&
                    line.front() < static_cast<char>('0' + producer_count),
                "invalid producer in log file");
        const auto id = static_cast<unsigned>(line.front() - '0');
        require(next[id] < record_count && line + '\n' == record(id, next[id]),
                "record lost, duplicated, interleaved, or reordered");
        ++next[id];
    }
    for (const auto count : next) {
        require(count == record_count, "missing records");
    }
}

void switching_paths_drains_replaced_loggers() {
    LogDirectory dir;
    vexio::util::detail::g_log_callback = [](vexio::util::LogLevel,
                                             std::string_view) {};
    vexio::util::set_log_threshold(vexio::util::LogLevel::INFO);
    const auto set_path = [&](unsigned number) {
        vexio::util::set_log_path(dir.utf8_path(),
                                  std::format("path-{}-", number),
                                  4 * 1024 * 1024,
                                  30s,
                                  1024);
    };
    constexpr unsigned rounds = 16;
    set_path(0);
    std::barrier ready{2};
    std::jthread producer([&] {
        for (unsigned round = 0; round < rounds; ++round) {
            ready.arrive_and_wait();
            vexio::util::LOG_INFO("round {}", round);
        }
    });
    for (unsigned round = 0; round < rounds; ++round) {
        ready.arrive_and_wait();
        set_path(round + 1);
    }
    producer.join();
    vexio::util::detail::g_log_file.store(nullptr);

    std::set<std::string> records;
    for (const auto &entry : fs::directory_iterator(dir.path)) {
        std::ifstream file(entry.path());
        for (std::string line; std::getline(file, line);) {
            const auto separator = line.rfind('\t');
            require(separator != std::string::npos, "malformed log line");
            require(records.insert(line.substr(separator + 1)).second,
                    "duplicated log line across files");
        }
    }
    for (unsigned round = 0; round < rounds; ++round) {
        require(records.contains(std::format("round {}", round)),
                "log line lost during path switch");
    }
}

} // namespace

int main() {
    try {
        full_block_wakes_writer_and_shutdown_drains();
        partial_block_flushes_on_schedule();
        batches_preserve_each_producers_records();
        switching_paths_drains_replaced_loggers();
    } catch (const std::exception &error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
