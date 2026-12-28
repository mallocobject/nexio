# Util 层

> 导航：[首页](../README.md) · [Async](./async.md) · [TCP](./tcp.md) · [Net](./net.md) · [HTTP](./http.md) · **Util** · [Benchmark](./benchmark.md)

`nexio::util` 是 Nexio 最底层的基础工具层，不依赖协程调度器或网络模块，提供统一错误码模型、每线程块池异步日志与调试断言、文件描述符 RAII 管理、字节序转换以及调度器底层无锁/批量并发数据结构。

- 头文件目录：`include/nexio/util/`

## 组件总览

| 分层 | 组件 | 头文件 | 职责 |
| --- | --- | --- | --- |
| 错误模型 | `Error` / `Expected<T>` / `Unexpected` / `from_errno` | `util/expected.hpp` | 基于 `std::expected` 与 `std::error_code` 的零异常错误传播体系。 |
| 日志断言 | `LogLevel` / `LOG_*` / `set_log_path` / `NEXIO_ASSERT` | `util/logger.hpp` | 编译期格式检查、每线程块池异步落盘日志器与调试期断言宏。 |
| 资源工具 | `UniqueFd` | `util/unique_fd.hpp` | 独占型 Linux 文件描述符 RAII 封装，支持移动语义与隐式转 `int`。 |
| 资源工具 | `noncopyable` | `util/noncopyable.hpp` | 禁用拷贝构造与拷贝赋值的空基类。 |
| 协议辅助 | `host2be` / `be2host` | `util/endian.hpp` | `constexpr` 主机字节序与大端互转（支持整型及 4/8 字节浮点）。 |
| 容器辅助 | `FieldMap` | `util/field_map.hpp` | 按插入顺序连续存储的小规模键值表，面向 HTTP 头部与参数高频清空复用。 |
| 并发队列 | `IntrusiveQueue<T, Next>` | `util/intrusive_queue.hpp` | 非拥有型零分配侵入式 FIFO，支持 `append` 整链拼接与 `take_half` 批量切分。 |
| 并发队列 | `ConcurrentBatchQueue<Batch>` | `util/concurrent_batch_queue.hpp` | 带 C++23 概念约束的互斥保护批量队列（`Coordinator` 内 `GlobalQueue` 底层）。 |
| 并发队列 | `WorkStealingQueue<SharedQueue, Capacity>` | `util/work_stealing_queue.hpp` | 缓存行对齐的无锁单拥有者多窃取者环形队列（`Scheduler` 内 `LocalQueue` 底层）。 |

---

## 核心组件与用法

### 异步日志与断言（`logger.hpp`）

`nexio::util` 提供开箱即用的同步控制台输出 + 异步文件落盘日志系统，以及调试期断言宏：

#### 1. 日志级别与输出接口

- 定义 6 个日志级别：`LogLevel::TRACE`、`DEBUG`、`INFO`、`WARN`、`ERROR`、`FATAL`。
- 提供对应函数模板 `util::LOG_TRACE`、`LOG_DEBUG`、`LOG_INFO`、`LOG_WARN`、`LOG_ERROR`、`LOG_FATAL`：
  - 基于 `std::format_string` 做**编译期格式串检查**；
  - 通过 `consteval WithSourceLocation` 自动捕获调用点 `std::source_location`（文件、行号、函数名）；
  - 低于当前阈值的日志在参数格式化前即快速返回，无格式化开销。
- 控制台输出经 `std::osyncstream` 写向 `std::cout`，保证多线程行级不交错，并自动启用 ANSI 彩色高亮。

#### 2. 配置方式（环境变量与代码配置）

- **环境变量启动初始化**：
  - `LOG_LEVEL`：支持 `TRACE` / `DEBUG` / `INFO` / `WARN` / `ERROR` / `FATAL`；未设置时 Debug 构建默认 `DEBUG`，Release（定义 `NDEBUG`）默认 `INFO`。
  - `LOG_PATH`：设置日志输出目录后自动启用默认参数的异步文件日志（空前缀、100 MiB 滚动、3 秒刷盘、每 1024 次写入检查日期与刷盘间隔）。
- **运行时代码配置**：
  - `util::set_log_threshold(LogLevel lv)`：动态调整日志过滤阈值。
  - `util::set_log_path(dir, prefix, roll_size, flush_interval, check_per_count)`：创建新的 `AsyncLogger` 并通过 `std::atomic<std::shared_ptr<AsyncLogger>>` 原子切换；旧实例在最后一个引用释放时自动排空残留日志并落盘。

#### 3. 异步落盘与滚动原理

- **每线程块池（`ProducerCtx`）**：每个调用日志的线程通过 `thread_local` 缓存各自独立的 `ProducerCtx`，先将格式化后的日志追加到 64 KiB 固定大小的 `LogBlock` 链表中，避免多生产者共用同一把全局锁。
- **按块唤醒与周期刷盘**：当某个 64 KiB 块写满时唤醒后台 `std::jthread`，通过 `std::list::splice` 批量接管各生产者的 `pending` 块并经 `fwrite_unlocked` 顺序写出，随后归还到各生产者的 `recycled` 复用池；后台线程同时按 `flush_interval` 周期性刷出未满块，并在空闲周期将 `recycled` 修剪至上限 `2` 块防止长期占用内存。
- **自动滚动**：单文件写入超过 `roll_size` 或在定期检查时检测到 UTC 日期变化，会切换新日志文件（格式 `<dir>/<prefix><YYYY-MM-DDTHH-MM-SS>.log`，同秒内多次滚动自动追加 `-<n>` 后缀）。

#### 4. 调试断言（`NEXIO_ASSERT`）

- 未定义 `NDEBUG` 时，`NEXIO_ASSERT(cond, ...)` 在条件为假时先调用 `util::LOG_ERROR("Assertion Failed: {}", __VA_ARGS__)`，再触发调试断点（Linux/GCC 下为 `std::raise(SIGTRAP)`）并调用 `std::abort()`。
- 定义 `NDEBUG` 时展开为 `((void)0)`，不求值断言表达式。

#### 5. 文件日志示例

在仓库根目录保存为 `logger.cpp`。示例创建日志目录并配置文件输出，正常退出时后台线程会写完剩余日志。

```cpp
#include <nexio/util/logger.hpp>
#include <chrono>
#include <filesystem>

using namespace nexio;
using namespace std::chrono_literals;

int main() {
    std::filesystem::create_directories("./logs");
    util::set_log_threshold(util::LogLevel::INFO);
    // 目录、前缀、滚动大小、刷盘周期、滚动检查频次（每线程 64 KiB 块池异步落盘）
    util::set_log_path("./logs", "nexio-", 100 * 1024 * 1024, 3s, 1024);

    constexpr int workers = 4;
    NEXIO_ASSERT(workers > 0, "worker count must be positive");
    util::LOG_INFO("runtime started with {} workers", workers);
    util::LOG_WARN("slow task cost={}ms", 125);
    return 0;
}
```

```bash
g++-14 -std=c++23 -pthread -Iinclude logger.cpp -o logger
./logger
grep 'runtime started' ./logs/nexio-*.log
```

---

### 统一错误模型（`expected.hpp`）

I/O 和网络接口使用 `util::Expected<T>`（即 `std::expected<T, std::error_code>`）表示成功值或错误码。`util::Unexpected{ec}` 构造失败结果。`co_awaits` 可在返回 `Task<util::Expected<T>>` 的协程中传播错误码。协程体抛出的异常仍按 [Task 的异常规则](./async.md) 处理。

- **核心错误码（`util::Error`，错误类别名 `"NexioCoreError"`）**：
  - `Timeout`、`Cancelled`、`BrokenPipe`、`ConnectionReset`、`ConnectionAborted`
  - `AlreadyStarted`、`InvalidOperation`、`ResourceExhausted`
  - `EmptyTask`、`InsufficientData`、`InvalidAddress`、`InvalidRoute`
  - `ChannelClosed`、`ChannelFull`、`ChannelEmpty`
- **构造与系统错误转换**：
  - `util::make_error_code(Error)`：生成 `"NexioCoreError"` 类别的 `std::error_code`。
  - `util::from_errno(int err)`：将 `ETIMEDOUT`、`ECANCELED`、`EPIPE`、`ECONNRESET`、`EMFILE` / `ENFILE` / `ENOSPC` / `ENOBUFS` / `ENOMEM`、`EEXIST`、`ENOENT` / `EBADF` / `EPERM` 映射为统一的 `util::Error`；其余 `errno` 透传 `std::system_category()`。

在 [MPSC 通道](./async.md#有界-mpsc-通道) 中，向已关闭的通道发送消息会返回 `ChannelClosed`。通道仍开放时，`try_send()` 在队满时返回 `ChannelFull`，`try_recv()` 在队空时返回 `ChannelEmpty`。通道关闭且排空后，接收操作成功返回 `std::nullopt`。

---

### 资源管理与协议辅助

- **`UniqueFd`（`util/unique_fd.hpp`）**：
  - 仅可移动的 fd RAII 包装，析构时自动 `::close`；支持隐式转换 `int`、`get()`、`release()`（交出所有权并置 `-1`）、`reset(fd)`（防自关闭）以及与 `int` 的三路比较。
- **`noncopyable`（`util/noncopyable.hpp`）**：
  - 删除拷贝构造与拷贝赋值、保护默认构造与析构的空基类，广泛用于队列、Reactor、Socket/Stream 持有者等资源类型。
- **`host2be` / `be2host`（`util/endian.hpp`）**：
  - `constexpr` 字节序转换模板，通过 `requires` 约束仅接受非 `bool` 整型或 4/8 字节浮点型，在小端平台上经 `std::byteswap` 与 `std::bit_cast` 转换，大端平台或单字节类型直接零开销返回。
- **`FieldMap`（`util/field_map.hpp`）**：
  - 基于 `std::vector<std::pair<std::string, std::string>>` 实现，提供 `operator[]`、`get(key)`（返回 `std::optional<std::string_view>`）、`contains`、`find`、`clear` 与范围遍历。
  - 针对 HTTP 请求头、响应头、查询参数与路径参数等条目数通常少于几十个且长连接需反复 `clear()` 复用的场景，避免 `std::unordered_map` 的逐节点堆分配与哈希开销。

---

### 调度器底层并发队列

以下三个容器构成 `nexio::async` 多线程工作窃取调度的底层存储（详见 [async.md](./async.md)）：

- **`IntrusiveQueue<T, Next>`（`util/intrusive_queue.hpp`）**：
  - 非拥有型侵入式单向链表队列（以成员指针 `T *T::*Next` 串联节点），入队与出队零堆分配。
  - 提供 `push_back`、`pop_front`、`append(other)`（O(1) 整链拼接）与 `take_half(batch, limit)`（从头部向上取整切出至多 `limit` 个节点）。
- **`ConcurrentBatchQueue<Batch>`（`util/concurrent_batch_queue.hpp`）**：
  - 通过 C++23 `requires` 约束要求 `Batch` 提供无异常的 `empty` / `size` / `push_back` / `append` / `pop_front` / `take_half` 接口。
  - 内部持 `std::mutex` 保护批量转移，同时以独立 `std::atomic<std::size_t>` 维护近似并发快照供空队快路径跳过加锁；`pop_batch` 在锁内执行 `take_half`，防止并发消费者依据同一份旧快照取空全部任务。
- **`WorkStealingQueue<SharedQueue, Capacity>`（`util/work_stealing_queue.hpp`）**：
  - 固定 2 的幂容量无锁环形指针队列（`capacity >= 2` 且 `std::has_single_bit(capacity)`），仅所属线程可执行 `push` / `pop`，其他线程通过 `steal_into(dst)` 窃取。
  - 使用 64 位无锁原子结构体 `Cursors{steal, head}` 联合 CAS 保护 `[steal, head)` 窃取复制区间，并以 `alignas(64)` 将高频 CAS 的 `head_` 与拥有者高频写的 `tail_` 隔离在不同缓存行，消除伪共享。
  - 本地队满时优先将半批溢出至 `SharedQueue`（若正被窃取则直接将当前元素推入 `SharedQueue`）；本地队空时从 `SharedQueue` 批量回填至多半批；`steal_into` 窃取目标队列的一半，直接返回首个元素并将其余写入窃取者自身队列。

---

## 使用原则速查

1. **启用文件日志前先确保目录存在**：`FileAppender` 不会自动递归创建父目录；目录不存在或无写权限时，后台线程会捕获异常、打印错误信息到 `stderr` 并禁用文件落盘。
2. **不要在 `NEXIO_ASSERT` 中放带副作用的表达式**：Release 构建（定义 `NDEBUG`）下断言宏完全展开为 `((void)0)`，条件不会被求值。
3. **非拥有型队列须保证节点生命周期与地址稳定**：`IntrusiveQueue` 与 `WorkStealingQueue` 只存节点指针，节点在出队前不可销毁、不可移动，且同一侵入式链接不可重复入队。
4. **`FieldMap` 仅用于小规模字段集合**：查找复杂度为 O(n)，适合 HTTP 头/参数这类小表复用场景，不应用于大规模字典索引。

## 相关文档

- [async.md](./async.md)：核心异步协程运行时、`co_awaits` 与多线程工作窃取调度说明。
- [tcp.md](./tcp.md)：TCP 层 `Address`、`Socket` 与 `Buffer` 说明。
- [net.md](./net.md)：Net 层双 fd 异步 `Stream` 与通用多线程 `Server` 说明。
- [http.md](./http.md)：HTTP/1.1 服务端、路由与 SSE 流式推送说明。
- [benchmark.md](./benchmark.md)：HTTP/1.1 端到端压测结果与复测步骤。
