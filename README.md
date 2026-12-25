<div align="center">
  <pre>
███╗   ██╗███████╗██╗  ██╗██╗ ██████╗ 
████╗  ██║██╔════╝╚██╗██╔╝██║██╔═══██╗
██╔██╗ ██║█████╗   ╚███╔╝ ██║██║   ██║
██║╚██╗██║██╔══╝   ██╔██╗ ██║██║   ██║
██║ ╚████║███████╗██╔╝ ██╗██║╚██████╔╝
╚═╝  ╚═══╝╚══════╝╚═╝  ╚═╝╚═╝ ╚═════╝ 
  </pre>

  <p align="center">
    <img src="https://img.shields.io/badge/C%2B%2B-23-blue.svg" alt="C++23">
    <img src="https://img.shields.io/badge/Platform-Linux-red.svg" alt="Linux">
    <img src="https://img.shields.io/badge/Design-Header--Only-brightgreen.svg" alt="Header-Only">
    <img src="https://img.shields.io/badge/Build-CMake%20%7C%20Ninja-blueviolet.svg" alt="CMake">
  </p>

  <p align="center"><b>Nexio — 基于现代 C++ 的多线程异步运行时框架</b></p>
</div>

---

**Nexio** 是一个面向 Linux 的零外部依赖、Header-Only C++23 异步运行时框架。项目以 **`nexio::async` 非对称协程工作窃取调度与 `epoll` 事件驱动** 为核心，自底向上构建了基础并发工具层（`nexio::util`）、非阻塞传输层（`nexio::tcp` / `nexio::net`）以及开箱即用的 HTTP/1.1 与 SSE 流式服务端（`nexio::http`）。

## 架构分层

```
┌────────────────────────────────────────────────────────────────────────────┐
│  nexio::http   HTTP/1.1 与 SSE 服务端：流式 Parser · RadixTree 基数树路由  │
│                Response(Body / File / Stream) · SseWriter(chunked 推流)    │
├────────────────────────────────────────────────────────────────────────────┤
│  nexio::net    Server(单监听排空 · 并发限流 · EMFILE 恢复) · Stream(双 fd) │
│  nexio::tcp    Socket(非阻塞原语) · Address(IPv4) · Buffer(三段式 / readv) │
├─────────────────────────────────────▲──────────────────────────────────────┤
│                                     │ 协程调度 · 异步 I/O · 定时 · 取消    │
│  nexio::async  Runtime · detail::Loop(事件循环中介编排)                    │
│                ├─ Scheduler(256 预算 · 延迟子发布) ──▶ Coordinator(聚合根) │
│                └─ Reactor(epoll · 定时器 · WaitId) ──▶ Waker(零分配唤醒)   │
│                Task<T> · co_awaits · spawn · when_any · FdAwaiter · sleep  │
├────────────────────────────────────────────────────────────────────────────┤
│  nexio::util   Expected / Error · AsyncLogger(每线程块池) · UniqueFd       │
│                WorkStealingQueue · ConcurrentBatchQueue · IntrusiveQueue   │
└────────────────────────────────────────────────────────────────────────────┘
```

## 核心特性

- **单向解耦的多线程工作窃取运行时**（详见 [docs/async.md](docs/async.md)）：
  - **三层就绪队列与预算控制**：LIFO 接续槽 `run_next_` + 缓存行对齐的 256 槽无锁环形 `LocalQueue` + 侵入式批量 `GlobalQueue`，配合每轮 `256` 调度预算与全局周期抽查兼顾缓存局部性与公平性。
  - **无竞态挂起与防惊群唤醒**：子任务经 `defer_child` 暂存至父协程进入 `Waiting` 态后再统一发布，根除跨线程提前销毁父帧的竞态；通过 `ParkGuard` 的 `seq_cst` 对称屏障、搜索者比例限流（`< 50%`）与接力唤醒消除丢唤醒和惊群效应。
- **`co_awaits` 零异常错误短路**（详见 [docs/async.md](docs/async.md) 与 [docs/util.md](docs/util.md)）：
  - 全链路采用 `util::Expected<T>`（`std::expected<T, std::error_code>`）传播错误；通过 `await_transform` 特化实现类 Rust `?` 的 `co_awaits` 语法——成功零挂起原地解包，失败立即短路并按 RAII 逆序回收协程帧。
- **全双工网络与零拷贝 HTTP/1.1 · SSE 服务端**（详见 [docs/tcp.md](docs/tcp.md)、[docs/net.md](docs/net.md)、[docs/http.md](docs/http.md)）：
  - `net::Stream` 通过 `F_DUPFD_CLOEXEC` 拆分独立读写 fd，天然支持全双工并发读写；`net::Server` 利用 C++23 `deducing this` 实现静态多态连接分派，内置单监听排空、信号量连接限流与预留 fd 的 `EMFILE` 自恢复。
  - `http::Server` 支持增量状态机解析、URL 路径就地归一化、压缩前缀基数树路由、`writev` 聚集写、`sendfile` 静态文件零拷贝，以及支持客户端断连即时停算的 chunked `SseWriter`。

## 性能表现

测试环境：80 核 Xeon Silver 4316（Ubuntu 24.04 / Linux 6.8，`g++-14 -O3 -DNDEBUG`），同 Socket 20 个独立物理核隔离（无超线程兄弟核共享）——服务端 8 核运行完整 HTTP/1.1 解析与路由，`wrk -t12 -c400 -d30s` 绑定另外 12 核，统一返回 `200 OK` + `Hello, World!`（完整延迟分位、CPU 分布与 fd 监控详见 [docs/benchmark.md](docs/benchmark.md)）：

| 框架 | 架构 / 并发模型 | 长连接 QPS（P99 / `VmHWM`） | 短连接 QPS（P99 / `VmHWM`） |
| --- | --- | --- | --- |
| **Nexio** | C++20 协程 (`epoll`) + 工作窃取 | **671,266** (`1.31ms` / **`7.7 MiB`**) | **104,830** (**`7.55ms`** / `16.3 MiB`) |
| **[Drogon](https://github.com/drogonframework/drogon)** v1.9.14 | C++20 (`trantor` `epoll` 回调) | **746,403** (`1.23ms` / `14.8 MiB`) | 90,884 (`20.63ms` / `3.05 GiB`¹) |
| **[Hical](https://github.com/Hical61/Hical)** v2.7.3 | C++20 协程 (Boost.Asio + `SO_REUSEPORT`) | 628,576 (`5.19ms` / `13.3 MiB`) | **128,592** (`17.39ms` / **`12.1 MiB`**) |
| **[Crow](https://github.com/CrowCpp/Crow)** v1.3.4 | C++17 (Standalone Asio `epoll`) | 453,045 (`1.38ms` / `6.8 MiB`) | `129,109`² (`4.52ms` / `6.5 MiB`) |
| **[Oat++](https://github.com/oatpp/oatpp)** v1.4.0 | C++17 Async API (`Executor(5,2,1)` `epoll`) | 373,138 (`1.65ms` / `11.0 MiB`) | 47,233 (`16.96ms` / `19.0 MiB`) |

> 口径说明：各基线均按官方推荐 Release 高性能配置关闭热路径日志（Hical 关闭内存统计并设 `setIdleTimeout(0)`，Oat++ 使用 Async API 并启用 `OATPP_DISABLE_ENV_OBJECT_COUNTERS`）。  
> ¹ Drogon 短连接完成 273 万次建连后 `VmRSS` 涨至 `3.05 GiB` 且静置未回落（0 错误）；² Crow 短连接几乎每次请求均触发 1 次 `wrk` socket read 异常（`read: 3,878,787`），其余各组均为 **0 错误**且压测后 fd 完整归回基线。Nexio 在长连接下领先 Hical/Crow/Oat++ 且 8 核极差仅 `0.7%`，在 0 错误短连接组中 P99 延迟最低（`7.55ms`）并反超 Drogon 吞吐 **+15.3%**。

---

## 快速开始

### 环境要求

- **操作系统**：Linux（依赖 `epoll`、`eventfd`、`accept4`、`sendfile`）
- **编译器**：支持 C++23 协程与标准库特性的编译器（默认查找 `g++-14`，使用 `std::expected`、`deducing this`、`std::move_only_function`、`<experimental/scope>`）
- **构建工具**：CMake >= 3.21、Ninja

### 构建与运行测试

```bash
# Debug 构建并运行核心测试
cmake --preset debug && cmake --build --preset debug
./build/debug/test/runtime_test
./build/debug/test/ready_queue_test
./build/debug/test/cancel_test
./build/debug/test/http_server_test
./build/debug/test/sse_test

# Release 构建
cmake --preset release && cmake --build --preset release
```

### CMake 集成（Header-Only）

```cmake
add_subdirectory(nexio)
target_link_libraries(your_app PRIVATE nexio::nexio)
```

- 统一聚合头文件：`#include <nexio/nexio.hpp>`
- 按模块按需引入：如 `#include <nexio/async/runtime.hpp>`、`#include <nexio/net/server.hpp>`、`#include <nexio/http/server.hpp>`

---

## 使用示例

### 1. Async 协程运行时（`Runtime` / `co_awaits` / `spawn` / `when_any`）

```cpp
#include <nexio/nexio.hpp>
#include <chrono>
#include <string>
#include <variant>

using namespace nexio;
using namespace std::chrono_literals;

async::Task<util::Expected<std::string>> fetch_data() {
    co_awaits async::sleep_for(50ms); // 被取消时自动短路返回 Error::Cancelled
    co_return std::string{"payload ready"};
}

async::Task<util::Expected<>> app() {
    // spawn 同步返回 Expected<>，单重 co_await 即可校验并按需短路
    co_await async::spawn([]() -> async::Task<> {
        (void)co_await async::sleep_for(10ms);
        util::LOG_INFO("background task finished");
    }());

    auto raced = co_awaits async::when_any(fetch_data(), async::sleep_for(200ms));
    if (raced.index() == 0) {
        util::LOG_INFO("got: {}", std::get<0>(raced));
    } else {
        util::LOG_WARN("timeout");
    }
    co_return {};
}

int main() {
    auto res = async::Runtime::instance().run(app(), 4);
    return res ? 0 : 1;
}
```

底层也可直接驱动任意非阻塞文件描述符：

```cpp
#include <nexio/nexio.hpp>
#include <cstddef>

using namespace nexio;

async::Task<util::Expected<>> echo_once(int fd) {
    char buf[1024];
    const std::size_t n = co_awaits async::read(fd, buf, sizeof(buf));
    if (n > 0) {
        co_awaits async::write(fd, buf, n);
    }
    co_return {};
}
```

### 2. HTTP/1.1 路由与常规响应

```cpp
#include <nexio/http/server.hpp>
#include <chrono>
#include <format>

using namespace nexio;
using namespace std::chrono_literals;

int main() {
    auto exp =
        http::Server::server()
            .get("/users/:id",
                 [](const http::Request &req)
                     -> async::Task<util::Expected<http::Response>> {
                     const auto id = req.path("id").value_or("unknown");
                     const auto lang = req.query("lang").value_or("zh");
                     co_return http::Response{}
                         .with_status(200)
                         .content_type("application/json; charset=utf-8")
                         .with_body(std::format(R"({{"id":"{}","lang":"{}"}})",
                                                id, lang));
                 })
            .post("/echo",
                  [](const http::Request &req)
                      -> async::Task<util::Expected<http::Response>> {
                      if (req.body.empty()) {
                          co_return http::Response{}
                              .with_status(400)
                              .with_body("empty body");
                      }
                      co_return http::Response{}
                          .with_status(200)
                          .content_type("text/plain; charset=utf-8")
                          .with_body(req.body);
                  })
            .timeout(30s)
            .listen("0.0.0.0", 8081)
            .loop(4)
            .start();
    return exp ? 0 : 1;
}
```

### 3. 静态文件零拷贝响应（`sendfile`）

```cpp
#include <nexio/http/server.hpp>
#include <filesystem>
#include <string_view>

using namespace nexio;

void register_static_routes() {
    const std::filesystem::path root = "/var/www/public";
    http::Server::server().get(
        "/assets/:filename",
        [root](const http::Request &req)
            -> async::Task<util::Expected<http::Response>> {
            const auto name = req.path("filename").value_or("");
            if (name.empty() || name.find('/') != std::string_view::npos) {
                co_return http::Response{}.with_status(400).with_body("invalid");
            }
            // 自动按扩展名推断 MIME，并通过 sendfile 零拷贝发送
            co_return http::Response{}.with_file(root / name);
        });
}
```

### 4. SSE 大模型流式输出与断连即时停算

```cpp
#include <nexio/nexio.hpp>
#include <chrono>
#include <cstddef>
#include <iterator>
#include <string>
#include <string_view>
#include <utility>

using namespace nexio;
using namespace std::chrono_literals;

int main() {
    auto exp =
        http::Server::server()
            .post("/v1/chat",
                  [](const http::Request &req)
                      -> async::Task<util::Expected<http::Response>> {
                      if (req.body.empty()) {
                          co_return http::Response{}
                              .with_status(400)
                              .content_type("application/json")
                              .with_body(R"({"error":"empty prompt"})");
                      }

                      std::string prompt = req.body;
                      co_return http::Response{}.with_sse(
                          [prompt = std::move(prompt)](http::SseWriter &sse)
                              -> async::Task<util::Expected<>> {
                              util::LOG_INFO("streaming prompt: {}", prompt);
                              co_awaits sse.send_comment("keep-alive");

                              constexpr std::string_view tokens[] = {
                                  R"({"delta":"Nexio "})",
                                  R"({"delta":"支持 "})",
                                  R"({"delta":"SSE 流式输出"})",
                              };
                              for (std::size_t i = 0; i < std::size(tokens);
                                   ++i) {
                                  auto raced = co_await async::when_any(
                                      async::sleep_for(80ms),
                                      sse.wait_disconnect());
                                  if (!raced || raced->index() == 1) {
                                      co_return {}; // 客户端断开，立即停止生成
                                  }
                                  co_awaits sse.send_event(
                                      "token", tokens[i], std::to_string(i + 1));
                              }
                              co_awaits sse.send_data("[DONE]");
                              co_return {}; // 自动补发 chunked 终止块 0\r\n\r\n
                          });
                  })
            .listen("127.0.0.1", 8081)
            .loop(4)
            .start();
    return exp ? 0 : 1;
}
```

```bash
curl -N -X POST http://127.0.0.1:8081/v1/chat \
  -H "Content-Type: application/json" -d '{"prompt":"介绍一下Nexio"}'
```

---

## 模块文档导航

| 文档 | 模块与内容概览 |
| --- | --- |
| [docs/async.md](docs/async.md) | **Async 核心层**：`Runtime` / `Task` / `co_awaits` / `when_any` / `FdAwaiter`、模块依赖拓扑、单轮 6 步编排与工作窃取调度原理 |
| [docs/tcp.md](docs/tcp.md) | **TCP 传输层**：`Address` IPv4 严格解析、`Socket` 非阻塞建连两步语义与 `Buffer` 三段式 `readv` 缓冲设计 |
| [docs/net.md](docs/net.md) | **Net 抽象层**：双 fd 全双工 `Stream`、静态多态 `Server` 单监听排空、并发限流与 `EMFILE` 预留 fd 恢复 |
| [docs/http.md](docs/http.md) | **HTTP/SSE 扩展层**：`Server`、`Parser` 安全上限、URL 归一化与 `RadixTree` 路由、零拷贝文件与 `SseWriter` 两阶段推流 |
| [docs/util.md](docs/util.md) | **Util 基础层**：每线程块池异步 `Logger` 与 `NEXIO_ASSERT`、`Expected`/`Error` 错误模型、`UniqueFd`、`FieldMap` 与无锁并发队列 |
| [docs/benchmark.md](docs/benchmark.md) | **压测与基准说明**：完整 HTTP/1.1 协议栈压测数据、纯运行时固定响应基准与 `wrk` 复现流程 |
