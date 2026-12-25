# 性能压测与基准说明

> 导航：[首页](../README.md) · [Async](./async.md) · [TCP](./tcp.md) · [Net](./net.md) · [HTTP](./http.md) · [Util](./util.md) · **Benchmark**

Nexio 提供两类压测可执行目标，分别用于评估**完整 HTTP/1.1 业务栈性能**与**纯异步运行时调度上限**：

| 目标程序 | 源码位置 | 覆盖链路 | 每连接资源 | 评估目的 |
| --- | --- | --- | --- | --- |
| `main_test` | `test/main.cpp` | `http::Server` → `net::Stream` 双 fd → `Parser` → 路径归一化 → `RadixTree` → `Response`/`Sender` | 2 个 fd + 读写 `tcp::Buffer` | 真实 HTTP/1.1 全协议栈端到端吞吐与延迟 |
| `fixed_response_bench` | `test/fixed_response_bench.cpp` | `async::Runtime` → `Socket::accept` → `async::read` / `async::write` 静态报文 | 1 个 fd + 4 KiB 协程栈缓冲 | 剥离 HTTP 解析与路由后的纯调度器 + Reactor 吞吐上限 |

---

## 完整 HTTP/1.1 协议栈压测对比

### 测试环境与配置

- **硬件与系统**：80 核 Intel Xeon Silver 4316，Ubuntu 24.04 / Linux 6.8，`tcp_tw_reuse = 2`
- **编译配置**：`g++-14`，Release（`-O3 -DNDEBUG`）
- **CPU 隔离**：同 Socket（NUMA node 0）上 20 个互不重叠的独立物理核（无超线程兄弟核共享）——服务端绑定 8 核，`wrk` 压测端绑定独立 12 核
- **压测方式**：每种模式先预热 3s，再执行 `wrk -t12 -c400 -d30s --latency`（压测后静置 2s 采样内存与 fd），分别测试 `Connection: keep-alive` 与 `Connection: close`，统一响应 `200 OK`、`text/html; charset=utf-8`、`"Hello, World!"`

### 5 框架横向对比（Nexio / Drogon / Hical / Crow / Oat++）

均为 8 线程完整 HTTP/1.1 解析 + 路由，同机同规格（20 个独立物理核隔离，`g++-14 -O3 -DNDEBUG`），统一关闭热路径日志并返回 `200 OK`、`text/html; charset=utf-8`、`"Hello, World!"`：

- **Hical v2.7.3**：`setIdleTimeout(0)`、关闭 `HICAL_ENABLE_MEMORY_TRACKING`、日志级别 `hError`（内置 `picohttpparser` + 8 线程 `SO_REUSEPORT`）
- **Drogon v1.9.14**：`trantor` `epoll` 回调模式、`setThreadNum(8)`、日志级别 `kError`
- **Crow v1.3.4**：Standalone Asio `epoll`、`concurrency(8)`、日志级别 `Error`
- **Oat++ v1.4.0**：Async API（`Executor(5, 2, 1, IO_WORKER_TYPE_EVENT)` + `AsyncHttpConnectionHandler`），开启 `OATPP_DISABLE_ENV_OBJECT_COUNTERS` 与日志编译期关闭宏

*(注：Nexio 与 Hical 在宿主机背景负载 `48–52` 下同窗口连续测得；Drogon、Crow、Oat++ 在同机负载 `36–46` 下同窗口连续测得。)*

#### 长连接（`Connection: keep-alive`）

| 框架 | 架构 / 并发模型 | **QPS (req/s)** | Avg / P50 / P90 / P99 / Max | 8 核 CPU 分布（总 CPU） | 峰值 `VmHWM`（静置） | fd（基线 → 峰 → 静置） | 错误 |
| --- | --- | ---: | --- | --- | ---: | --- | --- |
| **[Drogon](https://github.com/drogonframework/drogon)** v1.9.14 | `trantor` `epoll` 回调 | **746,403** | `524us / 465us / 773us / 1.23ms / 29.09ms` | `98.1% – 98.3%` (786%) | 14.8 MiB (14.8 MiB) | `46 → 442 → 46` | 0 |
| **Nexio** | C++23 协程 + 工作窃取 | **671,266** | `574us / 517us / 838us / 1.31ms / 26.65ms` | **`97.6% – 98.3%`** (783%) | **7.7 MiB** (7.7 MiB) | `22 → 814 → 22` | 0 |
| **[Hical](https://github.com/Hical61/Hical)** v2.7.3 | Boost.Asio 协程 + `SO_REUSEPORT` | 628,576 | `0.90ms / 358us / 2.55ms / 5.19ms / 18.40ms` | `53.9% – 98.2%` (610%) | 13.3 MiB (13.3 MiB) | `45 → 441 → 45` | 0 |
| **[Crow](https://github.com/CrowCpp/Crow)** v1.3.4 | Standalone Asio `epoll` | 453,045 | `870us / 746us / 1.23ms / 1.38ms / 10.76ms` | `0.0% – 98.1%` (685%) | **6.8 MiB** (6.8 MiB) | `30 → 426 → 30` | 0 |
| **[Oat++](https://github.com/oatpp/oatpp)** v1.4.0 | Async API (`Executor(5,2,1)`) | 373,138 | `1.05ms / 910us / 1.47ms / 1.65ms / 10.30ms` | `0.3% – 98.2%` (507%) | 11.0 MiB (10.3 MiB) | `12 → 408 → 12` | 0 |

#### 短连接（`Connection: close`）

| 框架 | 接入 / 处理特点 | **QPS (req/s)** | Avg / P50 / P90 / P99 / Max | 8 核 CPU 分布（总 CPU） | 峰值 `VmHWM`（静置） | fd（基线 → 峰 → 静置） | 错误 |
| --- | --- | ---: | --- | --- | ---: | --- | --- |
| **[Hical](https://github.com/Hical61/Hical)** v2.7.3 | 8 线程 `SO_REUSEPORT` 并行 accept | **128,592** | `3.29ms / 2.02ms / 8.33ms / 17.39ms / 29.67ms` | `50.6% – 67.9%` (460%) | **12.1 MiB** (12.1 MiB) | `45 → 146 → 45` | 0 |
| **Nexio** | 单监听排空 + 工作窃取 / 双 fd | **104,830** | **`2.00ms / 1.41ms / 3.10ms / 7.55ms`** `/ 228.88ms` | **`55.6% – 56.9%`** (449%) | 16.3 MiB (15.1 MiB) | `22 → 657 → 22` | 0 |
| **[Drogon](https://github.com/drogonframework/drogon)** v1.9.14 | `trantor` 多 EventLoop | 90,884 | `5.11ms / 3.84ms / 13.58ms / 20.63ms / 47.92ms` | `57.3% – 65.2%` (498%) | `3,049 MiB` (3,049 MiB) | `46 → 275 → 46` | 0 |
| **[Oat++](https://github.com/oatpp/oatpp)** v1.4.0 | Async API (`Executor(5,2,1)`) | 47,233 | `3.80ms / 3.37ms / 7.80ms / 16.96ms / 47.30ms` | `17.0% – 45.1%` (298%) | 19.0 MiB (10.5 MiB) | `12 → 481 → 12` | 0 |
| **[Crow](https://github.com/CrowCpp/Crow)** v1.3.4 | Standalone Asio `epoll` | `129,109`* | `2.74ms / 2.48ms / 3.91ms / 4.52ms / 32.41ms` | `32.4% – 96.2%` (548%) | 6.5 MiB (6.5 MiB) | `30 → 349 → 30` | `read: 3,878,787`* |

> 说明：
> - **长连接**：Nexio（`671.3k`）领先 Hical、Crow 与 Oat++，P99（`1.31ms`）接近 Drogon（`1.23ms`）且内存（`7.7 MiB`）仅为其约一半；Hical 的 `SO_REUSEPORT` 静态分核在长连接下出现核间不均（`53.9% – 98.2%`），拉高了 P99（`5.19ms`）。
> - **短连接**：Hical 凭借 8 核 `SO_REUSEPORT` 并行接入吞吐占优，Nexio 在全部 0 错误组中保持最低的 Avg/P50/P99 延迟（`7.55ms`）和 `1.3%` 核间极差，且吞吐反超 Drogon（`+15.3%`）；Drogon 短连接 273 万次建连后 `VmRSS` 涨至 `3.05 GiB` 且静置未回落；Crow 短连接几乎每请求触发 1 次 `wrk` socket read 异常（`3,878,787` / `3,878,834`），故标记 `*` 仅供参考。

### 运行方式

`test/main.cpp` 默认监听 `127.0.0.1:8081`、开启 `loop(4)`（复现 8 核压测时可将 `loop(4)` 改为 `loop(8)` 并配合 `taskset -c` 隔离服务端与 `wrk` 核组）：

```bash
cmake --preset release
cmake --build --preset release --target main_test
./build/release/test/main_test
```

---

## 固定响应纯运行时基准（`fixed_response_bench`）

`fixed_response_bench` 仅用于无请求体的 `GET / HTTP/1.1` 压测，识别请求头边界与 `Connection: close`，响应固定为 `Hello, World!`。

### 启动服务

两个可选参数依次是 Worker 数与端口，默认使用 `1` 个 Worker，监听 `127.0.0.1:8081`：

```bash
cmake --preset release
cmake --build --preset release --target fixed_response_bench
./build/release/test/fixed_response_bench 4 8081
```

### 运行 `wrk`

在另一个终端分别测试长、短连接与不同并发数（每组预热 3 秒，正式计时 30 秒）：

```bash
for mode in keep-alive close; do
    for connections in 100 1000; do
        wrk -t4 -c "$connections" -d3s -H "Connection: $mode" http://127.0.0.1:8081/
        wrk -t4 -c "$connections" -d30s --latency -H "Connection: $mode" http://127.0.0.1:8081/
    done
done
```

按 `Ctrl+C` 结束服务。

---

## 相关文档

- [async.md](./async.md)：核心异步协程运行时、调度器与 Reactor 原理。
- [tcp.md](./tcp.md)：TCP 层 `Address`、`Socket` 与 `Buffer` 说明。
- [net.md](./net.md)：Net 层双 fd 异步 `Stream` 与 `Server` 接入机制。
- [http.md](./http.md)：HTTP/1.1 服务端、路由与 SSE 流式推送说明。
- [util.md](./util.md)：Util 基础层异步日志、`Expected`/`Error` 与底层并发队列说明。
