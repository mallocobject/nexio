# 性能压测与基准说明

> 导航：[首页](../README.md) · [Async](./async.md) · [TCP](./tcp.md) · [Net](./net.md) · [HTTP](./http.md) · [Util](./util.md) · **Benchmark**

Nexio 提供两类压测可执行目标，分别用于评估**完整 HTTP/1.1 业务栈性能**与**纯异步运行时调度上限**：

| 目标程序 | 源码位置 | 覆盖链路 | 每连接资源 | 评估目的 |
| --- | --- | --- | --- | --- |
| `main_test` | `test/main.cpp` | `http::Server` → `net::Stream` 双 fd → `Parser` → 路径归一化 → `RadixTree` → `Response`/`Sender` | 2 个 fd + 读写 `tcp::Buffer` | 真实 HTTP/1.1 全协议栈端到端吞吐与延迟 |
| `fixed_response_bench` | `test/fixed_response_bench.cpp` | `async::Runtime` → `Socket::accept` → `async::read` / `async::write` 静态报文 | 1 个 fd + 4 KiB 协程栈缓冲 | 剥离 HTTP 解析与路由后的纯调度器 + Reactor 吞吐上限 |

---

## 完整 HTTP/1.1 协议栈压测参考

### 测试环境与配置

- **硬件与系统**：80 核 Intel Xeon Silver 4316，Ubuntu 24.04 / Linux 6.8，`tcp_tw_reuse = 2`
- **编译配置**：`g++-14`，Release（`-O3 -DNDEBUG`）
- **CPU 隔离**：同 Socket（NUMA node 0）上 20 个互不重叠的独立物理核（无超线程兄弟核共享）——服务端绑定 8 核（`loop(8)`），`wrk` 压测端绑定独立 12 核
- **压测方式**：每种模式先预热 3s，随后对同一服务进程连续执行 3 轮 `wrk -t12 -c400 -d30s --latency`（每轮间隔 2s 静置采样），分别测试 `Connection: keep-alive` 与 `Connection: close`

### 3 轮均值汇总

| 场景 | 3 轮均值 QPS (req/s) | 范围 / CV | Avg / P50 / P99 | 8 Worker CPU 分布 | 峰值 `VmHWM` | 错误 / 静置 fd |
| --- | ---: | --- | --- | --- | ---: | --- |
| **长连接 (`keep-alive`)** | **592,271** | `583.7k – 601.4k` (`1.49%`) | `711us / 574us / 3.44ms` | `92.7% – 96.3%` | 10.1 MiB | 全 0 / `22 → 22` |
| **短连接 (`close`)** | **48,877** | `46.8k – 51.9k` (`5.52%`) | `4.54ms / 3.13ms / 22.18ms` | `23.8% – 28.0%` | 20.1 MiB | 全 0 / `22 → 22` |

### 逐轮明细（波动与内存/fd 稳定性）

| 模式 / 轮次 | QPS (req/s) | 请求数 | Avg / P50 / P99 / Max | 8 Worker CPU | 峰值 / 静置 `VmRSS` | `VmHWM` | fd（峰值 → 静置） | 错误 |
| --- | ---: | ---: | --- | --- | --- | ---: | --- | --- |
| `keep-alive` R1 | 601,396 | 18,089,182 | `700us / 567us / 3.39ms / 28.77ms` | `95.0% – 96.0%` | `9.2 / 9.2 MiB` | 9.2 MiB | `814 → 22` | 0 |
| `keep-alive` R2 | 591,674 | 17,796,763 | `704us / 577us / 3.37ms / 22.35ms` | `93.8% – 96.3%` | `9.5 / 9.4 MiB` | 9.4 MiB | `814 → 22` | 0 |
| `keep-alive` R3 | 583,743 | 17,565,459 | `728us / 578us / 3.56ms / 23.80ms` | `92.7% – 95.0%` | `10.1 / 10.1 MiB` | 10.1 MiB | `814 → 22` | 0 |
| `close` R1 | 47,900 | 1,441,751 | `4.63ms / 3.24ms / 22.29ms / 80.90ms` | `24.0% – 25.3%` | `18.5 / 18.1 MiB` | 19.1 MiB | `664 → 22` | 0 |
| `close` R2 | 46,806 | 1,406,274 | `4.68ms / 3.24ms / 22.62ms / 64.65ms` | `23.8% – 25.4%` | `18.9 / 17.8 MiB` | 20.1 MiB | `1014 → 22` | 0 |
| `close` R3 | 51,926 | 1,563,269 | `4.30ms / 2.90ms / 21.62ms / 92.64ms` | `26.1% – 28.0%` | `19.3 / 19.2 MiB` | 20.1 MiB | `852 → 22` | 0 |

> 稳定性说明：长连接 3 轮累计处理约 **5,345 万次请求**（CV `1.49%`），峰值内存 10.1 MiB；短连接 3 轮累计完成约 **441 万次建连/断连**（CV `5.52%`），`VmHWM` 在第 2 轮封顶 `20.1 MiB` 后不再增长。短连接场景下 Worker CPU 约 `24% – 28%`，瓶颈主要在单监听 `accept` 排空以及高频 TCP 握手 / `TIME_WAIT` 与 `F_DUPFD_CLOEXEC` 内核态开销；每轮结束后全部 fd 精确归回基线 `22`，无连接错误与资源泄漏。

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
