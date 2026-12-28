# 性能压测与基准说明

> 导航：[首页](../README.md) · [Async](./async.md) · [TCP](./tcp.md) · [Net](./net.md) · [HTTP](./http.md) · [Util](./util.md) · **Benchmark**

下列两个目标都能响应 `GET /`。前者经过 HTTP 路由和响应构造，后者直接写出预先准备好的报文。两者都包含网络、系统调用和调度成本。

| 目标程序 | 源码位置 | 覆盖链路 | 每连接资源 | 评估目的 |
| --- | --- | --- | --- | --- |
| `main_test` | [test/main.cpp](../test/main.cpp) | `http::Server` → `net::Stream` 双 fd → `Parser` → 路径归一化 → `RadixTree` → `Response`/`Sender` | 2 个 fd + 读写 `tcp::Buffer` | 真实 HTTP/1.1 全协议栈端到端吞吐与延迟 |
| `fixed_response_bench` | [test/fixed_response_bench.cpp](../test/fixed_response_bench.cpp) | `async::Runtime` → `Socket::accept` → `async::read` / `async::write` 静态报文 | 1 个 fd + 4 KiB 协程帧缓冲 | 观察省去通用解析、路由及响应构造后的吞吐 |

---

## 完整 HTTP/1.1 协议栈压测对比

2026-12-28 在同一台共享服务器上测试了 5 个框架，每个框架分别测 3 轮长连接和短连接，共 30 组。Nexio 使用 `148d841` 的 `main_test`，请求经过 HTTP 解析、路径归一化、路由匹配和响应构造。

**长连接**三轮均由 Nexio 取得最高吞吐，QPS 中位数为 **893,319**，比 Drogon 高 12.5%。**短连接**三轮均由 Hical 取得最高吞吐，QPS 中位数为 **163,109**。在 `wrk` 未报告错误的组中，Nexio 的长、短连接 P99 每轮都最低。

### 测试环境与配置

- **主机**　双路 Intel Xeon Silver 4316，40 个物理核、80 个逻辑 CPU，Ubuntu 24.04.5，Linux 6.8.0-146-generic，`tcp_tw_reuse = 2`。
- **CPU 绑定**　服务端使用 NUMA 0 上的 `2,7,9,10,13,44,55,58`，客户端使用 `1,12,40,43,45,46,48,51,54,56,57,59`。这 20 个逻辑 CPU 分属不同物理核。主机 1 分钟负载在各组开始和结束时的采样范围为 19.2–37.4。
- **请求与响应**　通过回环地址访问 `GET / HTTP/1.1`，分别发送 `Connection: keep-alive` 和 `Connection: close`。每组开始前检查 `200 OK`、`text/html; charset=utf-8` 和 13 字节正文 `Hello, World!`。
- **压测流程**　每组单独启动服务进程，用 `wrk` 4.1.0 预热 3 秒，执行 `wrk -t12 -c400 -d30s --latency`，再静置 2 秒采样。各组串行执行，逐轮调整框架顺序。第一、三轮先测长连接，第二轮先测短连接。
- **统计口径**　吞吐、延迟、CPU、内存和 fd 各自取三轮中位数。例如，P99 取三次 `wrk` 报告的 P99 的中位数。错误数为三轮正式测试合计，预热不计入。
- **资源采样**　进程 CPU 每占满一个逻辑 CPU 计为 100%。内存取进程峰值 `VmHWM` 和静置后的 `VmRSS`。fd 在预热前、正式测试期间（约每 100 ms）和静置后采样，峰值可能遗漏瞬时尖峰。

### 5 框架横向对比（Nexio / Drogon / Hical / Crow / Oat++）

各框架均配置 8 个工作线程，部分框架另有辅助线程。三轮使用同一组可执行文件。

- **Nexio**　C++23 协程、工作窃取、单监听套接字和双 fd `Stream`。使用 GCC 14.2.0、Release（`-O3 -DNDEBUG`）。仅在测试副本中将默认 4 个 Worker 改为 8，并将 `GET /` 的内容类型从 `text/plain` 改为 `text/html`。
- **[Drogon](https://github.com/drogonframework/drogon) v1.9.14**　`trantor` 的 `epoll` 回调，`setThreadNum(8)`，日志级别 `kError`。
- **[Hical](https://github.com/Hical61/Hical) v2.7.3**　Boost.Asio 协程、`picohttpparser` 和 `SO_REUSEPORT` 并行接入。设置 `setIdleTimeout(0)`，关闭 `HICAL_ENABLE_MEMORY_TRACKING`，日志级别 `hError`，监听回环地址。
- **[Crow](https://github.com/CrowCpp/Crow)**　Standalone Asio、`epoll`、`concurrency(8)`，日志级别 `Error`。响应头标识为 `Crow/master`，未确认发布版本。
- **[Oat++](https://github.com/oatpp/oatpp) v1.4.0**　Async API，使用 `Executor(5, 2, 1, IO_WORKER_TYPE_EVENT)` 和 `AsyncHttpConnectionHandler`，编译时关闭对象计数和日志。

#### 长连接（`Connection: keep-alive`）

| 框架 | 三轮 QPS | QPS 中位数 | 三轮 P99（ms） | P99 中位数（ms） | `wrk` 错误合计 |
| --- | ---: | ---: | ---: | ---: | ---: |
| Nexio | 877,544 / 893,319 / 896,528 | **893,319** | 0.840 / 0.799 / 0.830 | **0.830** | 0 |
| Drogon | 794,000 / 814,793 / 779,120 | 794,000 | 3.420 / 0.990 / 3.500 | 3.420 | 0 |
| Hical | 690,122 / 692,844 / 711,353 | 692,844 | 1.960 / 1.980 / 2.440 | 1.980 | 0 |
| Crow | 529,134 / 539,047 / 565,135 | 539,047 | 1.250 / 1.230 / 0.850 | 1.230 | 0 |
| Oat++ | 448,145 / 454,486 / 446,050 | 448,145 | 1.420 / 1.420 / 1.230 | 1.420 | 0 |

| 框架 | Avg / P50 / P90 / Max（ms） | 进程 CPU | 峰值 / 静置内存（MiB） | fd 基线 → 峰值 → 静置 |
| --- | ---: | ---: | ---: | ---: |
| Nexio | 0.433 / 0.419 / 0.569 / 6.850 | 795.9% | 8.3 / 8.3 | 22 → 814 → 22 |
| Drogon | 0.570 / 0.453 / 0.810 / 16.370 | 754.9% | 14.7 / 14.7 | 46 → 442 → 46 |
| Hical | 0.578 / 0.557 / 0.722 / 10.290 | 794.8% | 13.0 / 13.0 | 45 → 441 → 45 |
| Crow | 0.731 / 0.691 / 0.768 / 6.300 | 696.6% | 6.8 / 6.8 | 30 → 426 → 30 |
| Oat++ | 0.880 / 0.847 / 0.950 / 7.500 | 520.7% | 9.6 / 9.6 | 12 → 408 → 12 |

长连接 15 组均无 `wrk` 错误。Nexio 的 8 个工作线程在三轮中的 CPU 使用率均在 99.3%–99.7% 之间。Nexio 服务端共记录 1,948 行 `Connection reset by peer`，集中在预热和正式压测结束时，单独统计。

#### 短连接（`Connection: close`）

| 框架 | 三轮 QPS | QPS 中位数 | 三轮 P99（ms） | P99 中位数（ms） | `wrk` 错误合计 |
| --- | ---: | ---: | ---: | ---: | ---: |
| Hical | 174,180 / 160,634 / 163,109 | **163,109** | 11.290 / 13.170 / 15.250 | 13.170 | 0 |
| Drogon | 116,259 / 120,295 / 127,711 | 120,295 | 20.500 / 25.860 / 18.630 | 20.500 | 0 |
| Nexio | 84,010 / 78,307 / 85,191 | 84,010 | 7.360 / 7.050 / 6.700 | **7.050** | 0 |
| Oat++ | 44,185 / 48,093 / 47,146 | 47,146 | 19.080 / 19.510 / 20.170 | 19.510 | 0 |
| Crow | 141,326 / 144,334 / 159,380 | 144,334 | 4.850 / 4.070 / 3.670 | 4.070 | 13,389,386 |

| 框架 | Avg / P50 / P90 / Max（ms） | 进程 CPU | 峰值 / 静置内存（MiB） | fd 基线 → 峰值 → 静置 |
| --- | ---: | ---: | ---: | ---: |
| Hical | 2.350 / 0.582 / 7.470 / 36.790 | 650.9% | 13.8 / 13.8 | 45 → 353 → 45 |
| Drogon | 4.610 / 3.260 / 12.040 / 43.320 | 471.8% | 3,982.6 / 3,982.6 | 46 → 354 → 46 |
| Nexio | 1.910 / 1.590 / 3.710 / 81.280 | 309.2% | 17.5 / 16.3 | 22 → 1190 → 22 |
| Oat++ | 3.880 / 2.520 / 9.080 / 52.390 | 246.7% | 20.7 / 16.1 | 12 → 514 → 12 |
| Crow | 2.600 / 2.330 / 3.590 / 18.220 | 525.4% | 6.6 / 6.6 | 30 → 411 → 30 |

Crow 的短连接测试共完成 13,389,491 次请求，`wrk` 另记录 13,389,386 次读取错误。独立探测中，Crow 收到 `Connection: close` 后返回 `Connection: Keep-Alive`，随后关闭连接。该组数据仅供参考，不参与排名。

Drogon 短连接测试静置 2 秒后的常驻内存中位数为 3,982.6 MiB。全部 30 组测试静置后，fd 数均回到各自的基线。

### 运行方式

在仓库根目录执行以下命令。两个示例默认都监听 `127.0.0.1:8081`，切换前请先按 `Ctrl+C` 停止正在运行的服务。

```bash
cmake --preset release
cmake --build --preset release --target main_test
./build/release/test/main_test
```

---

## 固定响应基准（`fixed_response_bench`）

`fixed_response_bench` 仅用于无请求体的 `GET / HTTP/1.1` 压测，识别请求头边界与 `Connection: close`，响应固定为 `Hello, World!`。

### 启动服务

两个可选参数依次是 Worker 数与端口，默认使用 `1` 个 Worker，监听 `127.0.0.1:8081`：

```bash
cmake --preset release
cmake --build --preset release --target fixed_response_bench
./build/release/test/fixed_response_bench 4 8081
```

## 用 `wrk` 测试两种服务

另开一个终端，先用 `curl -i http://127.0.0.1:8081/` 确认收到 `200 OK` 和 `Hello, World!`。以下命令使用 4 个压测线程，分别测试两种连接方式与两档并发，先预热 3 秒再计时 30 秒。需要预先安装 `wrk`。

```bash
for mode in keep-alive close; do
    for connections in 100 1000; do
        wrk -t4 -c "$connections" -d3s -H "Connection: $mode" http://127.0.0.1:8081/
        wrk -t4 -c "$connections" -d30s --latency -H "Connection: $mode" http://127.0.0.1:8081/
    done
done
```

### 复测五框架对比中的 Nexio

在 `test/main.cpp` 的测试副本中将 `run(gateway_main(), 4)` 改为 `run(gateway_main(), 8)`，将 `hello` 的内容类型改为 `text/html; charset=utf-8`，按上文重新编译 `main_test`。用 `lscpu -e=CPU,CORE,SOCKET,NODE` 核对拓扑，按本机情况调整以下 CPU 编号。

在服务端终端启动一个新进程。

```bash
taskset -c 2,7,9,10,13,44,55,58 ./build/release/test/main_test
```

在另一个终端测试一种连接模式。将 `mode` 设为 `keep-alive` 或 `close`。

```bash
mode=keep-alive
client_cpus=1,12,40,43,45,46,48,51,54,56,57,59
url=http://127.0.0.1:8081/
curl -i -H "Connection: $mode" "$url"
taskset -c "$client_cpus" wrk -t12 -c400 -d3s -H "Connection: $mode" "$url"
taskset -c "$client_cpus" wrk -t12 -c400 -d30s --latency -H "Connection: $mode" "$url"
sleep 2
```

记录正式测试的吞吐、延迟、非 2xx/3xx 响应和 Socket 错误。静置采样后按 `Ctrl+C` 停止服务。每组重新启动服务，两种模式各测三轮。

---

## 相关文档

- [async.md](./async.md)：核心异步协程运行时、调度器与 Reactor 原理。
- [tcp.md](./tcp.md)：TCP 层 `Address`、`Socket` 与 `Buffer` 说明。
- [net.md](./net.md)：Net 层双 fd 异步 `Stream` 与 `Server` 接入机制。
- [http.md](./http.md)：HTTP/1.1 服务端、路由与 SSE 流式推送说明。
- [util.md](./util.md)：Util 基础层异步日志、`Expected`/`Error` 与底层并发队列说明。
