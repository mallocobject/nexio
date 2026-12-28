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

**Nexio** 是面向 Linux 的 C++23 头文件库，提供基于 `epoll` 的协程运行时、异步 TCP 字节流、HTTP/1.1 服务端和 SSE 推送。使用时只需包含头文件，无需编译独立的 Nexio 库。

[快速开始](#快速开始) · [接入项目](#接入项目) · [模块文档](#模块文档) · [运行测试](#运行测试) · [性能表现](#性能表现)

## 快速开始

以下命令在仓库根目录执行。

- **编译器**　示例使用 GCC 14。编译器及标准库需支持 C++23 显式对象形参、`std::expected`、`std::move_only_function` 和 `<experimental/scope>`。
- **构建工具**　仓库的 [CMake 预设](CMakePresets.json) 使用版本 6，需要 CMake 3.25 或更高版本和 Ninja。不使用预设时，项目最低要求为 CMake 3.21。

### 运行协程示例

```bash
cmake --preset debug
cmake --build --preset debug --target test main_test
./build/debug/test/test
```

[协程示例](test/task_test.cpp) 用 `when_any` 等待计算结果或超时。正常情况下会打印 `answer = 42`，随后入口任务退出，通过显式传给 `spawn` 的停止令牌取消后台提醒。

### 启动 HTTP 和 SSE 服务

```bash
./build/debug/test/main_test
```

[服务端示例](test/main.cpp) 使用 4 个工作线程，监听 `127.0.0.1:8081`。在另一个终端中测试两个路由。

```bash
curl -sS http://127.0.0.1:8081/
printf '\n'
curl -sS -N -H 'Content-Type: text/plain' --data-binary 'Hello' http://127.0.0.1:8081/v1/chat
```

`GET /` 返回 `Hello, World!`。`POST /v1/chat` 演示 SSE 回显，依次发送一条注释、请求正文和结束标记。`-N` 让 curl 收到数据就输出。

```text
: keep-alive

data: Hello

data: [DONE]

```

也可以让 curl 使用 HTTP/1.1 分块上传。服务端先把各块拼成完整的 `req.body`，再调用同一个处理函数，输出与上面相同。

```bash
curl --http1.1 -sS -N -H 'Transfer-Encoding: chunked' -H 'Expect:' \
  -H 'Content-Type: text/plain' --data-binary 'Hello' http://127.0.0.1:8081/v1/chat
```

空正文会收到普通的 `400` JSON 响应。按 `Ctrl+C` 停止示例服务。更多示例见 [HTTP 路由、文件和 SSE](docs/http.md)。

示例在 `gateway_main()` 中配置路由并等待 `server.serve()`，由 `Runtime::instance().run(gateway_main(), 4)` 启动。也可以用 [`server.serve()`](docs/net.md#在已有运行时中启动服务) 将监听任务与其他协程放入同一个 `when_any`。

## 接入项目

### 直接编译

将下面的代码保存为 `app.cpp`。`Runtime::run` 阻塞到任务结束并完成清理。`co_awaits` 会等待异步操作并解包 `Expected`，失败时把错误码返回给调用方。

```cpp
#include <nexio/async/runtime.hpp>
#include <nexio/async/sleep.hpp>
#include <chrono>
#include <iostream>

using namespace nexio;
using namespace std::chrono_literals;

async::Task<util::Expected<>> app() {
    co_awaits async::sleep_for(10ms);
    std::cout << "Hello, Nexio!\n";
    co_return {};
}

int main() {
    auto result = async::Runtime::instance().run(app());
    if (!result) {
        std::cerr << result.error().message() << '\n';
        return 1;
    }
    return 0;
}
```

```bash
g++-14 -std=c++23 -pthread -Iinclude app.cpp -o app
./app
```

### 使用 CMake

假设应用目录包含 `app.cpp` 和 `nexio/` 子目录。父项目选择支持上述特性的编译器，Nexio 的子项目配置会沿用它。

```cmake
cmake_minimum_required(VERSION 3.21)
project(example LANGUAGES CXX)

add_subdirectory(nexio EXCLUDE_FROM_ALL)
add_executable(app app.cpp)
target_link_libraries(app PRIVATE nexio::nexio)
```

只有独立构建 Nexio 时才会创建示例、基准和测试目标。作为子目录引入时，父项目可以正常启用 CTest。

## 模块文档

| 我要做什么 | 入口 |
| --- | --- |
| 启动运行时、等待任务、收发消息、处理超时与取消 | [Async](docs/async.md) · `Runtime`、`Task`、`spawn`、`Notify`、`mpsc::channel`、`when_any` |
| 创建 IPv4 套接字、管理读写缓冲区 | [TCP](docs/tcp.md) · `Address`、`Socket`、`Buffer` |
| 编写 TCP Echo 服务、处理并发读写与连接上限 | [Net](docs/net.md) · `Stream`、`Server` |
| 注册路由、接收分块请求、发送文件和 SSE | [HTTP](docs/http.md) · `Request`、`Response`、`SseWriter` |
| 配置日志、处理错误码与文件描述符 | [Util](docs/util.md) · `Expected`、`UniqueFd`、`FieldMap` |
| 对比完整 HTTP 请求和固定响应的成本 | [性能测试](docs/benchmark.md) · `main_test`、`fixed_response_bench` |

可用 `#include <nexio/nexio.hpp>` 引入全部公开接口。调度器、工作窃取队列和事件循环的协作过程见 [运行时内部设计](docs/async.md#内部调度与事件机制)。

**信号处理**　`net::Server::serve()` 会为整个进程忽略 `SIGPIPE`，HTTP 服务继承这一行为。独立使用 `async::write`、`Stream` 或 `send_file` 时，应用需要自行决定如何处理 `SIGPIPE`。

## 运行测试

在仓库根目录执行以下命令，构建并依次运行全部回归测试。任一测试失败时会停止，网络测试需要本机回环接口。示例服务和基准程序需单独运行。

```bash
cmake --preset debug
cmake --build --preset debug --target check
```

## 性能表现

2026-12-28 使用 Nexio `148d841` 的 `main_test` 测试完整 HTTP/1.1 请求链路。服务端使用 8 个物理核，`wrk` 使用另外 12 个物理核，400 并发，每组预热 3 秒、计时 30 秒。下表各项均为三轮中位数。默认示例使用 4 个 Worker，测试副本使用 8 个。逐轮结果、测试配置和复测步骤见 [基准说明](docs/benchmark.md)。

| 框架 | 架构 / 并发模型 | 长连接 QPS（P99 / `VmHWM`） | 短连接 QPS（P99 / `VmHWM`） |
| --- | --- | --- | --- |
| **Nexio** | C++23 协程 (`epoll`) + 工作窃取 | **893,319** (`0.83 ms` / `8.3 MiB`) | 84,010 (`7.05 ms` / `17.5 MiB`) |
| **[Drogon](https://github.com/drogonframework/drogon)** v1.9.14 | C++20 (`trantor` `epoll` 回调) | 794,000 (`3.42 ms` / `14.7 MiB`) | 120,295 (`20.50 ms` / `3,982.6 MiB`) |
| **[Hical](https://github.com/Hical61/Hical)** v2.7.3 | C++20 协程 (Boost.Asio + `SO_REUSEPORT`) | 692,844 (`1.98 ms` / `13.0 MiB`) | **163,109** (`13.17 ms` / `13.8 MiB`) |
| **[Crow](https://github.com/CrowCpp/Crow)** | C++17 (Standalone Asio `epoll`) | 539,047 (`1.23 ms` / `6.8 MiB`) | 144,334¹ (`4.07 ms` / `6.6 MiB`) |
| **[Oat++](https://github.com/oatpp/oatpp)** v1.4.0 | C++17 Async API (`Executor(5,2,1)` `epoll`) | 448,145 (`1.42 ms` / `9.6 MiB`) | 47,146 (`19.51 ms` / `20.7 MiB`) |

¹ Crow 短连接三轮共记录 13,389,386 次读取错误，该组仅供参考。

Nexio 长连接三轮吞吐均居首位。短连接吞吐由 Hical 领先，Nexio 在无 `wrk` 错误的各组中 P99 最低。
