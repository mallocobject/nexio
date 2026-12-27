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

当前仓库会声明测试目标 `test`，与启用了 CTest 的父项目冲突。此时可在父项目中省略 `add_subdirectory` 和上面的链接行，保留 `add_executable`，直接指定头文件路径和语言标准。

```cmake
target_include_directories(app PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/nexio/include")
target_compile_features(app PRIVATE cxx_std_23)
```

## 模块文档

| 我要做什么 | 入口 |
| --- | --- |
| 启动运行时、等待任务、处理超时与取消 | [Async](docs/async.md) · `Runtime`、`Task`、`spawn`、`when_any` |
| 创建 IPv4 套接字、管理读写缓冲区 | [TCP](docs/tcp.md) · `Address`、`Socket`、`Buffer` |
| 编写 TCP Echo 服务、处理并发读写与连接上限 | [Net](docs/net.md) · `Stream`、`Server` |
| 注册路由、接收分块请求、发送文件和 SSE | [HTTP](docs/http.md) · `Request`、`Response`、`SseWriter` |
| 配置日志、处理错误码与文件描述符 | [Util](docs/util.md) · `Expected`、`UniqueFd`、`FieldMap` |
| 对比完整 HTTP 请求和固定响应的成本 | [性能测试](docs/benchmark.md) · `main_test`、`fixed_response_bench` |

可用 `#include <nexio/nexio.hpp>` 引入全部公开接口。调度器、工作窃取队列和事件循环的协作过程见 [运行时内部设计](docs/async.md#内部调度与事件机制)。

**信号处理**　`net::Server::serve()` 会为整个进程忽略 `SIGPIPE`，HTTP 服务继承这一行为。独立使用 `async::write`、`Stream` 或 `send_file` 时，应用需要自行决定如何处理 `SIGPIPE`。

## 运行测试

在 Bash 中直接运行测试程序。下面的命令会在任一程序失败时停止，`server_test` 和 `sse_test` 需要本地回环网络。

```bash
cmake --preset debug
tests=(runtime_test ready_queue_test cancel_test expected_await_test
       when_any_test server_test http_request_test http_server_test sse_test)
cmake --build --preset debug --target "${tests[@]}" && (
    for name in "${tests[@]}"; do
        "./build/debug/test/$name" || exit 1
    done
)
```

## 性能表现

以下是仓库记录的历史结果。服务端使用 8 个物理核，`wrk` 使用另外 12 个物理核，400 个并发连接，持续 30 秒。默认示例使用 4 个工作线程。硬件、编译参数、错误数与延迟分布见 [基准说明](docs/benchmark.md)。

| 框架 | 架构 / 并发模型 | 长连接 QPS（P99 / `VmHWM`） | 短连接 QPS（P99 / `VmHWM`） |
| --- | --- | --- | --- |
| **Nexio** | C++23 协程 (`epoll`) + 工作窃取 | **671,266** (`1.31ms` / **`7.7 MiB`**) | **104,830** (**`7.55ms`** / `16.3 MiB`) |
| **[Drogon](https://github.com/drogonframework/drogon)** v1.9.14 | C++20 (`trantor` `epoll` 回调) | **746,403** (`1.23ms` / `14.8 MiB`) | 90,884 (`20.63ms` / `3,049 MiB`¹) |
| **[Hical](https://github.com/Hical61/Hical)** v2.7.3 | C++20 协程 (Boost.Asio + `SO_REUSEPORT`) | 628,576 (`5.19ms` / `13.3 MiB`) | **128,592** (`17.39ms` / **`12.1 MiB`**) |
| **[Crow](https://github.com/CrowCpp/Crow)** v1.3.4 | C++17 (Standalone Asio `epoll`) | 453,045 (`1.38ms` / `6.8 MiB`) | `129,109`² (`4.52ms` / `6.5 MiB`) |
| **[Oat++](https://github.com/oatpp/oatpp)** v1.4.0 | C++17 Async API (`Executor(5,2,1)` `epoll`) | 373,138 (`1.65ms` / `11.0 MiB`) | 47,233 (`16.96ms` / `19.0 MiB`) |

¹ Drogon 短连接测试结束后，记录的常驻内存仍为 3,049 MiB。

² Crow 的短连接测试记录了 3,878,787 次读取错误，该项吞吐仅作参考。
