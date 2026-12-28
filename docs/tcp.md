# TCP 层

> 导航：[首页](../README.md) · [Async](./async.md) · **TCP** · [Net](./net.md) · [HTTP](./http.md) · [Util](./util.md) · [Benchmark](./benchmark.md)

`nexio::tcp` 是面向 Linux IPv4 的底层 TCP 封装与字节流缓冲区层，不依赖协程调度器，提供无异常错误码（`util::Expected`）的地址解析、非阻塞套接字操作与三段式零拷贝友好缓冲区，供 `nexio::net` 或底层网络编程直接使用。

- 头文件：`<nexio/tcp/address.hpp>`、`<nexio/tcp/socket.hpp>`、`<nexio/tcp/buffer.hpp>`

## 组件总览

| 组件 | 头文件 | 职责 |
| --- | --- | --- |
| `Address` | `tcp/address.hpp` | IPv4 地址与端口的 `constexpr` 值类型，支持严格解析、`sockaddr_in` 转换与 `std::format` 格式化。 |
| `Socket` | `tcp/socket.hpp` | 无状态静态套接字原语，封装非阻塞创建、选项设置、监听、连接、半关闭与地址查询。 |
| `Buffer` | `tcp/buffer.hpp` | 三段式连续字节缓冲，支持 `prepend` 预留头、`readv` 应急扩容、大端整数编解码与按需缩容。 |

---

## 核心组件与用法

### `Address`

`tcp::Address` 封装 IPv4 `sockaddr_in`（按网络字节序存储），提供无异常的构造与解析接口：

- **构造方式**：
  - `Address{}`：`constexpr` 默认构造 `0.0.0.0:0`。
  - `Address{port}`：表示回环地址 `127.0.0.1:port`（`loopback_only = true`）；显式传入 `Address{port, false}` 则表示所有本地 IPv4 地址 `0.0.0.0:port`。
  - `Address{octets, port}` / `Address{sockaddr_in}`：`constexpr` 按 4 字节数组或原生结构构造。
  - `Address::parse(ip, port)`：使用 `std::from_chars` 严格解析点分十进制 IPv4（拒绝空段、超 255、非法字符及多位数前导零如 `01.2.3.4`），失败返回 `util::Error::InvalidAddress`。
- **查询与格式化**：
  - `ip()` / `port()` / `octets()` / `to_formatted_string()` / `to_sockaddr_in()`。
  - 特化了 `std::formatter<nexio::tcp::Address>`，可直接用于 `std::format` 与 `LOG_*` 输出 `ip:port`。

### `Socket`

`tcp::Socket` 为全静态工具类，不持有 fd 所有权（通常配合 `util::UniqueFd` 使用），失败统一经 `util::from_errno(errno)` 返回 `util::Expected`：

- **创建与接入**：
  - `Socket::socket()`：创建 `AF_INET`、`SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC` 非阻塞套接字。
  - `Socket::accept(listen_fd, &peer)`：调用 `accept4(..., SOCK_NONBLOCK | SOCK_CLOEXEC)` 接受连接并可选返回对端 `Address`。
- **常用选项**：`set_non_blocking`、`set_reuse_addr`、`set_reuse_port`、`set_keep_alive`、`set_no_delay`（`TCP_NODELAY`）。
- **服务端与生命周期**：`bind`、`listen(fd, backlog = SOMAXCONN)`、`shutdown(fd, how = SHUT_WR)`、`close`、`get_socket_name`、`get_peer_name`。
- **非阻塞 `connect` 两步语义**：
  - `Socket::connect(fd, addr)` 在立即建连（返回 `0`）或后台建连（`EINPROGRESS`）时均返回成功；
  - 真正的建连结果需等待套接字可写（例如 `async::WriteAwaiter`，即 `async::FdAwaiter<async::FdEvent::Write>`）后调用 `Socket::check_socket_error(fd)` 读取 `SO_ERROR` 确认。

#### 创建并检查监听套接字

示例请求系统分配一个空闲端口，用 `get_socket_name` 读取实际地址。`create_listener` 把 fd 所有权交给调用方，程序退出时由 `UniqueFd` 关闭。

```cpp
#include <nexio/tcp/address.hpp>
#include <nexio/tcp/socket.hpp>
#include <nexio/util/unique_fd.hpp>
#include <cstdint>
#include <iostream>
#include <string_view>

using namespace nexio;

util::Expected<util::UniqueFd> create_listener(std::string_view ip,
                                               std::uint16_t port) {
    auto addr = tcp::Address::parse(ip, port);
    if (!addr) {
        return util::Unexpected{addr.error()};
    }
    auto raw = tcp::Socket::socket();
    if (!raw) {
        return util::Unexpected{raw.error()};
    }
    util::UniqueFd fd{*raw};
    if (auto r = tcp::Socket::set_reuse_addr(fd); !r) {
        return util::Unexpected{r.error()};
    }
    if (auto r = tcp::Socket::bind(fd, *addr); !r) {
        return util::Unexpected{r.error()};
    }
    if (auto r = tcp::Socket::listen(fd); !r) {
        return util::Unexpected{r.error()};
    }
    return fd;
}

int main() {
    auto fd = create_listener("127.0.0.1", 0);
    if (!fd) {
        std::cerr << fd.error().message() << '\n';
        return 1;
    }
    auto local = tcp::Socket::get_socket_name(*fd);
    if (!local) {
        std::cerr << local.error().message() << '\n';
        return 1;
    }
    std::cout << local->to_formatted_string() << '\n';
}
```

在仓库根目录保存为 `listener.cpp`，运行后可看到 `127.0.0.1` 和系统分配的端口号。

```bash
g++-14 -std=c++23 -pthread -Iinclude listener.cpp -o listener
./listener
```

### `Buffer`

`tcp::Buffer` 是仅可移动（支持移动构造、移动赋值与 `swap`）的连续字节流缓冲，采用经典三段式布局：

```
+-------------------+------------------+------------------+
|  prependable      |    readable      |    writable      |
|  [0, rptr_)       |  [rptr_, wptr_)  | [wptr_, cap)     |
+-------------------+------------------+------------------+
                    ▲                                     ▲
         初始 rptr_=wptr_=32                      初始 cap=1024
         (kPrependSize = 32)                  (kInitBufferSize = 1024)
```

- **核心常量**：`kPrependSize = 32`（头部预留区）、`kInitBufferSize = 1024`（初始容量）、`kShrinkThreshold = 16 KiB`（调用 `try_shrink()` 时的缩容阈值）。
- **读写与视图**：
  - 零拷贝视图：`readable()`（`std::span<const std::byte>`）、`peek()` / `peek_string()`、`writable()`。
  - 写入与回填：`append(...)`（空间不足时先尝试将可读区搬移回 `kPrependSize` 复用已读空间，仍不足再扩容）、`prepend(...)`（向前写入协议长度头等前缀）。
  - 消费：`retrieve(len)`（读空时自动将 `rptr_`/`wptr_` 归位到 `kPrependSize`）、`retrieve_string(len)`。
- **高效读取 `read_fd(int fd)`**：
  - 使用 `::readv` 将主缓冲可写区与 `thread_local` 64 KiB 应急缓冲合并为 2 段 `iovec`，尽量一次系统调用排空内核接收缓冲，避免为每条连接预分配大内存。
  - `EAGAIN` / `EWOULDBLOCK` 返回 `0`（表示当前无数据可读，需继续等待 epoll）；`::readv` 返回 `0` 时返回 `util::Error::BrokenPipe`（表示对端关闭 EOF）。
- **协议辅助**：
  - 大端整数读写：`append_integer<T>`、`prepend_integer<T>`、`peek_integer<T>`、`retrieve_integer<T>`（字节不足时返回 `Error::InsufficientData`）。
  - 行边界查找：`find_CRLF(offset)` 返回相对可读区起点的偏移量（而非裸指针），避免后续扩容导致悬空。
- **内存回收**：`try_shrink()` 供高频复用场景（如长连接每请求结束后）调用，仅当容量超过 `max(target, kShrinkThreshold)` 时才重建并缩容，避免峰值大包长期占用内存。

---

## 使用原则速查

1. **及时用 `UniqueFd` 托管 fd**：`Socket::socket()` 与 `Socket::accept()` 返回裸 `int`，请立即交由 `util::UniqueFd` 管理防止泄漏。
2. **不要跨写操作缓存 `Buffer` 视图，也不要复用已移走的源 `Buffer`**：`append` / `read_fd` / `shrink` 可能触发搬移或扩容，使此前的 `peek_string()` / `readable()` 视图失效；被移动后的 `Buffer` 内部存储已清空，仅可析构或重新移动赋值。
3. **非阻塞 `connect` 必须配 `check_socket_error`**：`Socket::connect()` 返回成功只代表发起成功，可写就绪后必须检查 `SO_ERROR`。

## 相关文档

- [async.md](./async.md)：核心异步协程运行时与 I/O 等待原语。
- [net.md](./net.md)：基于 `tcp` 与 `async` 构建的异步 `Stream` 与 `Server`。
- [http.md](./http.md)：基于 `net` 构建的 HTTP/1.1 与 SSE 服务端扩展。
- [util.md](./util.md)：Util 基础层 `Expected`/`Error`、`UniqueFd`、字节序工具与异步日志说明。
- [benchmark.md](./benchmark.md)：HTTP/1.1 端到端压测结果与复测步骤。
