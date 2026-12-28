# Net 层

> 导航：[首页](../README.md) · [Async](./async.md) · [TCP](./tcp.md) · **Net** · [HTTP](./http.md) · [Util](./util.md) · [Benchmark](./benchmark.md)

`nexio::net` 构建在 `nexio::async` 与 `nexio::tcp` 之上，将底层非阻塞套接字与 `epoll` 等待封装为面向协程的异步字节流（`Stream`）与通用多线程服务端基类（`Server`）。`nexio::http::Server` 即直接继承自 `nexio::net::Server`。

- 头文件：`<nexio/net/stream.hpp>`、`<nexio/net/server.hpp>`

## 组件总览

| 组件 | 头文件 | 职责 |
| --- | --- | --- |
| `Stream` | `net/stream.hpp` | 双 fd 读写分离的非阻塞异步字节流，提供 `read` / `write` / `write_many` / `send_file` / `shutdown`。 |
| `Server` | `net/server.hpp` | 通用多线程 TCP 服务端基类，负责监听接入、连接限流、`EMFILE` 恢复、协程派发与异常隔离。 |

---

## 核心组件与用法

### `Stream`

`net::Stream` 仅可移动构造（不可拷贝、不可移动赋值），要求传入的文件描述符已设置为非阻塞模式：

#### 1. 双 fd 读写分离设计

- `Stream::create(util::UniqueFd &&fd)` 通过 `::fcntl(fd, F_DUPFD_CLOEXEC, 0)` 复制出独立的 `write_fd`，与 `read_fd` 指向同一内核 socket 文件描述项，但拥有各自独立的 `async::ReadAwaiter` 与 `async::WriteAwaiter`（`FdAwaiter<FdEvent::Read / Write>`）。
- 这一设计直接满足 [async.md](./async.md) 中“同一 fd 同时仅允许一个未决 epoll 等待”的约束，使连接能够**一边向 `write_fd` 持续写数据，一边在 `read_fd` 上监听对端消息或断连**（例如 SSE 流式推送中的 `wait_disconnect()`）。
- 单 fd 重载返回 `util::Expected<Stream>`，复制失败时原 `UniqueFd` 仍归调用方所有。双 fd 重载 `Stream::create(std::move(reader), std::move(writer))` 直接返回 `Stream`，接管两个互不相同的有效 fd。

#### 2. 异步读写与零拷贝发送

- **`read()`**：返回 `async::Task<util::Expected<std::size_t>>`。
  - 先尝试调用 `read_buf.read_fd(read_fd)` 直接读取；若内核缓冲暂无数据（`EAGAIN`）则挂起 `read_awaiter_` 等待可读。
  - 对端有序关闭时（`Buffer::read_fd` 返回 `BrokenPipe`）统一转换为返回 `0`（EOF）；收到的数据存放在公开成员 `stream.read_buf` 中供上层消费。
- **`write(std::string_view data)`**：返回 `async::Task<util::Expected<>>`。
  - 若 `write_buf` 为空，优先循环直写 `write_fd`（绕过缓冲拷贝）；若一次发完则零缓冲直接返回。
  - 若遇 `EAGAIN` / `EWOULDBLOCK` 或 `write_buf` 已有积压，则将剩余数据追加到 `write_buf` 并调用内部 `flush()` 挂起 `write_awaiter_` 直至全部写完。
- **`write_many(std::span<const std::string_view> parts)`**：
  - 当 `write_buf` 为空且分段数 `<= 8`（`kMaxIov`）时，直接调用 `::writev` 聚集写；若一次发完就无需拼接或暂存数据，未发完的剩余尾部再落入 `write_buf` 并 `flush()`。
  - 适用于 HTTP 响应头 + 正文、SSE 长度头 + 载荷等分段发送场景。
- **`send_file(util::UniqueFd file, std::size_t size)`**：
  - 接管文件 fd，先排空 `write_buf`，随后以 Linux 单次上限 `0x7ffff000` 循环调用 `::sendfile` 零拷贝传输；遇 `EAGAIN` 挂起 `write_awaiter_`，文件长度不足时返回 `Error::InsufficientData`。
- **`shutdown()`**：
  - 先 `flush()` 排空写缓冲，再对 `write_fd` 执行 `SHUT_WR` 半关闭并释放 `write_fd`（保留 `read_fd` 继续读取对端剩余数据）。

#### 3. 生命周期与信号

- `write`、`write_many` 接受借用的视图。任务是惰性的，底层字符串和分段数组在写操作返回之前必须有效。对 `read_buf.peek_string()` 也应先完成写入，再消费或修改缓冲区。
- `write`、`write_many`、`send_file` 和 `shutdown` 共用写方向，应串行调用。读方向可以同时有一个 `read`。
- `net::Server::serve()` 在监听成功后为整个进程忽略 `SIGPIPE`，返回时不会恢复原处理方式。独立使用 `Stream` 时，应用负责信号策略。写入已断开的连接可能触发 `SIGPIPE`，忽略该信号后仍须处理写入错误。详见 [异步 I/O](./async.md)。

### `Server`

`net::Server` 在链式配置与连接处理热路径上采用 C++23 `deducing this`（显式对象形参）静态分派：链式方法自动返回派生类引用，连接协程直接静态调用派生类的 `handle_client(net::Stream &stream)` 而无虚函数分派开销。派生类只需声明 `friend class net::Server;` 并实现私有的 `handle_client`，也可以将处理函数公开。

#### 1. 链式配置与延迟错误通道

| 配置接口 | 说明 |
| --- | --- |
| `listen(port)` / `listen(ip, port)` / `listen(Address)` | 配置监听地址（仅记录配置，启动监听时绑定 socket；**单参 `listen(port)` 默认绑定回环 `127.0.0.1:port`**，对外监听请传 `listen("0.0.0.0", port)`；端口传 `0` 时自动回写系统分配端口；地址非法记入 `sticky_error_`）。 |
| `timeout(duration)` | 配置连接超时时间（默认 `NO_TIMEOUT`，供派生类在 `handle_client` 中按需使用 `has_timeout()` 与 `timeout_`）。 |
| `set_max_num_connections(n)` | 启用基于 `std::counting_semaphore` 的并发连接数上限（`n < 0` 忽略，`n == 0` 拒绝全部接入，超出信号量上限记入 `sticky_error_`）；超限时静默关闭新连接。 |
| `on_accept(cb)` | 注册接入回调 `void(int fd, const tcp::Address &peer)`（随监听协程迁移，fd 仅供借用）。 |
| `serve()` | 返回 `async::Task<util::Expected<>>`。任务执行时校验配置、绑定端口并开始接收连接，复用当前运行时。 |

- 所有链式配置方法在遇到首个错误后将其保存在 `sticky_error_`，后续配置调用自动跳过，最终由 `serve()` 返回该错误码；派生类可通过 `has_config_error()` 与 `record_config_error(ec)` 复用同一延迟错误机制。

#### 2. 接入循环、负载均衡与故障防护

- **接入与分派**　每次监听 fd 可读时，`server_loop` 循环调用 `Socket::accept` 排空接入队列，并检查停止令牌。新连接设置 `TCP_NODELAY` 后通过 `async::spawn` 投递，和监听协程共享停止令牌，可由任意 Worker 执行。
- **并发槽位与连接回收**：每个连接以 RAII 结构 `Connection{Slot, Stream}` 托管，协程退出时自动关闭 `read_fd`/`write_fd` 并归还信号量槽位。
- **`EMFILE` 预留 fd 恢复（`AcceptReserve`）**：监听协程预留 2 个 `/dev/null` fd（匹配每连接双 fd 需求）。当 `accept` 因进程 fd 耗尽返回 `Error::ResourceExhausted` 时，临时释放预留 fd、接收并立即关闭一个排队连接（防止 `epoll` 持续触发忙等），随后重新补齐预留 fd 并退避 `100ms`。
- **异常隔离**：`serve_client` 将连接处理异常和错误记录为 `WARN`。`Error::Cancelled` 属于正常取消，不记录警告。

#### 3. TCP Echo 示例

在仓库根目录保存为 `echo.cpp`。这个服务逐次回显读到的字节，TCP 的一次读取可能包含多个发送片段。

```cpp
#include <nexio/async/runtime.hpp>
#include <nexio/net/server.hpp>
#include <nexio/net/stream.hpp>
#include <nexio/util/logger.hpp>
#include <cstddef>

using namespace nexio;

class EchoServer : public net::Server {
    friend class net::Server;

    async::Task<util::Expected<>> handle_client(net::Stream &stream) {
        while (true) {
            const std::size_t n = co_awaits stream.read();
            if (n == 0) {
                co_return {}; // 对端有序关闭
            }
            const auto data = stream.read_buf.peek_string();
            co_awaits stream.write(data);
            stream.read_buf.retrieve(data.size());
        }
    }
};

int main() {
    EchoServer server;
    server.listen(9000);
    auto exp = async::Runtime::instance().run(server.serve(), 4);
    if (!exp) {
        util::LOG_ERROR("echo server exited: {}", exp.error().message());
        return 1;
    }
    return 0;
}
```

```bash
g++-14 -std=c++23 -pthread -Iinclude echo.cpp -o echo
./echo
```

另开终端运行下面的 Python 3 客户端。它发送一行文本后关闭写方向，继续读取回显。成功时打印 `hello`。

```python
import socket

with socket.create_connection(("127.0.0.1", 9000), timeout=3) as client:
    client.sendall(b"hello\n")
    client.shutdown(socket.SHUT_WR)
    with client.makefile("rb") as reply:
        assert reply.read() == b"hello\n"
    print("hello")
```

### 在已有运行时中启动服务

`serve()` 可以和定时器或其他长期任务一起交给 `when_any`。下面的 HTTP 服务会在 30 秒后停止。若绑定失败，错误会通过 `co_awaits` 传给 `Runtime::run`，定时器也随之取消。

```cpp
#include <nexio/async/runtime.hpp>
#include <nexio/async/sleep.hpp>
#include <nexio/async/when_any.hpp>
#include <nexio/http/server.hpp>
#include <chrono>

using namespace nexio;
using namespace std::chrono_literals;

async::Task<util::Expected<http::Response>> ping(const http::Request &) {
    co_return http::Response{}.with_status(200).with_body("pong");
}

async::Task<util::Expected<>> gateway_main() {
    auto &server = http::Server::server().get("/ping", ping).listen(8084);
    co_awaits async::when_any(server.serve(), async::sleep_for(30s));
    co_return {};
}

int main() {
    return async::Runtime::instance().run(gateway_main(), 4) ? 0 : 1;
}
```

- `serve()` 是惰性任务，构造任务时不占用端口。线程数由外层 `Runtime::run` 设置。同一实例并发执行两次 `serve()` 时，后一次返回 `Error::AlreadyStarted`。
- **对象生命周期**　`serve()` 退出时关闭监听 fd，不等待已派发的连接任务。连接任务仍会访问 Server 和路由。自定义 TCP 服务应在 `Runtime::run` 外创建 Server，保持对象和回调引用的数据有效，直到 `run` 返回。HTTP 单例已满足这一对象寿命要求。运行期间不要修改配置或路由。
- `when_any` 只要有一个分支完成就会取消其余分支。若只需运行服务，可以直接 `co_return co_await server.serve();`。

---

## 使用原则速查

1. **同一方向不要并发调用两次异步操作**：虽然 `Stream` 支持 `read()` 与 `write()` 并发（独立 fd），但仍不可同时对同一 `Stream` 挂起两个 `read()` 或两个 `write()`。
2. **注意双 fd 对进程 `ulimit -n` 的影响**：每条连接消耗 2 个 fd，规划高并发连接上限时进程 fd 限额需至少为 `2 × 最大连接数 + 余量`。
3. **统一运行入口**　`Runtime::run` 负责设置工作线程数并驱动入口任务。同一进程中不能并发或嵌套调用 `run`。
4. **`on_accept` 回调勿依赖固定线程**：监听协程可在多 Worker 间迁移，`on_accept` 需保持线程安全且不要接管或关闭传入的 fd。

## 相关文档

- [async.md](./async.md)：核心异步协程运行时、调度器与取消机制。
- [tcp.md](./tcp.md)：底层 `Address`、`Socket` 与 `Buffer` 说明。
- [http.md](./http.md)：基于 `net::Server` 构建的 HTTP/1.1 与 SSE 扩展层。
- [util.md](./util.md)：Util 基础层 `UniqueFd`、`Expected`/`Error` 与异步日志说明。
- [benchmark.md](./benchmark.md)：HTTP/1.1 端到端压测结果与复测步骤。
