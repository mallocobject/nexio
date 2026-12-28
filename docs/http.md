# HTTP 层

> 导航：[首页](../README.md) · [Async](./async.md) · [TCP](./tcp.md) · [Net](./net.md) · **HTTP** · [Util](./util.md) · [Benchmark](./benchmark.md)

`nexio::http` 是构建在 `nexio::net` 与 `nexio::async` 之上的 HTTP/1.1 服务端层，提供链式单例 `http::Server`、增量状态机解析器、基数树路由、普通/文件响应以及基于 `Transfer-Encoding: chunked` 的流式 SSE 推送。

## 路由、回显和文件下载

在仓库根目录将下面的程序保存为 `http.cpp`。程序监听 `127.0.0.1:8082`，与 [README 的 SSE 示例](../test/bench.cpp) 使用不同端口。

```cpp
#include <nexio/async/runtime.hpp>
#include <nexio/http/server.hpp>
#include <format>
#include <iostream>

using namespace nexio;
using Reply = async::Task<util::Expected<http::Response>>;

Reply user(const http::Request &req) {
    auto id = req.path("id").value_or("unknown");
    auto lang = req.query("lang").value_or("zh");
    co_return http::Response{}
        .with_status(200)
        .content_type("text/plain; charset=utf-8")
        .with_body(std::format("id={} lang={}\n", id, lang));
}

Reply echo(const http::Request &req) {
    co_return http::Response{}
        .with_status(200)
        .content_type("application/octet-stream")
        .with_body(req.body);
}

Reply readme(const http::Request &) {
    co_return http::Response{}.with_file("README.md");
}

async::Task<util::Expected<>> gateway_main() {
    auto &server = http::Server::server();
    server.get("/users/:id", user)
        .post("/echo", echo)
        .get("/readme", readme)
        .listen(8082);
    co_return co_await server.serve();
}

int main() {
    auto result = async::Runtime::instance().run(gateway_main(), 4);
    if (!result) {
        std::cerr << result.error().message() << '\n';
        return 1;
    }
    return 0;
}
```

```bash
g++-14 -std=c++23 -pthread -Iinclude http.cpp -o http
./http
```

另开一个终端，在仓库根目录运行下列命令。前两条分别返回 `id=42 lang=en` 和 `Hello`，最后一条逐字节比较下载结果和本地文件，内容相同时没有输出。

```bash
curl -fsS 'http://127.0.0.1:8082/users/42?lang=en'
curl -fsS --http1.1 -H 'Transfer-Encoding: chunked' -H 'Expect:' \
  --data-binary 'Hello' http://127.0.0.1:8082/echo
curl -fsS http://127.0.0.1:8082/readme | cmp - README.md
```

`with_file` 相对进程的工作目录打开文件。示例使用固定路径，动态选择文件时应将外部参数映射到允许提供的文件。路由匹配只处理 URL 路径，无法限制文件系统中的符号链接。

- 服务端入口：`<nexio/http/server.hpp>`（已包含请求、响应、SSE、路由与发送组件）
- 独立使用头：`<nexio/http/request.hpp>`、`<nexio/http/response.hpp>`、`<nexio/http/sse.hpp>`

## 组件总览

| 分层 | 组件 | 头文件 | 职责 |
| --- | --- | --- | --- |
| 公开入口 | `Server` | `http/server.hpp` | 进程级 HTTP 服务端单例，继承 `net::Server`，提供 `get` / `post` 路由与连接主循环。 |
| 公开类型 | `Request` | `http/request.hpp` | 保存解析后的请求行、规范化请求头、查询参数、路径参数、`body` 与 `keep_alive` 状态。 |
| 公开类型 | `Response` | `http/response.hpp` | 链式响应构造器，支持普通内存体（`Body`）、零拷贝静态文件（`File`）与流式响应（`Stream`）。 |
| 公开类型 | `SseWriter` | `http/sse.hpp` | HTTP/1.1 chunked 流式写入器，封装 SSE 事件/注释编码、终止块与客户端断连监听。 |
| 内部解析 | `detail::Parser` | `http/parser.hpp` | 增量解析请求行、请求头和固定长度或分块的正文，收齐后再派发。 |
| 内部路由 | `detail::Router` / `detail::RadixTree` | `http/router.hpp`、`http/radix_tree.hpp` | 按方法分表的压缩前缀基数树路由，支持静态段、`:param` 参数与末尾 `*` 通配符。 |
| 内部发送 | `detail::Sender` | `http/sender.hpp` | 统一驱动 `Body`（`writev`）、`File`（`sendfile`）与 `Stream`（`SseWriter`）写出。 |

---

## 核心组件与用法

### `Server`

`http::Server` 通过 `http::Server::server()` 获取进程级单例（不可默认构造、不可拷贝、不可移动）。将 [`server.serve()`](./net.md#在已有运行时中启动服务) 直接交给 `Runtime::run`，或在入口协程中等待它。工作线程数由 `Runtime::run` 的第二个参数指定，默认为 1。

- **路由注册**：当前仅提供 `get(pattern, handler)` 与 `post(pattern, handler)`。
  - `handler` 签名为 `async::Task<util::Expected<http::Response>>(const http::Request &)`。
  - 同方法、同路径重复注册允许覆盖；非法路由、参数名冲突或空 `handler` 会记录到 `sticky_error_`（仅保留首个错误，后续链式调用自动跳过）并由 `serve()` 返回 `Error::InvalidRoute`。
- **网络与运行配置**（继承自 `net::Server`）：
  - `listen(port)` / `listen(ip, port)` / `listen(tcp::Address)`：配置监听地址（**`listen(port)` 默认绑定回环 `127.0.0.1:port`**，跨机访问请用 `listen("0.0.0.0", port)`；地址解析失败由 `serve()` 返回 `Error::InvalidAddress`）。
  - `timeout(duration)`：限制每次 `stream.read()` 的等待时间，包括读取部分请求后等待剩余字节的时间。超时后尝试发送 `408` 并关闭连接。该设置不限制整个上传过程、处理函数执行或响应写入的总时长。
  - `set_max_num_connections(n)` / `on_accept(cb)`：限制并发连接数与接入钩子。
- **连接生命周期与管道化（Pipelining）**：
  - 按 `req.keep_alive` 复用连接（HTTP/1.1 默认保活，携带 `Connection: close` 时关闭；HTTP/1.0 仅在显式携带 `Connection: keep-alive` 时保活）；单次读取到 `read_buf` 的连续多条请求会循环增量解析并按序派发。
  - 解析失败返回 `400 Bad Request` 并关闭；路由处理返回错误码返回 `500 Internal Server Error` 并关闭；未命中路由返回 `404 Not Found`。

### `Request` 与路由匹配

`Request` 支持 `noexcept` 移动，常用查询接口如下：

- `req.header(key)`：请求头名称在解析期统一转为小写，**查询时必须传小写键名**（如 `"content-type"`、`"authorization"`），值保留原始大小写。
- `req.has_header_token(key, token)`：按逗号分隔、忽略大小写检查选项列表（用于 `Connection` 等多值头）。
- `req.query(key)` 和 `req.path(key)` 分别查询 URL 参数与路由参数，保留大小写。`?debug` 的值为空字符串，缺少该参数时返回 `std::nullopt`。解析器不做百分号解码。三个查询接口返回的视图都借用当前请求的存储。
- `req.method` / `req.url_path` / `req.version` / `req.body` / `req.keep_alive`：直接访问解析结果。
- 对于 HTTP/1.1 的 `Transfer-Encoding: chunked` 请求，解析器按块读取数据，收到零长度块和尾部字段区的结束空行后才调用 Handler。`req.body` 保存拼接后的完整正文，原始请求头仍可通过 `req.header()` 查询。块扩展和尾部字段（Trailer）经校验后丢弃，不会覆盖请求头。

例如，客户端发送的分块正文为 `5\r\nHello\r\n6\r\n World\r\n0\r\n\r\n`，`/echo` 的处理函数只会调用一次，得到 11 字节的 `Hello World`。块边界与 TCP 读取边界可以不同。应用需要边收边处理大文件时，可直接使用 [net::Stream](./net.md) 自行处理协议。当前 HTTP 接口没有逐块读取方法。

**路由规则（`Router` / `RadixTree`）**

- 匹配前 `Router::dispatch` 会先就地归一化 `req.url_path`（折叠重复 `/`、`.` 与 `..`，去除非根路径尾随 `/`；如 `/public/../admin` 归一为 `/admin`，`/public/../../etc/passwd` 归一为 `/etc/passwd`，无法向上越过根 `/`）。
- 支持静态段、单段命名参数 `:name`、末尾通配符 `*`（`*` 仅用于匹配剩余路径，不写入 `path_params`）。
- 匹配优先级：**静态匹配 > `:param` > `*`**；静态分支失败时会自动回溯尝试参数与通配符分支。
- 约束：不允许裸 `:`、不允许 `*` 出现在非末尾段（如 `/files/*/tail`），同一位置不允许注册不同参数名（如 `/users/:id` 与 `/users/:name` 冲突）。

### `Response`

`Response` 采用 C++23 `deducing this` 实现左值/右值通用的链式构造，且满足 `std::is_nothrow_move_constructible_v` 与 `std::is_nothrow_move_assignable_v`：

- `with_status(code)`：设置状态码并映射对应的静态 `std::string_view` 状态描述（默认 `404`）。
- `with_header(key, value)` 和 `content_type(type)` 设置响应头。建议统一使用小写字段名。`content-length`、`transfer-encoding` 由框架生成，避免手动设置。
- `keep_alive(on)` 可以设置 `Response` 的 `connection` 头。当前 `http::Server` 在发送前会用 `req.keep_alive` 覆盖此设置，处理函数中的 `keep_alive(false)` 无法单独强制关闭连接。
- `with_body(entity)` 复制正文，发送时优先用 `writev` 写出响应头和正文。对 `1xx`、`204` 和 `304`，序列化会省略 `Content-Length`，发送器仍会写出传入的正文。这些状态应使用空响应，避免附带正文或流。
- `with_file(filepath)` 按扩展名推断 MIME 类型。成功打开普通文件后，发送器设为 `200` 并调用 `sendfile`。打开失败时根据原因返回 `404`、`403`、`503` 或 `500`。
- `with_stream(handler)` 和 `with_sse(handler)` 使用分块响应。前者保留原状态码和内容类型，通常需要显式设置 `with_status(200)` 和 `content_type(...)`。后者自动设置 SSE 响应头。
- 切换模式会清除上一个模式的正文、文件路径或回调，已有的自定义响应头会保留。`clear()` 清除响应头并恢复默认的 `404` 状态。

---

## 流式响应与 SSE（`SseWriter`）

### 两阶段执行模型

`Response::with_sse(handler)` 与 `Response::with_stream(handler)` 接收签名为 `async::Task<util::Expected<>>(http::SseWriter &)` 的可调用对象（存入 `std::move_only_function`）：

1. **路由决策阶段**：在 `get` / `post` 回调中先完成参数校验、鉴权等逻辑。校验失败可直接 `co_return Response{}.with_status(400)...` 返回普通响应；校验通过再返回 `Response{}.with_sse(...)`。此时流式回调**尚未执行**。
2. **流式推送阶段**：`Sender::send` 先写出响应头，再构造 `SseWriter` 调用流式回调：
   - `with_sse` 会自动设置 `200 OK`、`content-type: text/event-stream; charset=utf-8`、`cache-control: no-cache`、`x-accel-buffering: no`。
   - `with_stream` 仅切换为 chunked 流模式，适合自定义状态码与 `content-type` 的通用流式场景。

### `SseWriter` 接口与协议行为

| 方法 | 说明 |
| --- | --- |
| `write_chunk(payload)` | 写出单个原始 HTTP/1.1 chunk（`<hex>\r\n<payload>\r\n`），长度行、正文和结尾通过 `write_many` 分段发送；空 `payload` 直接忽略，不会提前发出终止块。 |
| `send_data(data)` | 发送 `data:` 事件；单行无 `\r`/`\n` 时优先用 `writev`，避免拼接临时字符串；含 `\r\n` / `\n` / `\r` 时自动逐行拆分为多行 `data:` 并以空行 `\n\n` 结尾。 |
| `send_event(event, data, id = {}, retry_ms = nullopt)` | 发送完整 SSE 事件（按需附带 `event:`、`id:`、`retry:` 与多行 `data:`）。若 `event` 含换行或 `id` 含换行/`'\0'`，直接返回 `Error::InvalidOperation` 且不写入字节。 |
| `send_comment(comment = "ping")` | 发送 SSE 注释帧（`: <comment>\n\n`），单行可直接分段写出，常用于长连接心跳。 |
| `wait_disconnect()` | 利用 `net::Stream` 独立的 `read_fd` 监听对端断开，可与推流逻辑放入 `when_any` 并发等待。对端关闭或连接出错时标记 `disconnected()` 并返回成功；被 `when_any` 取消时透传 `Error::Cancelled`。 |
| `finish()` | 幂等写出 chunked 终止块 `0\r\n\r\n`（若已观测到对端断开则跳过）。`finish()` 之后再调用写入方法返回 `Error::InvalidOperation`。 |

### 连接收尾与错误处理语义

- **正常结束**：流式回调 `co_return {};` 后，`Sender::send` 自动调用 `writer.finish()` 补发 `0\r\n\r\n`；若客户端允许保活，且没有检测到断连或丢弃额外的输入字节，连接可继续处理下一条请求。
- **客户端中途断开**：通过 `wait_disconnect()` 感知断开后回调 `co_return {};`，`Sender::send` 跳过写入 `0\r\n\r\n` 并通知 `http::Server` 关闭连接。
- **中途发生错误**：回调通过 `co_awaits` 短路或返回 `util::Unexpected{ec}` 时，`Sender::send` 向上透传错误且**故意不发 `0\r\n\r\n`**，随后关闭连接，便于客户端和代理区分“流正常结束”与“流异常截断”。

### SSE 示例与断连取消

[可运行的 SSE 示例](../test/bench.cpp) 注册了 `POST /v1/chat`。启动命令和 curl 输出见 [快速开始](../README.md#快速开始)。示例把请求正文当作文本回显，不解析 JSON，也不调用模型。

下面的独立程序演示如何发送带名称和 ID 的事件。在仓库根目录保存为 `sse.cpp`，使用端口 `8083`。

```cpp
#include <nexio/async/runtime.hpp>
#include <nexio/async/sleep.hpp>
#include <nexio/async/when_any.hpp>
#include <nexio/http/server.hpp>
#include <chrono>

using namespace nexio;
using namespace std::chrono_literals;
using StreamTask = async::Task<util::Expected<>>;

async::Task<util::Expected<http::Response>> chat(const http::Request &req) {
    if (req.body.empty()) {
        co_return http::Response{}.with_status(400).with_body("empty prompt");
    }
    co_return http::Response{}.with_sse(
        [prompt = req.body](http::SseWriter &writer) -> StreamTask {
            co_awaits writer.send_comment("ready");
            auto winner = co_awaits async::when_any(
                async::sleep_for(80ms), writer.wait_disconnect());
            if (winner.index() == 1) {
                co_return {};
            }
            co_awaits writer.send_event("message", prompt, "1");
            co_awaits writer.send_data("[DONE]");
            co_return {};
        });
}

int main() {
    auto &server = http::Server::server();
    server.post("/v1/chat", chat).listen(8083);
    auto result = async::Runtime::instance().run(server.serve(), 2);
    return result ? 0 : 1;
}
```

```bash
g++-14 -std=c++23 -pthread -Iinclude sse.cpp -o sse
./sse
```

在另一个终端运行 `curl -sS -N --data-binary 'Hello' http://127.0.0.1:8083/v1/chat`。第一条事件包含 `event: message`、`id: 1` 和 `data: Hello`，最后一条是 `data: [DONE]`。

`when_any` 的第 0 个分支模拟等待数据，第 1 个分支监听断连。`co_awaits` 会传播取消和错误。断连分支正常完成时，回调提前结束。若替换为实际计算，该任务也需要响应停止令牌。

`wait_disconnect()` 占用读方向，会丢弃等待期间新读入的字节并标记连接不再复用。使用该方法时，客户端应等待当前响应结束再发送下一条请求。每个连接同时最多运行一个读操作和一个写操作。`disconnected()` 使用原子标志，`finished()` 和 `should_close()` 应在对应分支结束后查询。

---

## 解析限制与协议边界

`detail::Parser` 内置了字段长度与数量上限（超限返回 `400 Bad Request`）：

| 常量 | 上限 |
| --- | --- |
| `kMaxMethodLen` / `kMaxVersionLen` | `16` 字节 |
| `kMaxUrlPathLen` / `kMaxQueryKeyLen` | `1024` 字节 |
| `kMaxQueryValueLen` / `kMaxHeaderValueLen` | `4096` 字节 |
| `kMaxHeaderKeyLen` | `256` 字节 |
| `kMaxHeaderCount` | `100` 个 |
| `kMaxBodyLen` | `10 MiB`，分块请求按解码后正文累计 |
| `kMaxChunkLineLen` | 每个块的长度行含扩展最多 `1024` 字节，不含 CRLF |
| `kMaxChunkExtensionsLen` | 每个请求的块扩展合计 `16 KiB` |
| `kMaxTrailerLen` | 尾部字段行合计 `16 KiB`，含各行 CRLF，最多 `100` 行 |

当前已知协议边界：

1. **路由方法**：`http::Server` 仅提供 `get` / `post`；若浏览器前端跨域调用 `POST` SSE 触发 `OPTIONS` 预检，需同源访问或前置反向代理（如 Nginx/Caddy）处理。
2. **请求体编码**：支持 `Content-Length` 或 HTTP/1.1 单一 `chunked` 传输编码。两种头同时出现、任一重复、编码链、非法分块或超出上限时，服务端返回 `400` 并关闭连接。
3. **`Expect: 100-continue`**：解析器目前不回发 `100 Continue`；使用 `curl` 上传时可加 `-H "Expect:"` 避免等待临时响应。
4. **TLS / HTTPS**：框架仅处理明文 HTTP/1.1；公网 HTTPS 场景由前置代理终结 TLS，并配合 `proxy_buffering off` 与 `x-accel-buffering: no` 保证 SSE 实时刷出。

---

## 使用原则速查

1. **流式回调按值捕获所需状态**：`with_sse` / `with_stream` 回调在外层路由协程结束后执行，将所需请求字段拷贝或移动到闭包中，不要按引用捕获外层局部变量。
2. **不要手动设置 `content-length` 或 `transfer-encoding`**：交由 `Response::to_head_string()` 自动维护，避免产生非法或冲突的 HTTP 报文头。
3. **同一连接不要并发调用多次 `wait_disconnect()`**：它依赖 `stream.read_fd` 注册 epoll 读等待，需遵循 [async.md](./async.md) 中“同一 fd 同一时刻仅挂一个等待”的约束；在循环中配合 `when_any` 逐轮调用是安全的（`when_any` 会等上一轮分支取消并清理后才恢复父协程）。
4. **查询请求头统一使用小写键名**：例如 `req.header("content-type")`，传入大写键名会查询不到。

## 相关文档

- [async.md](./async.md)：Async 层协程、调度器、`co_awaits` 与取消机制说明。
- [tcp.md](./tcp.md)：TCP 层 `Address`、`Socket` 与 `Buffer` 说明。
- [net.md](./net.md)：Net 层双 fd 异步 `Stream` 与 `Server` 基类说明。
- [util.md](./util.md)：Util 基础层异步日志、`Expected`/`Error` 与 `FieldMap` 说明。
- [benchmark.md](./benchmark.md)：HTTP/1.1 端到端压测结果与复测步骤。
