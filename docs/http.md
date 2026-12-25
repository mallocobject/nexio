# HTTP 层

> 导航：[首页](../README.md) · [Async](./async.md) · [TCP](./tcp.md) · [Net](./net.md) · **HTTP** · [Util](./util.md) · [Benchmark](./benchmark.md)

`nexio::http` 是构建在 `nexio::net` 与 `nexio::async` 之上的 HTTP/1.1 服务端层，提供链式单例 `http::Server`、增量状态机解析器、基数树路由、普通/文件响应以及基于 `Transfer-Encoding: chunked` 的流式 SSE 推送。

```cpp
#include <nexio/http/server.hpp>

using namespace nexio;

int main() {
    auto exp = http::Server::server()
                   .get("/",
                        [](const http::Request &)
                            -> async::Task<util::Expected<http::Response>> {
                            co_return http::Response{}
                                .with_status(200)
                                .content_type("text/plain; charset=utf-8")
                                .with_body("Hello, World!");
                        })
                   .listen(8081)
                   .loop(4)
                   .start();
    return exp ? 0 : 1;
}
```

- 服务端入口：`<nexio/http/server.hpp>`（已包含请求、响应、SSE、路由与发送组件）
- 独立使用头：`<nexio/http/request.hpp>`、`<nexio/http/response.hpp>`、`<nexio/http/sse.hpp>`

## 组件总览

| 分层 | 组件 | 头文件 | 职责 |
| --- | --- | --- | --- |
| 公开入口 | `Server` | `http/server.hpp` | 进程级 HTTP 服务端单例，继承 `net::Server`，提供 `get` / `post` 路由与连接主循环。 |
| 公开类型 | `Request` | `http/request.hpp` | 保存解析后的请求行、规范化请求头、查询参数、路径参数、`body` 与 `keep_alive` 状态。 |
| 公开类型 | `Response` | `http/response.hpp` | 链式响应构造器，支持普通内存体（`Body`）、零拷贝静态文件（`File`）与流式响应（`Stream`）。 |
| 公开类型 | `SseWriter` | `http/sse.hpp` | HTTP/1.1 chunked 流式写入器，封装 SSE 事件/注释编码、终止块与客户端断连监听。 |
| 内部解析 | `detail::Parser` | `http/parser.hpp` | 流式 HTTP/1.1 请求状态机，支持分片喂入与长度上限保护。 |
| 内部路由 | `detail::Router` / `detail::RadixTree` | `http/router.hpp`、`http/radix_tree.hpp` | 按方法分表的压缩前缀基数树路由，支持静态段、`:param` 参数与末尾 `*` 通配符。 |
| 内部发送 | `detail::Sender` | `http/sender.hpp` | 统一驱动 `Body`（`writev`）、`File`（`sendfile`）与 `Stream`（`SseWriter`）写出。 |

---

## 核心组件与用法

### `Server`

`http::Server` 通过 `http::Server::server()` 获取进程级单例（不可默认构造、不可拷贝、不可移动），支持链式配置并在 `start()` 时阻塞运行 `async::Runtime`：

- **路由注册**：当前仅提供 `get(pattern, handler)` 与 `post(pattern, handler)`。
  - `handler` 签名为 `async::Task<util::Expected<http::Response>>(const http::Request &)`。
  - 同方法、同路径重复注册允许覆盖；非法路由、参数名冲突或空 `handler` 会记录到 `sticky_error_`（仅保留首个错误，后续链式调用自动跳过）并由 `start()` 统一返回 `Error::InvalidRoute`。
- **网络与运行配置**（继承自 `net::Server`）：
  - `listen(port)` / `listen(ip, port)` / `listen(tcp::Address)`：配置监听地址（**`listen(port)` 默认绑定回环 `127.0.0.1:port`**，跨机访问请用 `listen("0.0.0.0", port)`；解析失败返回 `Error::InvalidAddress`）。
  - `loop(worker_count = 1)`：配置 `Runtime` 的 Worker 线程数。
  - `timeout(duration)`：配置连接空闲等待下一条请求的超时；触发后返回 `408 Request Timeout` 并关闭连接（进入具体 `handler` 执行期间不受此空闲超时影响）。
  - `set_max_num_connections(n)` / `on_accept(cb)`：限制并发连接数与接入钩子。
- **连接生命周期与管道化（Pipelining）**：
  - 按 `req.keep_alive` 复用连接（HTTP/1.1 默认保活，携带 `Connection: close` 时关闭；HTTP/1.0 仅在显式携带 `Connection: keep-alive` 时保活）；单次读取到 `read_buf` 的连续多条请求会循环增量解析并按序派发。
  - 解析失败返回 `400 Bad Request` 并关闭；路由处理返回错误码返回 `500 Internal Server Error` 并关闭；未命中路由返回 `404 Not Found`。

### `Request` 与路由匹配

`Request` 支持 `noexcept` 移动，常用查询接口如下：

- `req.header(key)`：请求头名称在解析期统一转为小写，**查询时必须传小写键名**（如 `"content-type"`、`"authorization"`），值保留原始大小写。
- `req.has_header_token(key, token)`：按逗号分隔、忽略大小写检查选项列表（用于 `Connection` 等多值头）。
- `req.query(key)` / `req.path(key)`：读取查询参数与路径参数，保留原始大小写。
- `req.method` / `req.url_path` / `req.version` / `req.body` / `req.keep_alive`：直接访问解析结果。

**路由规则（`Router` / `RadixTree`）**：

- 匹配前 `Router::dispatch` 会先就地归一化 `req.url_path`（折叠重复 `/`、`.` 与 `..`，去除非根路径尾随 `/`；如 `/public/../admin` 归一为 `/admin`，`/public/../../etc/passwd` 归一为 `/etc/passwd`，无法向上越过根 `/`）。
- 支持静态段、单段命名参数 `:name`、末尾通配符 `*`（`*` 仅用于匹配剩余路径，不写入 `path_params`）。
- 匹配优先级：**静态匹配 > `:param` > `*`**；静态分支失败时会自动回溯尝试参数与通配符分支。
- 约束：不允许裸 `:`、不允许 `*` 出现在非末尾段（如 `/files/*/tail`），同一位置不允许注册不同参数名（如 `/users/:id` 与 `/users/:name` 冲突）。

### `Response`

`Response` 采用 C++23 `deducing this` 实现左值/右值通用的链式构造，且满足 `std::is_nothrow_move_constructible_v` 与 `std::is_nothrow_move_assignable_v`：

- `with_status(code)`：设置状态码并映射对应的静态 `std::string_view` 状态描述（默认 `404`）。
- `with_header(key, value)` / `content_type(type)` / `keep_alive(on)`：设置响应头。
  - **注意**：不要手动通过 `with_header` 设置 `content-length` 或 `transfer-encoding`，这两个字段由 `to_head_string()` 按响应类型与状态码自动生成并保证互斥（`Stream` 输出 `transfer-encoding: chunked`；非流式响应在 `status >= 200` 且非 `204` / `304` 时输出 `content-length`，`1xx` / `204` / `304` 自动省略，符合 RFC 9110 §8.6 与 RFC 9112 §6.3）。
- 三种响应体模式（相互切换或调用 `clear()` 时会自动清理其他模式的残留状态）：
  - `with_body(entity)`：`ResponseType::Body`，发送时由 `Sender` 合并响应头与 `body` 通过 `Stream::write_many`（`writev`）一次性写出，自动输出 `content-length`。
  - `with_file(filepath)`：`ResponseType::File`，根据扩展名推断 MIME 类型；发送时自动将状态码设为 `200` 并通过 `::sendfile` 零拷贝传输，打开失败自动回退为 `404` / `403` / `503` / `500` HTML 响应。
  - `with_stream(handler)` / `with_sse(handler)`：`ResponseType::Stream`，自动输出 `transfer-encoding: chunked` 且不输出 `content-length`。

---

## 流式响应与 SSE（`SseWriter`）

### 两阶段执行模型

`Response::with_sse(handler)` 与 `Response::with_stream(handler)` 接收签名为 `async::Task<util::Expected<>>(http::SseWriter &)` 的可调用对象（存入 `std::move_only_function`）：

1. **路由决策阶段**：在 `get` / `post` 回调中先完成参数校验、鉴权等逻辑。校验失败可直接 `co_return Response{}.with_status(400)...` 返回普通响应；校验通过再返回 `Response{}.with_sse(...)`。此时流式回调**尚未执行**。
2. **流式推送阶段**：`Sender::send` 先写出响应头，再构造栈上 `SseWriter` 调用流式回调：
   - `with_sse` 会自动设置 `200 OK`、`content-type: text/event-stream; charset=utf-8`、`cache-control: no-cache`、`x-accel-buffering: no`。
   - `with_stream` 仅切换为 chunked 流模式，适合自定义状态码与 `content-type` 的通用流式场景。

### `SseWriter` 接口与协议行为

| 方法 | 说明 |
| --- | --- |
| `write_chunk(payload)` | 写出单个原始 HTTP/1.1 chunk（`<hex>\r\n<payload>\r\n`），使用栈上长度缓冲 + `writev` 零堆分配；空 `payload` 直接忽略，不会提前发出终止块。 |
| `send_data(data)` | 发送 `data:` 事件；单行无 `\r`/`\n` 时走 `writev` 零堆分配快路径；含 `\r\n` / `\n` / `\r` 时自动逐行拆分为多行 `data:` 并以空行 `\n\n` 结尾。 |
| `send_event(event, data, id = {}, retry_ms = nullopt)` | 发送完整 SSE 事件（按需附带 `event:`、`id:`、`retry:` 与多行 `data:`）。若 `event` 含换行或 `id` 含换行/`'\0'`，直接返回 `Error::InvalidOperation` 且不写入字节。 |
| `send_comment(comment = "ping")` | 发送 SSE 注释帧（`: <comment>\n\n`），单行同样走零堆分配快路径，常用于大模型首字延迟（TTFT）或长连接保活心跳。 |
| `wait_disconnect()` | 利用 `net::Stream` 独立的 `read_fd` 监听对端断开，可与推流逻辑放入 `when_any` 并发等待。对端关闭或连接出错时标记 `disconnected()` 并返回成功；被 `when_any` 取消时透传 `Error::Cancelled`。 |
| `finish()` | 幂等写出 chunked 终止块 `0\r\n\r\n`（若已观测到对端断开则跳过）。`finish()` 之后再调用写入方法返回 `Error::InvalidOperation`。 |

### 连接收尾与错误处理语义

- **正常结束**：流式回调 `co_return {};` 后，`Sender::send` 自动调用 `writer.finish()` 补发 `0\r\n\r\n`；若未检测到对端断开且客户端请求为 `keep-alive`，连接可继续复用处理下一条请求。
- **客户端中途断开**：通过 `wait_disconnect()` 感知断开后回调 `co_return {};`，`Sender::send` 跳过写入 `0\r\n\r\n` 并通知 `http::Server` 关闭连接。
- **中途发生错误**：回调通过 `co_awaits` 短路或返回 `util::Unexpected{ec}` 时，`Sender::send` 向上透传错误且**故意不发 `0\r\n\r\n`**，随后关闭连接，便于客户端和代理区分“流正常结束”与“流异常截断”。

### 完整示例：AI 流式输出与断连取消

```cpp
#include <nexio/async/sleep.hpp>
#include <nexio/async/when_any.hpp>
#include <nexio/http/server.hpp>
#include <chrono>
#include <string>
#include <string_view>
#include <utility>

using namespace nexio;
using namespace std::chrono_literals;

void register_chat_route() {
    http::Server::server().post(
        "/v1/chat",
        [](const http::Request &req)
            -> async::Task<util::Expected<http::Response>> {
            if (req.body.empty()) {
                co_return http::Response{}
                    .with_status(400)
                    .content_type("application/json")
                    .with_body(R"({"error":"empty prompt"})");
            }

            // 按值移动所需数据，避免在流式回调中悬空引用外层局部变量
            std::string prompt = req.body;
            co_return http::Response{}.with_sse(
                [prompt = std::move(prompt)](http::SseWriter &sse)
                    -> async::Task<util::Expected<>> {
                    co_awaits sse.send_comment("keep-alive");

                    const std::string_view chunks[] = {prompt, "[DONE]"};
                    for (const auto chunk : chunks) {
                        auto raced = co_await async::when_any(
                            async::sleep_for(80ms), sse.wait_disconnect());
                        if (!raced || raced->index() == 1) {
                            // 客户端已断开或服务停止，立即中止后续生成
                            co_return {};
                        }
                        co_awaits sse.send_data(chunk);
                    }
                    co_return {};
                });
        });
}
```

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
| `kMaxBodyLen` | `10 MiB` |

当前已知协议边界：

1. **路由方法**：`http::Server` 仅提供 `get` / `post`；若浏览器前端跨域调用 `POST` SSE 触发 `OPTIONS` 预检，需同源访问或前置反向代理（如 Nginx/Caddy）处理。
2. **请求体编码**：仅支持 `Content-Length` 请求体，不支持请求侧 `Transfer-Encoding: chunked`。
3. **`Expect: 100-continue`**：解析器目前不回发 `100 Continue`；使用 `curl` 发送大于 1 KiB 的 `POST` 请求体时可加 `-H "Expect:"` 避免客户端等待超时（浏览器 `fetch` 不带该头）。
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
- [benchmark.md](./benchmark.md)：性能压测结果与固定响应基准说明。
