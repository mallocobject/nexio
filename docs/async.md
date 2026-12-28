# Async 层

> 导航：[首页](../README.md) · **Async** · [TCP](./tcp.md) · [Net](./net.md) · [HTTP](./http.md) · [Util](./util.md) · [Benchmark](./benchmark.md)

`nexio::async` 是 Nexio 的 Linux C++23 异步协程核心层，提供基于 `epoll`、定时器与多线程工作窃取调度的协作式并发原语。调用 `Runtime::instance().run(app(), 4)` 会让调用线程和另外 3 个线程一起执行任务。下面是一个可独立编译的最小程序。

```cpp
#include <nexio/async/runtime.hpp>
#include <nexio/async/sleep.hpp>
#include <chrono>
#include <iostream>

nexio::async::Task<nexio::util::Expected<>> app() {
    co_awaits nexio::async::sleep_for(std::chrono::milliseconds{10});
    std::cout << "timer fired\n";
    co_return {};
}

int main() {
    auto result = nexio::async::Runtime::instance().run(app(), 4);
    return result ? 0 : 1;
}
```

[完整示例](../test/task_test.cpp) 演示 `spawn`、停止令牌与 `when_any`。在仓库根目录执行 [快速开始](../README.md#快速开始) 中的构建命令即可运行。

- 聚合入口：`<nexio/nexio.hpp>`（统一导出 `async`、`tcp`、`net`、`http` 与 `util` 全部公开头文件）
- 按需引入：`<nexio/async/runtime.hpp>`、`<nexio/async/task.hpp>`、`<nexio/async/when_any.hpp>`、`<nexio/async/notify.hpp>`、`<nexio/async/mpsc.hpp>`、`<nexio/async/io.hpp>`、`<nexio/async/sleep.hpp>`

## 组件总览

| 分层 | 组件 | 头文件 | 职责 |
| --- | --- | --- | --- |
| 运行驱动 | `Runtime` | `async/runtime.hpp` | 进程级多线程异步运行时（唯一公开驱动入口），管理 Worker 启动屏障、协作式停机、排空收尾与错误/异常汇聚。 |
| 公开原语 | `Task<T>` / `co_awaits` | `async/task.hpp` | 惰性协程任务、结果传递与基于 `Expected` 的零异常错误短路。 |
| 公开原语 | `spawn` / `current_stop_token` | `async/task.hpp` | 向当前线程本地调度器投递独立根任务，以及获取当前协程绑定的 `std::stop_token`。 |
| 公开原语 | `when_any` | `async/when_any.hpp` | 多分支并发竞态与结构化取消清理（内部通过 `detail::Awaitable` 适配各类等待对象）。 |
| 公开原语 | `Notify` | `async/notify.hpp` | 同一 Runtime 内可取消的协程通知，支持唤醒一个或全部等待者。 |
| 公开原语 | `mpsc::channel<T>` | `async/mpsc.hpp` | 有界多生产者、单消费者通道，支持异步收发、背压和非消费式可读等待。 |
| 公开原语 | `FdEvent` / `FdAwaiter` / `read` / `write` | `async/io.hpp` | 基于 `EPOLLONESHOT` 的非阻塞 fd 等待（含 `ReadAwaiter` / `WriteAwaiter` 别名）与读写协程。 |
| 公开原语 | `sleep_for` | `async/sleep.hpp` | 基于 `steady_clock` 的可取消定时等待。 |
| 内部循环 | `detail::Loop` | `async/loop.hpp` | 在当前线程轮询 I/O 并调度就绪任务。 |
| 本地调度 | `detail::Scheduler` / `LocalQueue` / `TaskList` | `async/scheduler.hpp`、`local_queue.hpp`、`task_list.hpp` | 线程本地 256 槽无锁环形队列、LIFO 接续槽、子任务延迟发布与调度预算控制。 |
| 跨线程协调 | `detail::Coordinator` / `GlobalQueue` / `WorkerRegistry` / `Idle` | `async/coordinator.hpp`、`global_queue.hpp`、`worker_registry.hpp`、`idle.hpp` | 跨线程协调聚合根、共享溢出队列、活跃队列目录、搜索限流与 `ParkGuard` 两阶段休眠。 |
| 事件与唤醒 | `detail::Reactor` / `Poller` / `FdRegistration` / `Waker` | `async/reactor.hpp`、`poller.hpp`、`waker.hpp` | 独立于调度器的 `epoll` 多路复用、定时器管理、单调 `WaitId`、取消回收与唤醒句柄。 |

---

## 核心组件与用法

### `Runtime`

`Runtime::instance().run(task, worker_count = 1)` 在入口协程完成或任一 Worker 出错时请求停止，等待各线程排空任务再返回。未绑定停止令牌的后台等待可能延迟返回。

- **运行约束**：
  - `worker_count` 默认为 `1`，需满足 `Runtime::valid_worker_count`（`>= 1` 且不超过 `std::latch::max()`）；调用线程作为 0 号 Worker 参与调度。
  - 调用线程的 `detail::Loop::current()` 必须空闲（`empty() == true` 且未运行）；传入空 `Task` 返回 `Error::EmptyTask`。
  - 并发或嵌套调用 `run` 返回 `Error::InvalidOperation`；本次运行完全结束后可再次调用。
  - 使用 `Runtime` 时应由它统一驱动全部 `detail::Loop`。独立运行的 `detail::Loop::current()` 默认也绑定 `Coordinator::shared()`，可能取走同一组任务，但 `Runtime` 退出时只等待自己启动的 Worker。
- **启动、停机与错误/异常传播**：
  - **启动屏障**：所有 Worker 先在所属线程准备 `Loop`（初始化 `epoll` 与 `eventfd`），随后在 `std::latch` 处同步。任一 Worker 初始化失败或线程创建抛异常时，会通知停止并确保已启动线程安全退出，入口协程帧随之回收。
  - **协作式停机与排空**：入口协程结束或任一 Worker 出错时请求停止并等待全部 Worker 退出；出错退出常驻循环的 Worker 只要 `loop.has_work()` 为真（含共享 `GlobalQueue`），会进入 `Drain` 模式将剩余任务收尾并销毁帧。
  - **返回值与异常**：`run` 返回 `util::Expected<>`（不返回入口协程的成功值，仅传递错误码；`Error::Cancelled` 按正常收尾处理）。入口协程未捕获异常、线程创建异常和 Worker 内部异常会在回收全部工作线程后向调用方重新抛出（优先抛出入口协程异常）。
- **HTTP 服务接入**：单独运行服务时可直接调用 `Runtime::instance().run(server.serve(), 4)`。在入口协程中可以用 [`server.serve()`](./net.md#在已有运行时中启动服务) 与其他任务组合，工作线程数由外层 `Runtime::run` 指定。

### `Task<T>` 与 `co_awaits` 错误短路机制

`Task<T>` 是惰性启动、仅可移动的协程任务，保持传入的 `T` 原样作为 `co_await` 结果类型：

| 表达式 | 成功时得到 | 出错时的行为 |
| --- | --- | --- |
| `co_await task`，类型为 `Task<T>` | `T`，含 `void` | 协程抛出的异常会在等待处重抛 |
| `co_await task`，类型为 `Task<util::Expected<T>>` | `util::Expected<T>` | 调用方检查返回的 `Expected` |
| `co_await tcp::Socket::socket()` | `int` | 解包同步的 `Expected<int>`，失败时提前返回错误码 |
| `co_awaits async::read(fd, buf, n)` | `std::size_t` | 等待异步操作并解包，失败时提前返回错误码 |

最后两种写法要求当前协程返回 `Task<util::Expected<...>>`。`co_awaits` 是展开为 `co_await co_await` 的宏。第一步等待异步操作，第二步解包 `Expected`。普通 `Task<>` 也可以等待异步操作，需用单个 `co_await` 并自行检查结果。误用会触发编译期 `static_assert`。

解包成功时无需再次挂起。失败时，`ExpectedAwaiter` 把错误码写入返回槽并标记 `ShortCircuited`。调度器随后通过完成回调销毁协程帧，局部 RAII 对象照常析构。

- **所有权**　`Task` 只能移动。等待已命名的任务时写 `co_await std::move(task)`。不要等待空任务或重复等待同一任务。`spawn`、`Runtime::run` 和 `co_await when_any(...)` 会报告 `Error::EmptyTask`。
- **结果类型**　`T` 和 `Expected<T>` 中的值类型须为 `void` 或可无异常移动构造。协程体仍可以抛出异常。
- **取消**　直接等待的子任务继承父任务的停止令牌。首次运行前已取消的 `Task<Expected<T>>` 可以跳过执行并返回 `Cancelled`。直接等待的普通 `Task<T>` 仍会进入协程体构造返回值，其内部的 I/O 或定时器仍可报告取消。

#### 用法示例

以下是独立的函数片段，可放进应用代码中使用。需要运行时入口时，参考本页开头的 `main()`。

**1. 用 `co_await` 等待普通任务，解包同步返回的 `Expected`**

```cpp
#include <nexio/async/task.hpp>
#include <nexio/tcp/socket.hpp>
#include <nexio/util/unique_fd.hpp>
#include <cstdint>

using namespace nexio;

async::Task<std::uint16_t> default_port() {
    co_return 8081;
}

async::Task<util::Expected<util::UniqueFd>> prepare_listener() {
    const auto port = co_await default_port(); // 单重 co_await 直接得 uint16_t
    util::UniqueFd listener{co_await tcp::Socket::socket()};
    co_await tcp::Socket::set_reuse_addr(listener);
    co_await tcp::Socket::bind(listener, tcp::Address{port});
    co_await tcp::Socket::listen(listener);
    co_return listener; // 调用方持有监听 fd，离开此函数后仍可接入连接
}
```

**2. 用 `co_awaits` 取得只能移动的结果**

```cpp
#include <nexio/async/task.hpp>
#include <nexio/async/sleep.hpp>
#include <chrono>
#include <memory>

using namespace nexio;
using namespace std::chrono_literals;

async::Task<util::Expected<std::unique_ptr<int>>> load_value() {
    co_awaits async::sleep_for(10ms); // 收到取消时直接短路返回 Error::Cancelled
    co_return std::make_unique<int>(42);
}

async::Task<util::Expected<int>> pipeline() {
    // 第一重 co_await 等待 load_value() 完成，第二重解包出 std::unique_ptr<int>
    // 若下层失败或取消，此处直接向上传播原错误码，后续语句不再执行
    auto ptr = co_awaits load_value();
    co_return *ptr;
}
```

**3. 用 `when_any` 给读取操作设置超时**

```cpp
#include <nexio/async/io.hpp>
#include <nexio/async/sleep.hpp>
#include <nexio/async/when_any.hpp>
#include <chrono>
#include <cstddef>
#include <variant>

using namespace nexio;
using namespace std::chrono_literals;

async::Task<util::Expected<std::size_t>>
read_within(int fd, void *buf, std::size_t len, std::chrono::milliseconds timeout) {
    if (len == 0) {
        co_return std::size_t{0};
    }
    // 上游取消或最先完成的操作返回错误时，直接向上传递错误。
    auto winner = co_awaits async::when_any(async::read(fd, buf, len),
                                            async::sleep_for(timeout));
    if (winner.index() == 1) {
        co_return util::Unexpected{util::make_error_code(util::Error::Timeout)};
    }
    co_return std::get<0>(winner);
}
```

**4. 在 `Task<>` 中显式处理读写结果**

下面的函数借用已连接的非阻塞 Socket，回显一次读到的字节。调用方负责 fd 生命周期与 `SIGPIPE` 处理。

```cpp
#include <nexio/async/io.hpp>
#include <nexio/util/logger.hpp>

using namespace nexio;

async::Task<> echo_once(int fd) {
    char buf[1024];
    auto got = co_await async::read(fd, buf, sizeof(buf));
    if (!got) {
        util::LOG_WARN("read failed: {}", got.error().message());
        co_return;
    }
    if (*got == 0) {
        co_return;
    }
    if (auto sent = co_await async::write(fd, buf, *got); !sent) {
        util::LOG_WARN("write failed: {}", sent.error().message());
    }
}
```

#### 注意事项

- **仅在 `Task<util::Expected<...>>` 内可用 `co_awaits`**：且被等待表达式的 `await_resume()` 必须返回 `util::Expected`。
- **左值引用语义**：对具名左值 `Expected<T> x` 执行 `auto &ref = co_await x;` 会返回内部对象的引用而不发生拷贝或移动。
- **独立 `spawn` 根任务推荐声明为 `Task<>`**：`Task<>` 从编译期保证不会冒泡错误码；若显式 `spawn(Task<Expected<...>>)` 且返回非 `Error::Cancelled` 错误码，仍会触发 `Runtime` 停机。
- **宏作用域**：`co_awaits` 是无前缀宏，请避免在业务代码中将其用作标识符。

### `spawn` 与 `current_stop_token`

`nexio::async::spawn(Task<T> task, std::stop_token token = {})` 将独立协程投递到当前线程的本地调度器：

- **仅限本线程投递**：在运行中的任务内调用 `spawn`。它把任务投递给调用线程的调度器，不支持从外部线程直接向其他线程投递（调度器在多 Worker 下会自动通过工作窃取平衡负载）。
- **空任务检查**：传入默认构造或已移走的空 `Task` 返回 `Error::EmptyTask`。
- **与 `co_await` 子任务的差异**：
  1. **不自动继承停止令牌**：需要响应停机时，先通过 `co_await async::current_stop_token()` 获取当前协程令牌再显式传入 `spawn`。
  2. **错误会触发 Runtime 停机**：独立根任务返回非 `Cancelled` 错误码（包括在内部对失败的 `Expected` 使用 `co_awaits` 短路）会被视为 Worker 故障并触发整个 `Runtime` 停机；连接级或业务级错误应在任务内部处理（参考 `net::Server::serve_client`）。
  3. **异常不跨根任务传播**：独立 `spawn` 任务未捕获的异常会触发 `std::terminate()`。

### `Notify`

同一个 Runtime 中的协程可用 `async::Notify` 提醒彼此重新检查条件。等待、通知和触发取消的 `request_stop()` 都应在该 Runtime 的 Worker 上执行。通知不携带数据，也不累计次数。若每条消息都要处理，可使用下节的 `mpsc::channel<T>`。

| 操作 | 行为 |
| --- | --- |
| `co_await notify.wait()` | 消费一次已保留的通知，或挂起等待。返回 `util::Expected<>`，取消时返回 `Error::Cancelled`。 |
| `notify.notify_one()` | 选中最早登记的等待者。如果没有等待者，保留一次通知。连续多次空发只保留一次。 |
| `notify.notify_all()` | 唤醒当前已登记的全部等待者，不为后续等待者新增通知，也不清除之前保留的单次通知。 |

```cpp
#include <nexio/async/notify.hpp>
#include <nexio/async/sleep.hpp>
#include <nexio/async/when_any.hpp>
#include <chrono>

nexio::async::Task<nexio::util::Expected<bool>>
wait_for_update(nexio::async::Notify &changed) {
    using namespace std::chrono_literals;
    auto result = co_awaits nexio::async::when_any(
        changed.wait(), nexio::async::sleep_for(1s));
    co_return result.index() == 0;
}
```

生产者更新共享状态后调用 `changed.notify_one()`。消费者可用上面的函数区分通知和超时。若不需要超时，直接使用 `co_awaits changed.wait()`。

- `wait()` 只创建等待对象。协程挂起后才登记等待者，登记前发生的广播不会补发。多个 Worker 的实际恢复顺序可能与登记顺序不同。
- 已取消的等待不会消费保留的通知。登记后，通知与取消由先摘下节点的一方决定结果。若通知已选中该等待者，随后取消不会退还通知，即使 `when_any` 的另一分支先完成。
- `Notify` 必须活到所有等待和通知操作结束。若后台任务应随运行时退出，请给 `spawn` 显式传入停止令牌。未绑定令牌的等待可能阻止运行时退出。

### 有界 MPSC 通道

`auto [tx, rx] = async::mpsc::channel<T>(capacity);` 创建一个按消息条数限制容量的 FIFO。调用方须保证 `capacity > 0`，Debug 构建会检查这一前提。`T` 须支持无异常移动构造，允许使用仅可移动的消息类型。

- `Sender<T>` 可复制。多个生产者可以用各自的副本并发发送。调用 `reset()` 时不能并发访问同一个 `Sender` 对象。队列满时，发送协程挂起。消费者每取出一条消息，就将最早登记的等待发送者的消息补入空位，再唤醒该发送者。
- `Receiver<T>` 只能移动。请串行调用接收操作。已有接收者挂起时，再次接收或等待可读会返回 `Error::AlreadyStarted`。
- 收发、关闭、释放端点和触发取消都应由同一 Runtime 的 Worker 执行。最后一个发送端及未完成的发送操作都释放后，通道自动关闭。接收端仍可读完队列中的消息。

| 操作 | 行为 |
| --- | --- |
| `co_await tx.send(value)` | 按值接管消息，返回 `util::Expected<>`。成功表示已入队或直接交给接收者，关闭时返回 `Error::ChannelClosed`。 |
| `tx.try_send(std::move(value))` | 立即尝试发送。队满返回 `Error::ChannelFull`，关闭返回 `Error::ChannelClosed`。失败时保留传入的值。 |
| `tx.reset()` | 释放当前发送端，可重复调用。其他副本和已创建的 `send()` 操作仍有效。用已重置的发送端发送会返回 `Error::ChannelClosed`。 |
| `co_await rx.recv()` | 返回 `util::Expected<std::optional<T>>`。队列为空时等待消息，关闭且排空后返回 `std::nullopt`。 |
| `rx.try_recv()` | 立即尝试接收。通道开放且暂无消息时返回 `Error::ChannelEmpty`，其余成功结果与 `recv()` 一致。 |
| `co_await rx.wait_readable()` | 有消息或通道关闭时返回成功，不取出消息。可重复等待。 |
| `rx.close()` | 拒绝新消息，唤醒等待者，保留队列供接收端排空。销毁接收端会丢弃未读消息。 |
| `tx.is_closed()` | 当前发送端已重置或通道已关闭时返回 `true`。 |
| `rx.is_closed()` | 通道已关闭时返回 `true`。此时仍可能有未读消息。 |

#### 两个生产者，一个消费者

两个生产者分别发送 1 到 3 和 4 到 6，入口协程接收消息并求和。通道最多缓存两条消息。

将下面的代码保存为仓库根目录下的 `channel.cpp`。

```cpp
#include <nexio/async/mpsc.hpp>
#include <nexio/async/runtime.hpp>
#include <iostream>

using namespace nexio;

async::Task<util::Expected<>> produce(async::mpsc::Sender<int> tx, int first) {
    for (int i = 0; i < 3; ++i) {
        co_awaits tx.send(first + i);
    }
    co_return {};
}

async::Task<util::Expected<>> app() {
    auto [tx, rx] = async::mpsc::channel<int>(2);
    for (int first : {1, 4}) {
        (void)async::spawn(produce(tx, first));
    }
    tx.reset();

    int sum = 0;
    while (auto item = co_awaits rx.recv()) {
        sum += *item;
    }
    std::cout << "sum = " << sum << '\n';
    co_return {};
}

int main() {
    return async::Runtime::instance().run(app(), 2) ? 0 : 1;
}
```

```bash
g++-14 -std=c++23 -Iinclude channel.cpp -o channel
./channel
```

消息可能交错到达，最终输出为 `sum = 21`。

- `spawn()` 同步提交任务，立即返回。这里直接传入新建的非空任务，因此用 `(void)` 忽略提交结果。
- 每个生产者持有一份 `tx` 副本。入口协程调用 `tx.reset()` 释放自己的发送端。两个生产者退出后，通道自动关闭，消费者读完剩余消息后结束循环。省略 `reset()` 会让消费者在读完六条消息后继续等待。

#### 等待消息或超时

若还要同时等待超时或断连，把 `wait_readable()` 放入 `when_any`，等可读分支获胜后再调用 `try_recv()`。将下面的函数放在上例的 `app()` 之前，把循环条件中的 `rx.recv()` 换成 `recv_with_timeout(rx)`，即可为每次接收设置 1 秒超时。

```cpp
#include <nexio/async/mpsc.hpp>
#include <nexio/async/sleep.hpp>
#include <nexio/async/when_any.hpp>
#include <chrono>
#include <optional>

nexio::async::Task<nexio::util::Expected<std::optional<int>>>
recv_with_timeout(nexio::async::mpsc::Receiver<int> &rx) {
    using namespace nexio;
    using namespace std::chrono_literals;
    auto winner = co_awaits async::when_any(rx.wait_readable(),
                                            async::sleep_for(1s));
    if (winner.index() == 1) {
        co_return util::Unexpected{util::make_error_code(util::Error::Timeout)};
    }
    co_return rx.try_recv();
}
```

等待被取消时返回 `Error::Cancelled`。消息交接和取消在同一把锁下决定先后，已完成的收发不会回滚。`when_any` 在分支完成回调中选出赢家，直接传入 `recv()` 或 `send()` 可能在其他分支获胜前已经取出或提交消息。上例即使超时，消息也会留给下一次接收。更多示例见 [MPSC 回归测试](../test/mpsc_test.cpp)。

### `when_any`

`nexio::async::when_any(args...)` 并发执行多个分支并等待首个完成者，返回 `util::Expected<std::variant<...>>`（内部别名 `detail::WhenAnyResult<Ts...>`，其中 `void` 分支映射为 `std::monostate`）：

- **混合与嵌套**：支持直接传入 `Task<T>`、`sleep_for(...)`、`FdAwaiter`、内层 `when_any(...)` 或任何满足 `detail::Awaitable` 概念的等待对象；非 `Task` 参数会自动包装为惰性任务。
- **结构化取消与清理**：
  - 任一分支胜出或上游 `stop_token` 触发取消时，`when_any` 会向其余分支发出停止请求，并**等待全部分支完成清理并销毁协程帧后**才恢复父协程；
  - 胜出分支的协程帧会在取消其他分支之前先销毁，避免释放资源前发生竞争；
  - 仅胜出分支的错误或异常会返回/重抛给调用方，其余分支在清理阶段产生的错误或异常会被丢弃。

```cpp
#include <nexio/async/sleep.hpp>
#include <nexio/async/when_any.hpp>
#include <chrono>
#include <variant>

using namespace nexio;
using namespace std::chrono_literals;

async::Task<util::Expected<int>> fetch(int value, std::chrono::milliseconds delay) {
    co_awaits async::sleep_for(delay);
    co_return value;
}

async::Task<util::Expected<int>> fetch_with_deadline() {
    // 支持嵌套与混合竞态：内层竞速两个任务，外层叠加总超时
    auto raced = co_awaits async::when_any(
        async::when_any(fetch(1, 20ms), fetch(2, 40ms)),
        async::sleep_for(5s));
    if (raced.index() == 1) {
        co_return util::Unexpected{util::make_error_code(util::Error::Timeout)};
    }
    const auto &inner = std::get<0>(raced);
    co_return inner.index() == 0 ? std::get<0>(inner) : std::get<1>(inner);
}
```

超时分支胜出后，`when_any` 会等其余分支退出才恢复调用方。耗时计算需要主动检查停止令牌，计时器不能强制中断阻塞调用。

### 异步 I/O（`FdAwaiter` / `async::read` / `async::write`）

- **`FdAwaiter` 等待原语**：提供 `FdAwaiter<FdEvent::Read>`（别名 `async::ReadAwaiter`）与 `FdAwaiter<FdEvent::Write>`（别名 `async::WriteAwaiter`），用于显式等待非阻塞 fd 可读/可写。
- **同一 fd 同时只允许一个未决等待**：每个 Worker 持有独立的 `epoll` 实例，每次等待都会以 `EPOLL_CTL_ADD` 注册 `EPOLLONESHOT`，完成后以 `EPOLL_CTL_DEL` 移除。同一线程上对同一 fd 并发等待（包括同时读和写）会因 `EEXIST` 返回 `Error::AlreadyStarted`；多 Worker 下若恰好迁移到不同线程，可能因落在不同 `epfd_` 上而偶然成功，属未保证行为，不应依赖。
- **并发读写方案**：需要对同一底层 socket 同时进行异步读写时，使用 `net::Stream`，或自行通过 `fcntl(fd, F_DUPFD_CLOEXEC, 0)` 复制独立 fd 分别承担读和写。
- **非阻塞与生命周期**：传入的 fd 必须已设置 `O_NONBLOCK`，且在等待完成或取消返回前不得关闭，否则 `EPOLL_CTL_DEL` 会失效并破坏等待清理。
- **读写语义差异**：
  - `async::read` 先等待可读事件，再执行 `::read`。对流式 Socket，读取长度大于零时返回 `0` 表示 EOF。当前实现即使长度为零也先等待可读，调用方可以像 `read_within` 那样提前返回。
  - `async::write` 先尝试直接 `::write`，遇到 `EAGAIN`/`EWOULDBLOCK` 再等待可写，循环写完 `nbytes`；若中途部分写入后遇到错误或取消，只返回错误码而不返回已写入字节数。需要缓冲写语义时请使用 `net::Stream`。

- **信号处理**　`async::write` 直接调用 `::write`。如果 Socket 对端已断开或管道读端已关闭，默认的 `SIGPIPE` 处理可能结束进程。独立使用时由应用选择信号策略。如果应用决定在整个进程中忽略该信号，可在 `main()` 启动线程前调用 `std::signal(SIGPIPE, SIG_IGN)`（包含 `<csignal>`）。此后仍要检查 `EPIPE` 对应的 `util::Error::BrokenPipe`。`net::Server::serve()` 会在监听成功后执行这项设置。

### 定时器（`sleep_for`）

- `async::sleep_for(duration)` 基于 `std::chrono::steady_clock` 注册定时等待，支持停止令牌取消（返回 `Error::Cancelled`）。
- 传给 `epoll_wait` 的超时时间采用 `std::chrono::ceil<std::chrono::milliseconds>` 向上取整，避免亚毫秒定时引起空转。
- **注意事项**：
  - 内部等待时长按 `steady_clock::duration`（Linux 下为纳秒）传递，请勿传入超出纳秒范围的极大整型时长（如 `std::chrono::seconds::max()`），以免换算溢出；目前仅支持可隐式转换为 `steady_clock::duration` 的整型时长。
  - 未绑定停止令牌的长定时任务不会随 `Runtime` 停机取消，会阻塞停机收尾直至到期。

### 内部事件循环（`detail::Loop`）

`detail::Loop` 位于 `nexio::async::detail`（内部实现，可能经聚合头间接引入），生产代码统一由 `Runtime::instance().run(...)` 内部驱动，框架白盒测试可以直接引入 `<nexio/async/loop.hpp>` 操作 `detail::Loop::current()`：

- `prepare()`：初始化当前线程的 `epoll` 与 `eventfd`，幂等；非所属线程调用或运行中重入返回 `Error::InvalidOperation`。
- `run(stop)`：常驻驱动，收到 `stop` 后不再空等，按 `run_until_idle` 语义排空收尾。
- `run_until_idle()`：持续驱动直至本地和全局就绪队列为空、本地 Reactor 无待决事件，且共享调度域无待决的用户态等待。**注意**：多 `Loop` 并行时，返回瞬间被其他线程窃取的任务可能仍在对端执行。
- `run_once()`：执行一轮 `Reactor::poll` 和至多一轮预算（256 次调度）的就绪任务。
- **`empty()` 与 `has_work()` 的区别**：
  - `empty()` 检查本地就绪队列、本地 Reactor 和共享调度域的用户态等待，不受共享 `GlobalQueue` 影响；
  - `has_work()` 还会检查所属 `Coordinator` 的 `GlobalQueue`，用于停机排空。

---

## 内部调度与事件机制

### 线程与组件

每个 Worker 在所属线程驱动一个 [Loop](../include/nexio/async/loop.hpp)。Loop 从 Reactor 取出本轮就绪的任务，再交给 Scheduler 执行。多个 Worker 通过同一个 Coordinator 共享队列和唤醒状态。

```text
Runtime::Worker
  └─ Loop
      ├─ Reactor ──── Poller (epoll), timers, eventfd
      └─ Scheduler ── run_next_, pending_children_, pending_wait_, LocalQueue
            └─ Coordinator (shared)
                ├─ GlobalQueue
                ├─ WorkerRegistry
                └─ Idle ── Waker ──► eventfd
```

| 组件 | 何时使用 |
| --- | --- |
| [Runtime::Worker](../include/nexio/async/runtime.hpp) | 准备并驱动 Loop，记录错误或异常，触发停机和清理。 |
| [Reactor](../include/nexio/async/reactor.hpp) | 登记 fd 和定时器，收集完成或被取消的等待，将就绪任务放入 `TaskList`。 |
| [Scheduler](../include/nexio/async/scheduler.hpp) | 管理本地任务。每次进入 Loop 时，`WorkerContext` 注册本地队列，退出时归还搜索名额并注销队列。 |
| [Coordinator](../include/nexio/async/coordinator.hpp) | 持有共享队列、Worker 注册表与休眠状态。默认使用 `Coordinator::shared()`，单测可以给 Scheduler 注入独立实例。 |
| [Idle](../include/nexio/async/idle.hpp) | 维护休眠链表和搜索者数量。通过 `Waker` 唤醒线程，由 Reactor 负责写入 `eventfd`。 |

### 一轮事件循环

入口任务通过 `submit_initial` 放入调用线程的 `run_next_`，第一次执行在调用线程上。之后的每次恢复都可能迁移到其他 Worker。

1. **处理本地取消。** `drain_local_cancellations` 把已取消的等待放入 `io_ready`。只要已有就绪任务，本轮就不会阻塞。
2. **计算等待时间。** 有其他 Worker 时，首轮先非阻塞探测。允许阻塞且没有就绪任务时，`next_timeout_ms()` 按最近的定时器计算超时。没有定时器时返回 `-1`。
3. **登记休眠。** 当超时值非零时，`park` 将当前线程的 `Waker` 加入休眠链表。如果已没有搜索者，登记后要复查共享工作。发现任务时将超时改为零。
4. **收集事件。** `Reactor::poll` 处理 fd 就绪、跨线程取消和到期定时器。离开轮询作用域时，`ParkGuard` 析构并自动调用 `unpark`。
5. **发布就绪任务。** `wake_batch` 把 `io_ready` 中的任务标记为 `Ready` 并放入本地队列。即使轮询失败，已收集到的任务也会先入队，供停机时处理。
6. **执行任务。** `run_ready` 每轮最多调度 256 次。预算用尽时，将 `run_next_` 中剩余的任务放回本地队列，下一轮重新轮询 I/O。

### 任务如何入队和恢复

`spawn` 直接提交独立任务。当前任务挂起后，调度器等 `resume()` 返回，将任务标记为 `Waiting`，再调用 `publish_pending(task)`。每次挂起最多使用一种延迟发布方式。

- `co_await Task` 和 `when_any` 通过 `defer_child` 将一个或多个**子任务**暂存到 `pending_children_`。发布后，其他 Worker 才能取走这些子任务。
- 内部 Awaiter 可在 `await_suspend` 中调用 `current_scheduler().defer_wait(*this)` 登记一个**等待节点**，随后必须挂起。调度器借用该节点，发布时先清空 `pending_wait_`，再调用节点的 `commit_wait(TaskPromiseBase &task) noexcept`。

`commit_wait` 必须在同一同步机制下复查条件并登记等待者。节点对其他线程可见后，回调不能再访问节点或协程帧。具体等待原语负责处理取消并保证只唤醒一次。

`Notify` 和 `mpsc` 都将等待节点放在协程帧中，各自用一把锁处理登记、唤醒和取消。`mpsc` 在这把锁下同时检查队列和关闭状态，登记一个接收等待者或多个发送等待者。摘下节点并释放锁后，当前 Worker 的调度器发布就绪任务。

- 复查时若操作已能完成，直接调用 `wake(task)`，无需增减计数。只有确实需要等待时，才调用 `begin_wait()` 增加 `Coordinator` 的用户态等待计数并登记节点。
- 单个等待者由 `wake_waiter()` 标记为 `Ready`，放入当前 Worker 可被窃取的本地队列，再调用 `finish_waits(1)`。即使通知者仍在执行，其他 Worker 也能接手。
- `Notify::notify_all()` 和通道关闭通过 `wake_waiters()` 处理摘下的等待者。只有一个时转交 `wake_waiter()`，有多个时先调用 `wake_batch()` 批量入队，再调用 `finish_waits(count)`。`wake_batch()` 本身不修改等待计数，`Loop` 也用它发布 Reactor 收集的 I/O 和定时器任务。

停机排空时，若 Worker 只因这些等待而准备休眠，它会先登记休眠再复查计数。最后一批任务发布后，休眠中的 Worker 会被唤醒以复查退出条件。

### 就绪任务的调度顺序

- 单个子任务或刚唤醒的父任务优先进入 `run_next_`。此位置连续使用 3 次且本地队列非空时，调度器优先从本地队列取任务。每调度 64 次也会优先检查一次全局队列。
- `LocalQueue` 有 256 个槽。队满时通常移出 128 个任务到全局队列。若窃取者仍占用待复用的槽位，新任务直接进入全局队列。本地队空时从全局队列批量回填，最多取 128 个任务。具体队列实现见 [Util](./util.md#调度器底层并发队列)。

### 工作窃取与唤醒

本地和全局都取不到任务时，`try_steal` 尝试从随机选出的一个同伴队列窃取。`try_search` 在 `searchers * 2 < worker_count` 时允许新搜索者加入。对于固定数量的 Worker，同时搜索的线程数最多为总数的一半向上取整。

`Idle::WorkerState::prev_` 指向引用当前节点的指针，即链表头或前一节点的 `next_`。持有互斥锁时，`unlink()` 可以直接更新该指针，在常数时间内摘除任意休眠线程。

- 发布任务后，`notify_one` 先执行 `seq_cst` 屏障，再检查 `can_wake_`。休眠侧在最后一个搜索者离开后打开唤醒标志，执行对应屏障，再复查队列，覆盖窃取失败到休眠登记之间的发布。
- `wake_batch()` 批量入队后调用 `notify_batch()`。若当前 Worker 的 `run_next_` 为空，通知判断会为它预留一个本地任务。有额外的本地工作或全局任务时才通知其他线程。
- 一次通知最多唤醒一个休眠线程，并为它预留搜索名额。最后一个搜索者调用 `finish_search` 时，如果还有休眠线程，就会唤醒其中一个继续搜索。

### Reactor 与取消机制

- **单调 `WaitId`**：每次 I/O 或定时等待分配唯一递增的 64 位 `WaitId`（`WaitId::null = 0` 保留给常驻唤醒 `eventfd`），防止 fd 复用或过期事件唤醒后续等待。
- **同线程与跨线程取消**：
  - 同线程取消：回调直接把 `WaitId` 写入预留容量的 `local_cancellations_`（无堆分配），下轮 `poll()` 优先处理。
  - 跨线程取消：回调原子置位 `remote_stop_pending_` 并写 `eventfd` 唤醒所属线程，由所属线程在 `drain_wakeup()` 中安全修改等待表。
  - 完成等待时先调用 `record.on_stop.reset()` 等待并发取消回调退出，再把任务推入就绪队列。

---

## 使用原则速查

1. **不要跨 `co_await` 绑定线程状态**：多 Worker 下协程每次恢复都可能迁移线程，不要跨挂起点依赖 `thread_local` / 线程 ID，也不要持有跨越 `co_await` 的 `std::mutex`。
2. **同一 fd 同一时刻只挂一个等待**：并发读写用 `net::Stream` 或 `F_DUPFD_CLOEXEC` 复制 fd；等待结束前不要关闭 fd。
3. **显式管理独立 `spawn` 的令牌与错误**：需要随停机取消时显式传入停止令牌。后台任务应在内部处理业务错误和异常。
4. **不要将独立 `Loop` 与 `Runtime` 并发混用**：`Loop::current()` 与 `Runtime` 默认共享同一个 `Coordinator::shared()` 窃取域；使用 `Runtime` 时应交由它统一管理全部工作线程生命周期。

## 相关文档

- [tcp.md](./tcp.md)：TCP 层 `Address`、`Socket` 与 `Buffer` 说明。
- [net.md](./net.md)：Net 层双 fd 异步 `Stream` 与通用多线程 `Server` 说明。
- [http.md](./http.md)：HTTP 层服务端、路由、响应与 SSE 流式推送说明。
- [util.md](./util.md)：Util 基础层异步日志、`Expected`/`Error` 错误模型与底层并发队列说明。
- [benchmark.md](./benchmark.md)：HTTP/1.1 端到端压测结果与复测步骤。
