# Async 层

> 导航：[首页](../README.md) · **Async** · [TCP](./tcp.md) · [Net](./net.md) · [HTTP](./http.md) · [Util](./util.md) · [Benchmark](./benchmark.md)

`nexio::async` 是 Nexio 的 Linux C++23 异步协程核心层，提供基于 `epoll`、定时器与多线程工作窃取调度的协作式并发原语。常规服务共享一个 `nexio::async::Runtime` 单例，调用线程本身也作为 0 号 Worker 参与调度：

```cpp
#include <nexio/nexio.hpp>

nexio::async::Task<> app() {
    co_return;
}

int main() {
    auto result = nexio::async::Runtime::instance().run(app(), 4);
    return result ? 0 : 1;
}
```

- 聚合入口：`<nexio/nexio.hpp>`（统一导出 `async`、`tcp`、`net`、`http` 与 `util` 全部公开头文件）
- 按需引入：`<nexio/async/runtime.hpp>`、`<nexio/async/task.hpp>`、`<nexio/async/when_any.hpp>`、`<nexio/async/io.hpp>`、`<nexio/async/sleep.hpp>`

## 组件总览

| 分层 | 组件 | 头文件 | 职责 |
| --- | --- | --- | --- |
| 运行驱动 | `Runtime` | `async/runtime.hpp` | 进程级多线程异步运行时（唯一公开驱动入口），管理 Worker 启动屏障、协作式停机、排空收尾与错误/异常汇聚。 |
| 公开原语 | `Task<T>` / `co_awaits` | `async/task.hpp` | 惰性协程任务、结果传递与基于 `Expected` 的零异常错误短路。 |
| 公开原语 | `spawn` / `current_stop_token` | `async/task.hpp` | 向当前线程本地调度器投递独立根任务，以及获取当前协程绑定的 `std::stop_token`。 |
| 公开原语 | `when_any` | `async/when_any.hpp` | 多分支并发竞态与结构化取消清理（内部通过 `detail::Awaitable` 适配各类等待对象）。 |
| 公开原语 | `FdEvent` / `FdAwaiter` / `read` / `write` | `async/io.hpp` | 基于 `EPOLLONESHOT` 的非阻塞 fd 等待（含 `ReadAwaiter` / `WriteAwaiter` 别名）与读写协程。 |
| 公开原语 | `sleep_for` | `async/sleep.hpp` | 基于 `steady_clock` 的可取消定时等待。 |
| 内部循环 | `detail::Loop` | `async/loop.hpp` | 线程本地事件循环与唯一控制流中介，统一编排 `Reactor` 与 `Scheduler`。 |
| 本地调度 | `detail::Scheduler` / `LocalQueue` / `TaskList` | `async/scheduler.hpp`、`local_queue.hpp`、`task_list.hpp` | 线程本地 256 槽无锁环形队列、LIFO 接续槽、子任务延迟发布与调度预算控制。 |
| 跨线程协调 | `detail::Coordinator` / `GlobalQueue` / `WorkerRegistry` / `Idle` | `async/coordinator.hpp`、`global_queue.hpp`、`worker_registry.hpp`、`idle.hpp` | 跨线程协调聚合根、共享溢出队列、活跃队列目录、搜索限流与 `ParkGuard` 两阶段休眠。 |
| 事件与唤醒 | `detail::Reactor` / `Poller` / `FdRegistration` / `Waker` | `async/reactor.hpp`、`poller.hpp`、`waker.hpp` | 独立于调度器的 `epoll` 多路复用、定时器管理、单调 `WaitId`、取消回收与 16B 值类型唤醒句柄。 |

---

## 核心组件与用法

### `Runtime`

`Runtime::instance().run(task, worker_count = 1)` 阻塞运行直至入口协程完成或任一 Worker 出错：

- **运行约束**：
  - `worker_count` 默认为 `1`，需满足 `Runtime::valid_worker_count`（`>= 1` 且不超过 `std::latch::max()`）；调用线程作为 0 号 Worker 参与调度。
  - 调用线程的 `detail::Loop::current()` 必须空闲（`empty() == true` 且未运行）；传入空 `Task` 返回 `Error::EmptyTask`。
  - 并发或嵌套调用 `run` 返回 `Error::InvalidOperation`；本次运行完全结束后可再次调用。
  - 使用 `Runtime` 时应由它统一驱动全部 `detail::Loop`。独立运行的 `detail::Loop::current()` 默认也绑定 `Coordinator::shared()`，因此能从同一共享协调域取走任务，但 `Runtime` 退出时只等待自己启动的 Worker（单测或定制场景可显式构造独立 `Coordinator` 注入 `Scheduler` 实现域隔离）。
- **启动、停机与错误/异常传播**：
  - **启动屏障**：所有 Worker 先在所属线程准备 `Loop`（初始化 `epoll` 与 `eventfd`），随后在 `std::latch` 处同步。任一 Worker 初始化失败或线程创建抛异常时，会通知停止并确保已启动线程安全退出，入口协程帧随之回收。
  - **协作式停机与排空**：入口协程结束或任一 Worker 出错时请求停止并等待全部 Worker 退出；出错退出常驻循环的 Worker 只要 `loop.has_work()` 为真（含共享 `GlobalQueue`），会进入 `Drain` 模式将剩余任务收尾并销毁帧。
  - **返回值与异常**：`run` 返回 `util::Expected<>`（不返回入口协程的成功值，仅传递错误码；`Error::Cancelled` 按正常收尾处理）。入口协程未捕获异常、线程创建异常和 Worker 内部异常会在回收全部工作线程后向调用方重新抛出（优先抛出入口协程异常）。
- **HTTP 服务接入**：`http::Server` 通过 `server.loop(4).start()` 复用同一个 `Runtime`，只创建一个监听 socket，监听协程与连接协程均可在各 Worker 间迁移。

### `Task<T>` 与 `co_awaits` 错误短路机制

`Task<T>` 是惰性启动、仅可移动的协程任务，保持传入的 `T` 原样作为 `co_await` 结果类型：

- **正交等待结果**：
  - `co_await Task<T>` 原样返回 **`T`**（例如 `Task<>` 返回 `void`，`Task<int>` 直接返回 `int`，不可失败）；
  - `co_await Task<util::Expected<T>>` 返回 **`util::Expected<T>`**（显式表达可失败/可取消协程）。
- **前置契约与类型约束**：
  - 对默认构造或已移走的空 `Task` 执行 `co_await` 属于前置条件违约（触发 `NEXIO_ASSERT`；而同步接口 `spawn(Task{})`、`Runtime::run(Task{})` 与 `when_any(Task{})` 仍返回 `Error::EmptyTask`）。
  - `T`（以及 `Expected<T>` 内部的 `T`）必须为 `void` 或满足 `std::is_nothrow_move_constructible_v`，因为完成回调与 `when_any` 会无异常地移动结果。协程体内部抛出的异常不受此限制，会沿 `co_await` 链向父协程重抛。
- **取消传递与返回契约（`skip_on_stop`）**：
  - 所有被 `co_await` 的子协程均自动继承父协程的 `std::stop_token`；
  - 若子协程为 `Task<util::Expected<U>>` 且在排队尚未首次恢复时收到取消信号，调度器直接跳过执行并填入 `Unexpected{Error::Cancelled}`；
  - 若子协程为不可失败的裸 `Task<T>`，调度器仍会进入协程体以确保构造出合法的 `T`（协程内部若调用 `sleep_for` / `read` 等原语，仍会因继承了 `stop_token` 零阻塞立即收到 `Error::Cancelled`）。

#### 双重 `co_await`（`co_awaits`）短路原理

`TaskPromise<T>::await_transform` 仅在当前协程返回类型为 **`Task<util::Expected<...>>`** 时启用 `ExpectedAwaiter` 错误短路（在普通 `Task<void>` 或 `Task<T>` 内对 `Expected` 使用 `co_await` / `co_awaits` 会在编译期由 `static_assert` 直接拦截），实现了类似 Rust `?` 运算符的零异常错误传播：

- **成功路径（零挂起）**：`Expected` 有值时 `await_ready()` 返回 `true`，不触发挂起，直接解包为内部值（右值转发移动，支持只移类型；左值 `Expected<T>&` 保留引用语义；`Expected<>` 返回 `void`）。
- **失败路径（自动短路 + RAII 清理）**：`Expected` 含错误码时 `await_suspend()` 将该错误码直接写入当前协程的返回槽并标记 `TaskState::ShortCircuited`，调度器不再恢复该协程，立即销毁当前协程帧（按逆序析构所有已构造的局部 RAII 对象）并把同一错误码返回给父协程。
- **普通 vs 双重**：
  - 对**不可失败协程 `Task<T>`**，写单重 **`co_await`** 直接得到 `T`；
  - 对**同步返回 `util::Expected<T>`** 的函数（仅限在 `Task<Expected<...>>` 内），写单重 **`co_await`** 即可解包或短路；
  - 对**异步可失败操作**（`Task<util::Expected<T>>`、`sleep_for`、`FdAwaiter`、`when_any` 等，其 `co_await` 结果本身是 `util::Expected<T>`），第一次 `co_await` 等待异步完成得到 `Expected`，第二次 `co_await` 对该 `Expected` 解包或短路。`task.hpp` 为此提供宏 `#define co_awaits co_await co_await`。

#### 用法示例

**1. 普通 `co_await`：等待不可失败协程或短路同步 `Expected` 调用**

```cpp
#include <nexio/nexio.hpp>
#include <nexio/tcp/socket.hpp>
#include <nexio/util/unique_fd.hpp>
#include <cstdint>

using namespace nexio;

async::Task<std::uint16_t> default_port() {
    co_return 8081;
}

async::Task<util::Expected<>> prepare_listener() {
    const auto port = co_await default_port(); // 单重 co_await 直接得 uint16_t
    util::UniqueFd listener{co_await tcp::Socket::socket()};
    co_await tcp::Socket::set_reuse_addr(listener);
    co_await tcp::Socket::bind(listener, tcp::Address{port});
    co_await tcp::Socket::listen(listener);
    co_return {};
}
```

**2. 双重 `co_awaits`：串联可失败异步任务、I/O 与只移返回值**

```cpp
#include <nexio/nexio.hpp>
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

**3. 配合 `when_any`：直接解包竞态结果**

```cpp
#include <nexio/nexio.hpp>
#include <nexio/async/io.hpp>
#include <nexio/async/sleep.hpp>
#include <chrono>
#include <cstddef>
#include <variant>

using namespace nexio;
using namespace std::chrono_literals;

async::Task<util::Expected<std::size_t>>
read_within(int fd, void *buf, std::size_t len, std::chrono::milliseconds timeout) {
    // 上游取消或赢家返回错误时直接短路；成功时直接得到 std::variant
    auto winner = co_awaits async::when_any(async::read(fd, buf, len),
                                            async::sleep_for(timeout));
    if (winner.index() == 1) {
        co_return util::Unexpected{util::make_error_code(util::Error::Timeout)};
    }
    co_return std::get<0>(winner);
}
```

**4. 在 `Task<>` 错误边界处用单重 `co_await` 消化错误（编译期防误短路）**

```cpp
async::Task<> handle_client(int fd) {
    char buf[1024];
    // Task<> 内禁止使用 co_awaits（编译期拦截），必须用单重 co_await 显式处理 Expected
    auto got = co_await async::read(fd, buf, sizeof(buf));
    if (!got || *got == 0) {
        co_return;
    }
    (void)co_await async::write(fd, buf, *got);
}
```

#### 注意事项

- **仅在 `Task<util::Expected<...>>` 内可用 `co_awaits`**：且被等待表达式的 `await_resume()` 必须返回 `util::Expected`。
- **左值引用语义**：对具名左值 `Expected<T> x` 执行 `auto &ref = co_await x;` 会返回内部对象的引用而不发生拷贝或移动。
- **独立 `spawn` 根任务推荐声明为 `Task<>`**：`Task<>` 从编译期保证不会冒泡错误码；若显式 `spawn(Task<Expected<...>>)` 且返回非 `Error::Cancelled` 错误码，仍会触发 `Runtime` 停机。
- **宏作用域**：`co_awaits` 是无前缀宏，请避免在业务代码中将其用作标识符。

### `spawn` 与 `current_stop_token`

`nexio::async::spawn(Task<T> task, std::stop_token token = {})` 将独立协程投递到当前线程的本地调度器：

- **仅限本线程投递**：`spawn` 总是写入调用线程的本地队列，不支持从外部线程直接向其他线程投递（调度器在多 Worker 下会自动通过工作窃取平衡负载）。
- **空任务检查**：传入默认构造或已移走的空 `Task` 返回 `Error::EmptyTask`。
- **与 `co_await` 子任务的差异**：
  1. **不自动继承停止令牌**：需要响应停机时，先通过 `co_await async::current_stop_token()` 获取当前协程令牌再显式传入 `spawn`。
  2. **错误会拉停 Runtime**：独立根任务返回非 `Cancelled` 错误码（包括在内部对失败的 `Expected` 使用 `co_awaits` 短路）会被视为 Worker 故障并触发整个 `Runtime` 停机；连接级或业务级错误应在任务内部处理（参考 `net::Server::serve_client`）。
  3. **异常不跨根任务传播**：独立 `spawn` 任务未捕获的异常会触发 `std::terminate()`。

### `when_any`

`nexio::async::when_any(args...)` 并发执行多个分支并等待首个完成者，返回 `util::Expected<std::variant<...>>`（内部别名 `detail::WhenAnyResult<Ts...>`，其中 `void` 分支映射为 `std::monostate`）：

- **混合与嵌套**：支持直接传入 `Task<T>`、`sleep_for(...)`、`FdAwaiter`、内层 `when_any(...)` 或任何满足 `detail::Awaitable` 概念的等待对象；非 `Task` 参数会自动包装为惰性任务。
- **结构化取消与清理**：
  - 任一分支胜出或上游 `stop_token` 触发取消时，`when_any` 会向其余分支发出停止请求，并**等待全部分支完成清理并销毁协程帧后**才恢复父协程；
  - 胜出分支的协程帧会在取消其他分支之前先销毁，避免释放资源前发生竞争；
  - 仅胜出分支的错误或异常会返回/重抛给调用方，其余分支在清理阶段产生的错误或异常会被丢弃。

```cpp
#include <nexio/nexio.hpp>
#include <nexio/async/sleep.hpp>
#include <chrono>

using namespace nexio;
using namespace std::chrono_literals;

async::Task<int> fetch_primary();
async::Task<int> fetch_backup();

async::Task<util::Expected<int>> fetch_with_deadline() {
    // 支持嵌套与混合竞态：内层竞速两个任务，外层叠加总超时
    auto raced = co_await async::when_any(
        async::when_any(fetch_primary(), fetch_backup()),
        async::sleep_for(5s));
    if (!raced) {
        co_return util::Unexpected{raced.error()};
    }
    if (raced->index() == 1) {
        co_return util::Unexpected{util::make_error_code(util::Error::Timeout)};
    }
    const auto &inner = std::get<0>(*raced);
    co_return inner.index() == 0 ? std::get<0>(inner) : std::get<1>(inner);
}
```

### 异步 I/O（`FdAwaiter` / `async::read` / `async::write`）

- **`FdAwaiter` 等待原语**：提供 `FdAwaiter<FdEvent::Read>`（别名 `async::ReadAwaiter`）与 `FdAwaiter<FdEvent::Write>`（别名 `async::WriteAwaiter`），用于显式等待非阻塞 fd 可读/可写。
- **同一 fd 同时只允许一个未决等待**：每个 Worker 持有独立的 `epoll` 实例，每次等待都会以 `EPOLL_CTL_ADD` 注册 `EPOLLONESHOT`，完成后以 `EPOLL_CTL_DEL` 移除。同一线程上对同一 fd 并发等待（包括同时读和写）会因 `EEXIST` 返回 `Error::AlreadyStarted`；多 Worker 下若恰好迁移到不同线程，可能因落在不同 `epfd_` 上而偶然成功，属未保证行为，不应依赖。
- **并发读写方案**：需要对同一底层 socket 同时进行异步读写时，使用 `net::Stream`，或自行通过 `fcntl(fd, F_DUPFD_CLOEXEC, 0)` 复制独立 fd 分别承担读和写。
- **非阻塞与生命周期**：传入的 fd 必须已设置 `O_NONBLOCK`，且在等待完成或取消返回前不得关闭，否则 `EPOLL_CTL_DEL` 会失效并破坏等待清理。
- **读写语义差异**：
  - `async::read` 先等待可读事件，再执行一次 `::read`（取消时直接返回 `Error::Cancelled`，不消费内核缓冲区数据）；返回 `0` 表示对端 EOF。
  - `async::write` 先尝试直接 `::write`，遇到 `EAGAIN`/`EWOULDBLOCK` 再等待可写，循环写完 `nbytes`；若中途部分写入后遇到错误或取消，只返回错误码而不返回已写入字节数。需要缓冲写语义时请使用 `net::Stream`。

### 定时器（`sleep_for`）

- `async::sleep_for(duration)` 基于 `std::chrono::steady_clock` 注册定时等待，支持停止令牌取消（返回 `Error::Cancelled`）。
- 传给 `epoll_wait` 的超时时间采用 `std::chrono::ceil<std::chrono::milliseconds>` 向上取整，避免亚毫秒定时引起空转。
- **注意事项**：
  - 内部等待时长按 `steady_clock::duration`（Linux 下为纳秒）传递，请勿传入超出纳秒范围的极大整型时长（如 `std::chrono::seconds::max()`），以免换算溢出；目前仅支持可隐式转换为 `steady_clock::duration` 的整型时长。
  - 未绑定停止令牌的长定时任务不会随 `Runtime` 停机取消，会阻塞停机收尾直至到期。

### 内部事件循环（`detail::Loop`）

`detail::Loop` 位于 `nexio::async::detail`（不经 `<nexio/nexio.hpp>` 对外导出），生产代码统一由 `Runtime::instance().run(...)` 内部驱动，仅在框架白盒单测中直接引入 `<nexio/async/loop.hpp>` 操作 `detail::Loop::current()`：

- `prepare()`：初始化当前线程的 `epoll` 与 `eventfd`，幂等；非所属线程调用或运行中重入返回 `Error::InvalidOperation`。
- `run(stop)`：常驻驱动，收到 `stop` 后不再空等，按 `run_until_idle` 语义排空收尾。
- `run_until_idle()`：持续驱动直至无本地就绪任务、无全局就绪任务且无本地待决等待。**注意**：多 `Loop` 并行时，返回瞬间被其他线程窃取的任务可能仍在对端执行。
- `run_once()`：执行一轮 `Reactor::poll` 和至多一轮预算（256 次调度）的就绪任务。
- **`empty()` 与 `has_work()` 的区别**：
  - `empty()` **只检查**当前线程本地就绪队列和本地 Reactor，不受所属 `Coordinator` 的共享 `GlobalQueue` 影响；
  - `has_work()` 同时检查本地就绪队列、所属 `Coordinator` 的 `GlobalQueue` 与本地 Reactor（用于停机排空）。

---

## 内部调度与事件机制

### 模块依赖拓扑

`nexio::async` 内部采用**单向分层 + 中介者（Mediator）集中编排**结构：`Reactor` 与 `Scheduler` 互不依赖、各司其职；跨线程共享状态统一收敛进 `Coordinator` 聚合根；`Idle` 通过 16 字节值类型 `Waker` 与底层 `eventfd` 解耦；外部与异步原语统一经 `Loop` 收口：

```
  上层调用 / Runtime::Worker                     异步原语 (Task / spawn / when_any / FdAwaiter / sleep_for)
              │                                                              │
              │ 生命周期驱动 (run / drive_loop)                              │ detail::LoopKey 通行证窄接口
              ▼                                                              ▼
┌──────────────────────────────────────────────────────────────────────────────────────────┐
│                                 Loop (Facade & Mediator)                                 │
│         对外暴露极简事件循环门面；对内作为唯一控制流中介编排 Reactor 与 Scheduler        │
└─────────────────────────┬──────────────────────────────────────────────┬─────────────────┘
                          │ (1) 排空取消 / 超时 / poll(timeout, ready)   │ (2) park 守卫 / wake_batch / run_ready
                          ▼                                              ▼
┌───────────────────────────────────────────────────┐  ┌───────────────────────────────────┐
│                      Reactor                      │  │             Scheduler             │
│  管理 Poller(epoll) · Timers · WaitId · 取消队列  │  │  run_next_ · pending_ · 256 预算  │
│  仅产出就绪 TaskList，不反向依赖调度器与休眠状态  │  │  持有线程本地无锁环形 LocalQueue  │
└─────────────────────────┬─────────────────────────┘  └─────────────────┬─────────────────┘
                          │                                              │
                          │ 导出无状态值类型                             │ 构造函数依赖注入 (默认 ::shared)
                          ▼                                              ▼
               ┌─────────────────────┐                 ┌───────────────────────────────────┐
               │   Waker {fn, ctx}   │◀────────────────│      Coordinator (聚合根)         │
               │ (底层写 wake_fd_)   │   唤醒休眠线程  │  ┌─────────────┐ ┌──────────────┐ │
               └─────────────────────┘                 │  │ GlobalQueue │ │WorkerRegistry│ │
                                                       │  └─────────────┘ └──────────────┘ │
                                                       │  ┌──────────────────────────────┐ │
                                                       │  │ Idle (搜索限流/休眠链) +     │ │
                                                       │  │ ParkGuard (RAII 屏障与复查)  │ │
                                                       │  └──────────────────────────────┘ │
                                                       └───────────────────────────────────┘
```

- **单向无环依赖**：
  - `Reactor` 只包含 `Poller`、`TaskList` 与 `Waker`，可脱离 `Loop` 与 `Scheduler` 独立实例化和测试。
  - `Idle` 只保存和调用抽象 `Waker`，不感知 `epoll` 或 `eventfd` 系统调用。
  - `GlobalQueue`、`WorkerRegistry`、`Idle` 不再暴露游离全局单例，统一由 `Coordinator` 托管生命周期（常规场景共用 `Coordinator::shared()`，测试或隔离场景可按需构造独立 `Coordinator` 注入 `Scheduler`）。
  - `Loop` 无任何业务原语 `friend` 声明，仅通过私有构造的 `detail::LoopKey` 向 `current_scheduler()`、`current_reactor()`、`drive_loop()` 三个内部窄函数授权，新增协程同步原语无需修改 `Loop`。

### 核心组件与会话职责

| 类型 | 职责 |
| --- | --- |
| `Runtime::Worker` | 在所属线程准备并驱动 `Loop`，记录首个错误码与首个异常，出错时请求停止并按需 `Drain` 收尾。 |
| `Coordinator` | 跨线程协调聚合根，统一持有 `GlobalQueue`、`WorkerRegistry` 与 `Idle`，提供工作窃取、两阶段休眠与唤醒通知。 |
| `Scheduler::WorkerContext` / `Coordinator::WorkerSession` | 在一次 `Loop` 驱动期间向所属 `Coordinator` 注册本地队列并绑定 `Idle::WorkerState`，析构时自动交接搜索名额并持写锁注销队列。 |
| `Idle::WorkerState` / `ParkGuard` | 管理当前线程搜索状态；`ParkGuard` 以 RAII 方式封装阻塞前的休眠登记、`seq_cst` 屏障后共享工作复查及退出作用域时的自动 `unpark`。 |

### 端到端协作与单轮执行流程

#### 1. 启动挂载与原语接入（运行准备期）

1. **原语侧提交与挂起**：
   - `spawn` 通过 `detail::current_scheduler().submit(...)` 将独立根任务直接推入当前线程 `LocalQueue`；
   - `co_await Task` 与 `when_any` 在 `await_suspend` 中调用 `current_scheduler().defer_child(...)`，先把子协程放入本地未公开链表 `pending_`，**暂不暴露给其他线程**；
   - `FdAwaiter` 与 `sleep_for` 调用 `current_reactor().wait(...)`，分配单调递增的 64 位 `WaitId` 并向 `Poller` 或红黑树 `timers_` 注册等待记录。
2. **Worker 注册上线**：
   - `Loop::drive_prepared` 进入主循环前调用 `scheduler_.register_worker()` 创建 RAII `WorkerContext`，将本线程 `LocalQueue` 注册到 `Coordinator::workers()`；
   - 注册完成的瞬间立即调用一次 `notify_batch()`，使 `Loop` 启动前预先 `spawn` 的任务能够立刻唤醒同伴 Worker 参与窃取；若由 `Runtime` 传入入口协程（`InitialTask`），则经 `submit_initial` 独占放入本线程 `run_next_`，确保入口协程首轮必在调用线程启动。

#### 2. 单轮事件循环主流程（`Loop` 中介编排 6 步闭环）

每一轮循环中，`Loop` 依次串联 `Reactor`、`Coordinator`（`ParkGuard`）与 `Scheduler`：

```
  Loop 主循环单轮 Tick
   │
   ├─► Step 1: reactor_.drain_local_cancellations(io_ready)
   │           排空上一轮在同线程触发的取消等待；若 io_ready 非空则本轮禁止阻塞。
   │
   ├─► Step 2: 计算 should_block 与 timeout_ms
   │           仅当允许等待、非多 Worker 首轮探测(initial_probe)、io_ready 为空且
   │           !scheduler_.has_ready() 时，才调用 reactor_.next_timeout_ms() 计算阻塞时长；
   │           否则强制 timeout_ms = 0（非阻塞快路径，直接跳过休眠登记）。
   │
   ├─► Step 3: 构造 ParkGuard（仅 timeout_ms != 0 时进入两阶段休眠）
   │           将 reactor_.waker() 登记入 Idle 休眠链表；若当前线程是最后一个搜索者，
   │           置 can_wake_ = true 并执行 seq_cst 屏障，随即复查 Coordinator::has_shared_work()；
   │           若竞态窗口内已有新共享任务发布，guard.can_block() 返回 false，压回 timeout_ms = 0。
   │
   ├─► Step 4: reactor_.poll(timeout_ms, io_ready) + ~ParkGuard()
   │           执行 epoll_wait(timeout_ms)，收集跨线程取消(wake_fd_)、就绪 fd 与到期定时器追加至 io_ready；
   │           离开作用域时 ~ParkGuard() 自动执行 Idle::unpark() 恢复线程活跃/搜索状态。
   │
   ├─► Step 5: scheduler_.wake_batch(io_ready)
   │           将本轮收集的就绪协程统一置为 Ready 并推入 LocalQueue（满队溢出半批至 GlobalQueue）；
   │           即使 Step 4 轮询出错也会先行入队，确保 Drain 停机模式下已取消的协程帧仍被完整回收。
   │
   └─► Step 6: scheduler_.run_ready(context)
               在 budget = 256 预算内循环取任务恢复执行；用尽预算后若 run_next_ 仍有滞留任务，
               将其退回 LocalQueue 供同伴窃取，随后进入下一轮 Step 1 轮询 I/O，防止 I/O 饥饿。
```

#### 3. 调度优先级、延迟发布与跨线程扩散唤醒

在 **Step 6（`Scheduler::run_ready`）** 内部，任务的获取、挂起发布与跨线程唤醒构成如下闭环：

1. **三层取任务优先级与防饥饿**：
   - **全局周期抽查**：每连续调度 `global_queue_interval = 64` 次，优先从 `Coordinator::global()` 头部取 1 个任务，防止全局队列饥饿。
   - **`run_next_` 接续快路径**：单个新子任务或刚完成唤醒的父任务优先写入单槽 `run_next_`，保持热缓存局部性；但连续命中达 `run_next_limit = 3` 次且 `LocalQueue` 非空时强制让出，改从 `LocalQueue` 取任务。
   - **`LocalQueue` 与批量回填/溢出**：256 槽无锁环形队列以 64 位 `Cursors{steal, head}` 联合 CAS 保护窃取区间；本地队空时从 `GlobalQueue` 批量回填至多半批（128 个），本地队满时将半批溢出至 `GlobalQueue`。
2. **父子协程延迟发布（消除跨线程提前销毁父帧竞态）**：
   - 协程 `handle.resume()` 返回后，若未执行完毕且未触发 `co_awaits` 错误短路（`TaskState::ShortCircuited`），`Scheduler` **先将父协程状态置为 `TaskState::Waiting`，再调用 `publish_pending()`** 将 `pending_` 中暂存的子协程推入 `run_next_` 或 `LocalQueue` 并通知同伴。这样即便其他 Worker 瞬间偷走并跑完子任务，唤醒父协程时父帧也已安全处于 `Waiting` 态。
3. **搜索限流与接力扩散唤醒（防惊群与防丢唤醒）**：
   - **按需通知抑制**：`wake_batch()` 计算 `local_reserve = run_next_ ? 0 : 1`——若当前线程空闲且仅唤醒了 1 个 I/O 任务，留给本线程立即执行而不发跨线程通知；仅当全局队列非空或本地富余任务可被窃取时才调用 `Coordinator::notify_one()`。
   - **Dekker 对称屏障防丢唤醒**：任务入队后的 `notify_one()` 先执行 `seq_cst` 屏障再读取 `can_wake_`，与 `ParkGuard` 休眠登记后的 `seq_cst` 屏障 + `has_shared_work()` 复查严格对称，从内存序上保证“发布方看到休眠者并调用 `Waker`”与“休眠者看到新任务并放弃阻塞”二者必居其一。
   - **限流与接力**：无本地任务的 Worker 调用 `Coordinator::try_steal()` 时，`Idle::try_search()` 限制并发搜索线程数不超过总 Worker 数的一半（`searchers * 2 < worker_count`）；`notify_one()` 每次最多只摘除并经 `Waker` 唤醒 **1 个**休眠线程（同时为其预留搜索名额，期间抑制重复唤醒），待该线程成功窃取到任务调用 `finish_search()` 时，若仍有剩余休眠者且当前无其他搜索者，再自动接力唤醒下一个 Worker。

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
3. **显式管理独立 `spawn` 的令牌与错误**：需要随停机取消就显式传停止令牌；不希望单个后台任务拉停 `Runtime` 就自行消化错误和异常。
4. **不要将独立 `Loop` 与 `Runtime` 并发混用**：`Loop::current()` 与 `Runtime` 默认共享同一个 `Coordinator::shared()` 窃取域；使用 `Runtime` 时应交由它统一管理全部工作线程生命周期。

## 相关文档

- [tcp.md](./tcp.md)：TCP 层 `Address`、`Socket` 与 `Buffer` 说明。
- [net.md](./net.md)：Net 层双 fd 异步 `Stream` 与通用多线程 `Server` 说明。
- [http.md](./http.md)：HTTP 层服务端、路由、响应与 SSE 流式推送说明。
- [util.md](./util.md)：Util 基础层异步日志、`Expected`/`Error` 错误模型与底层并发队列说明。
- [benchmark.md](./benchmark.md)：性能压测结果与固定响应基准说明。
