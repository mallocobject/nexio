# Async 层

`nexio::async` 是 Nexio 的 Linux C++23 异步协程核心层，提供基于 `epoll`、定时器与多线程工作窃取调度的协作式并发原语。每个进程共享一个 `nexio::async::Runtime` 单例，调用线程本身也计入 Worker 数：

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

- 核心入口：`<nexio/nexio.hpp>`（包含 `awaitable.hpp`、`runtime.hpp`、`task.hpp`、`when_any.hpp`）
- 异步 I/O 与定时：`<nexio/async/io.hpp>`、`<nexio/async/sleep.hpp>`

## 组件总览

| 分层 | 组件 | 头文件 | 职责 |
| --- | --- | --- | --- |
| 运行驱动 | `Runtime` | `async/runtime.hpp` | 进程级多线程异步运行时，管理 Worker 启停、协作式取消、收尾排空与错误/异常汇聚。 |
| 运行驱动 | `Loop` | `async/loop.hpp` | 线程本地事件循环，组合 `Scheduler` 与 `Reactor` 驱动协程与 I/O。 |
| 公开原语 | `Task<T>` / `co_awaits` | `async/task.hpp` | 惰性协程任务、结果传递与 `Expected` 错误短路。 |
| 公开原语 | `spawn` | `async/task.hpp` | 向当前线程的 `Loop::current()` 投递独立根任务。 |
| 公开原语 | `when_any` / `Awaitable` | `async/when_any.hpp`、`async/awaitable.hpp` | 多分支并发竞态、结构化取消与等待对象概念约束。 |
| 公开原语 | `FdAwaiter` / `read` / `write` | `async/io.hpp` | 基于 `EPOLLONESHOT` 的非阻塞 fd 等待与读写协程。 |
| 公开原语 | `sleep_for` | `async/sleep.hpp` | 基于 `steady_clock` 的可取消定时等待。 |
| 内部调度 | `Scheduler` / `LocalQueue` / `GlobalQueue` | `async/scheduler.hpp`、`local_queue.hpp`、`global_queue.hpp` | 本地无锁工作窃取队列、共享溢出队列、接续槽与调度预算控制。 |
| 内部调度 | `WorkerRegistry` / `Idle` | `async/worker_registry.hpp`、`async/idle.hpp` | 活跃队列注册、窃取目标选择、搜索限流与休眠/唤醒同步。 |
| 内部事件 | `Reactor` / `Poller` | `async/reactor.hpp`、`async/poller.hpp` | `epoll` 事件多路复用、定时器管理、单调 `WaitId` 与本地/跨线程取消。 |

---

## 核心组件与用法

### `Runtime`

`Runtime::instance().run(task, worker_count = 1)` 阻塞运行直至入口协程完成或任一 Worker 出错：

- **运行约束**：
  - `worker_count` 默认为 `1`，需满足 `Runtime::valid_worker_count`（`>= 1` 且不超过 `std::latch::max()`）；调用线程作为 0 号 Worker 参与调度。
  - 调用线程的 `Loop::current()` 必须空闲（`empty() == true` 且未运行）；传入空 `Task` 返回 `Error::EmptyTask`。
  - 并发或嵌套调用 `run` 返回 `Error::InvalidOperation`；本次运行完全结束后可再次调用。
  - 使用 `Runtime` 时应由它统一驱动全部 `Loop`。独立运行的 `Loop` 也能从共享 `GlobalQueue` 取走任务，但 `Runtime` 退出时只等待自己启动的 Worker。
- **启动、停机与错误/异常传播**：
  - **启动屏障**：所有 Worker 先在所属线程准备 `Loop`（初始化 `epoll` 与 `eventfd`），随后在 `std::latch` 处同步。任一 Worker 初始化失败或线程创建抛异常时，会通知停止并确保已启动线程安全退出，入口协程帧随之回收。
  - **协作式停机与排空**：入口协程结束或任一 Worker 出错时请求停止并等待全部 Worker 退出；出错退出常驻循环的 Worker 只要 `loop.has_work()` 为真（含共享 `GlobalQueue`），会进入 `Drain` 模式将剩余任务收尾并销毁帧。
  - **返回值与异常**：`run` 返回 `util::Expected<>`（不返回入口协程的成功值，仅传递错误码；`Error::Cancelled` 按正常收尾处理）。入口协程未捕获异常、线程创建异常和 Worker 内部异常会在回收全部工作线程后向调用方重新抛出（优先抛出入口协程异常）。
- **HTTP 服务接入**：`http::Server` 通过 `server.loop(4).start()` 复用同一个 `Runtime`，只创建一个监听 socket，监听协程与连接协程均可在各 Worker 间迁移。

### `Task<T>` 与 `co_awaits` 错误短路机制

`Task<T>` 是惰性启动、仅可移动的协程任务：

- **统一等待结果**：`co_await Task<T>` 与 `co_await Task<util::Expected<T>>` 均返回 `util::Expected<T>`（`Task<>` 返回 `util::Expected<>`）。
- **类型约束**：`T`（以及 `Expected<T>` 内部的 `T`）必须为 `void` 或满足 `std::is_nothrow_move_constructible_v`，因为完成回调与 `when_any` 会无异常地移动结果。协程体内部抛出的异常不受此限制，会沿 `co_await` 链向父协程重抛。

#### 双重 `co_await`（`co_awaits`）短路原理

`TaskPromise::await_transform` 对 `util::Expected<T>` 做了专门适配（`ExpectedAwaiter`），实现了类似 Rust `?` 运算符的错误码短路传播：

- **成功路径（零挂起）**：`Expected` 有值时 `await_ready()` 返回 `true`，不触发挂起，直接解包为内部值（右值转发移动，支持只移类型；左值 `Expected<T>&` 保留引用语义；`Expected<>` 返回 `void`）。
- **失败路径（自动短路 + RAII 清理）**：`Expected` 含错误码时 `await_suspend()` 将该错误码直接写入当前协程的返回槽并标记 `TaskState::ShortCircuited`，调度器不再恢复该协程，立即销毁当前协程帧（按逆序析构所有已构造的局部 RAII 对象）并把同一错误码返回给父协程。
- **单重 vs 双重**：
  - 对**同步返回 `util::Expected<T>`** 的函数，写**单重 `co_await`** 即可解包/短路；
  - 对**异步操作**（`Task<T>`、`sleep_for`、`FdAwaiter`、`when_any` 等，其 `co_await` 结果本身是 `util::Expected<T>`），第一重 `co_await` 等待异步完成得到 `Expected`，第二重 `co_await` 对该 `Expected` 解包或短路。`task.hpp` 为此提供宏 `#define co_awaits co_await co_await`。

#### 用法示例

**1. 单重 `co_await`：短路同步 `Expected` 调用**

```cpp
#include <nexio/nexio.hpp>
#include <nexio/tcp/socket.hpp>
#include <nexio/util/unique_fd.hpp>

using namespace nexio;

async::Task<util::Expected<>> prepare_listener(std::uint16_t port) {
    // 任意一步返回错误码时立即短路，已创建的 UniqueFd 随协程帧销毁自动 close
    util::UniqueFd listener{co_await tcp::Socket::socket()};
    co_await tcp::Socket::set_reuse_addr(listener);
    co_await tcp::Socket::bind(listener, tcp::Address{port});
    co_await tcp::Socket::listen(listener);
    co_return {};
}
```

**2. 双重 `co_awaits`：串联异步任务、I/O 与只移返回值**

```cpp
#include <nexio/nexio.hpp>
#include <nexio/async/sleep.hpp>
#include <chrono>
#include <memory>

using namespace nexio;
using namespace std::chrono_literals;

async::Task<std::unique_ptr<int>> load_value() {
    co_awaits async::sleep_for(10ms); // 收到取消时直接短路返回 Error::Cancelled
    co_return std::make_unique<int>(42);
}

async::Task<int> pipeline() {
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

**4. 在错误边界处回退为单重 `co_await` 自行处理**

```cpp
async::Task<> handle_client(int fd) {
    char buf[1024];
    // 不希望把连接错误继续向上短路时，用单重 co_await 拿到 Expected 显式处理
    auto got = co_await async::read(fd, buf, sizeof(buf));
    if (!got || *got == 0) {
        co_return;
    }
    (void)co_await async::write(fd, buf, *got);
}
```

#### 注意事项

- **仅作用于返回 `util::Expected` 的表达式**：自定义 `Awaitable` 若 `await_resume()` 不返回 `util::Expected`，不能使用 `co_awaits`。
- **左值引用语义**：对具名左值 `Expected<T> x` 执行 `auto &ref = co_await x;` 会返回内部对象的引用而不发生拷贝或移动。
- **独立 `spawn` 根任务慎用短路**：根任务经 `co_awaits` 短路出非 `Error::Cancelled` 错误会触发整个 `Runtime` 停机；连接级/后台任务边界应像示例 4 那样使用单重 `co_await` 消化错误。
- **宏作用域**：`co_awaits` 是无前缀宏，请避免在业务代码中将其用作标识符。

### `spawn`

`nexio::async::spawn(Task<T> task, std::stop_token token = {})` 将独立协程投递到当前线程的 `Loop::current()`：

- **仅限本线程投递**：`spawn` 总是写入调用线程的本地队列，不支持从外部线程直接向其他线程投递（调度器在多 Worker 下会自动通过工作窃取平衡负载）。
- **空任务检查**：传入默认构造或已移走的空 `Task` 返回 `Error::EmptyTask`。
- **与 `co_await` 子任务的差异**：
  1. **不自动继承停止令牌**：需要响应停机时，先通过 `co_await async::detail::CurrentStopToken{}` 获取当前令牌再显式传入 `spawn`。
  2. **错误会拉停 Runtime**：独立根任务返回非 `Cancelled` 错误码（包括在内部对失败的 `Expected` 使用 `co_awaits` 短路）会被视为 Worker 故障并触发整个 `Runtime` 停机；连接级或业务级错误应在任务内部处理（参考 `net::Server::serve_client`）。
  3. **异常不跨根任务传播**：独立 `spawn` 任务未捕获的异常会触发 `std::terminate()`。

### `when_any` 与 `Awaitable`

`nexio::async::when_any(args...)` 并发执行多个分支并等待首个完成者，返回 `WhenAnyResult<Ts...>`（即 `util::Expected<std::variant<...>>`，其中 `void` 分支映射为 `std::monostate`）：

- **混合与嵌套**：支持直接传入 `Task<T>`、`sleep_for(...)`、`FdAwaiter`、内层 `when_any(...)` 或任何满足 `async::Awaitable` 的对象；非 `Task` 参数会自动包装为惰性任务。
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

### 事件循环（`Loop`）

通常通过 `Runtime::instance().run(...)` 统一驱动，仅在测试或单线程定制场景下直接操作 `Loop::current()`：

- `prepare()`：初始化当前线程的 `epoll` 与 `eventfd`，幂等；非所属线程调用或运行中重入返回 `Error::InvalidOperation`。
- `run(stop)`：常驻驱动，收到 `stop` 后不再空等，按 `run_until_idle` 语义排空收尾。
- `run_until_idle()`：持续驱动直至无本地就绪任务、无全局就绪任务且无本地待决等待。**注意**：多 `Loop` 并行时，返回瞬间被其他线程窃取的任务可能仍在对端执行。
- `run_once()`：执行一轮 `Reactor::poll` 和至多一轮预算（256 次调度）的就绪任务。
- **`empty()` 与 `has_work()` 的区别**：
  - `empty()` **只检查**当前线程本地就绪队列和本地 Reactor，不受共享 `GlobalQueue` 影响；
  - `has_work()` 同时检查本地就绪队列、共享 `GlobalQueue` 与本地 Reactor（用于停机排空）。

---

## 内部调度与事件机制

### Worker 的职责

| 类型 | 职责 |
| --- | --- |
| `Runtime::Worker` | 在所属线程准备并驱动 `Loop`，记录首个错误码与首个异常，出错时请求停止并按需 `Drain` 收尾。 |
| `Scheduler::WorkerContext` | 在一次 `Loop` 驱动期间向 `WorkerRegistry` 注册本地队列，持有 `Idle::WorkerState`，退出时自动注销。 |
| `Idle::WorkerState` | 记录当前线程是否处于搜索状态，管理阻塞前的休眠登记与唤醒后的状态恢复。 |

### 调度器与队列协作

1. **三层就绪结构**：
   - `run_next_`：单槽本地接续指针，单个子任务或被唤醒的父任务优先走此槽位保持缓存局部性；连续命中达到 `run_next_limit = 3` 且本地队列非空时让出优先级。
   - `LocalQueue`（`WorkStealingQueue<GlobalQueue, 256>`）：256 槽无锁环形队列，通过 64 位 `(steal, head)` 原子游标联合 CAS 保护窃取区间，`head_` 与 `tail_` 按 64 字节缓存行对齐分离；满队溢出半批（128）至 `GlobalQueue`，空队从 `GlobalQueue` 回填至多半批。
   - `GlobalQueue`（`ConcurrentBatchQueue<TaskList>`）：基于侵入式链表 `TaskList` 的共享批量队列。每完成 `global_queue_interval = 61` 次调度抽查一次，防止全局任务饥饿。
2. **固定预算与父子发布顺序**：
   - `Scheduler::run_ready` 每轮最多调度 `budget = 256` 次，用尽后把尚未执行的 `run_next_` 放入本地队列再返回轮询 I/O。
   - `co_await Task` 与 `when_any` 在 `await_suspend` 中通过 `defer_child` 暂存子任务，待父协程真正挂起并将状态置为 `TaskState::Waiting` 后再由 `publish_pending` 发布，从根源上避免子任务在另一线程提前完成并销毁父帧。
3. **窃取与休眠唤醒（`WorkerRegistry` & `Idle`）**：
   - 仅在 `Loop` 驱动期间通过 `WorkerContext` 将 `LocalQueue` 注册进 `WorkerRegistry`，退出时持写锁等待全部窃取者离开。
   - 空闲 Worker 通过 `Idle::WorkerState` 限制并发搜索者数量（`searchers * 2 < worker_count`）。最后一个搜索者进入休眠时先登记进休眠链表并执行 `seq_cst` 屏障，再复查共享队列；发布方入队后同样以 `seq_cst` 屏障配对 `Idle::notify_one()`，保证不会丢失唤醒。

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
4. **不要将独立 `Loop` 与 `Runtime` 混用**：使用 `Runtime` 时由它统一驱动全部 Worker。

## 相关文档

- [http.md](./http.md)：HTTP 层服务端、路由、响应与 SSE 流式推送说明。
- [benchmark.md](./benchmark.md)：固定响应压测说明。
