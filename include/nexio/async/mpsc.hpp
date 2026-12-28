#pragma once

#include "nexio/async/loop.hpp"
#include "nexio/async/task_list.hpp"
#include "nexio/util/expected.hpp"
#include "nexio/util/logger.hpp"
#include "nexio/util/noncopyable.hpp"
#include <coroutine>
#include <cstddef>
#include <memory>
#include <mutex>
#include <optional>
#include <stop_token>
#include <type_traits>
#include <utility>
#include <vector>

namespace nexio::async::mpsc {
namespace detail {
using async::detail::current_scheduler;
using async::detail::TaskList;
using async::detail::TaskPromiseBase;
using util::Error;

template <typename T>
struct State : util::noncopyable {
    static_assert(std::is_nothrow_move_constructible_v<T>);

    explicit State(std::size_t capacity) : slots(capacity) {
    }

    // send 和 recv 指向当前操作的存储。wait_readable 不需要数据槽。
    // task 非空表示节点已登记，只有在锁内摘下它的一方可以唤醒任务。
    struct Node {
        T *send{};
        std::optional<T> *recv{};
        Error error{Error::Success};
        TaskPromiseBase *task{};
        Node **prev{};
        Node *next{};
    };

    // 同步操作只尝试一次。异步操作在延迟登记时传入 waiter，锁内复查后再入队。
    bool attempt(Node &node,
                 const std::stop_token &token = {},
                 TaskPromiseBase *waiter = nullptr) noexcept {
        TaskPromiseBase *ready{};
        {
            std::lock_guard lock(mutex);
            if (token.stop_requested()) {
                node.error = Error::Cancelled;
            } else if (!transfer(node, ready)) {
                if (waiter) {
                    link(node, *waiter);
                }
                return false;
            }
        }
        if (ready) {
            current_scheduler().wake_waiter(*ready);
        }
        return true;
    }

    util::Expected<> try_now(Node node) noexcept {
        if (!attempt(node)) {
            return util::Unexpected{util::make_error_code(
                node.send ? Error::ChannelFull : Error::ChannelEmpty)};
        }
        if (node.error != Error::Success) {
            return util::Unexpected{util::make_error_code(node.error)};
        }
        return {};
    }

    void cancel(Node &node) noexcept {
        TaskPromiseBase *ready;
        {
            std::lock_guard lock(mutex);
            if (!node.task) {
                return;
            }
            ready = unlink(node, Error::Cancelled);
        }
        current_scheduler().wake_waiter(*ready);
    }

    void close(bool discard = false) noexcept {
        TaskList ready;
        // 未读消息可能持有其他端点，在释放通道锁后再析构。
        std::vector<std::optional<T>> discarded;
        {
            std::lock_guard lock(mutex);
            closed = true;
            if (discard) {
                discarded.swap(slots);
                size = 0;
            }
            if (reader) {
                ready.push_back(*unlink(*reader));
            }
            while (head) {
                ready.push_back(*unlink(*head, Error::ChannelClosed));
            }
        }
        if (!ready.empty()) {
            current_scheduler().wake_waiters(ready);
        }
    }

    bool is_closed() noexcept {
        std::lock_guard lock(mutex);
        return closed;
    }

  private:
    // 在锁内完成消息交接。ready 只保存需要在解锁后唤醒的对端。
    bool transfer(Node &node, TaskPromiseBase *&ready) noexcept {
        if (node.send) {
            if (closed) {
                node.error = Error::ChannelClosed;
                return true;
            }
            if (size == slots.size()) {
                return false;
            }
            // 仅 recv 接收直送消息，等可读时消息留在队列中。
            if (reader && reader->recv) {
                reader->recv->emplace(std::move(*node.send));
            } else {
                push(*node.send);
            }
            if (reader) {
                ready = unlink(*reader);
            }
            return true;
        }

        if (reader) {
            node.error = Error::AlreadyStarted;
            return true;
        }
        if (!size) {
            return closed;
        }
        if (node.recv) {
            node.recv->emplace(std::move(*slots[first]));
            slots[first].reset();
            first = (first + 1) % slots.size();
            --size;
            // 同一临界区直接补位，后来的发送者无法抢走容量。
            if (head) {
                push(*head->send);
                ready = unlink(*head);
            }
        }
        return true;
    }

    void link(Node &node, TaskPromiseBase &task) noexcept {
        node.task = &task;
        current_scheduler().begin_wait();
        if (node.send) {
            node.prev = tail;
            *tail = &node;
            tail = &node.next;
        } else {
            reader = &node;
        }
    }

    TaskPromiseBase *unlink(Node &node,
                            Error result = Error::Success) noexcept {
        if (node.send) {
            *node.prev = node.next;
            if (node.next) {
                node.next->prev = node.prev;
            } else {
                tail = node.prev;
            }
        } else {
            reader = nullptr;
        }
        node.error = result;
        return std::exchange(node.task, nullptr);
    }

    void push(T &value) noexcept {
        slots[(first + size) % slots.size()].emplace(std::move(value));
        ++size;
    }

    std::mutex mutex;
    std::vector<std::optional<T>> slots;
    std::size_t first{};
    std::size_t size{};
    bool closed{};
    Node *reader{};
    Node *head{};
    Node **tail{&head};
};

// Sender 副本和未完成的 send 共同持有发送端。最后一个引用释放时关闭写入。
template <typename T>
struct Senders {
    explicit Senders(std::shared_ptr<State<T>> state)
        : state(std::move(state)) {
    }

    ~Senders() {
        state->close();
    }

    std::shared_ptr<State<T>> state;
};

enum class Op { Send, Recv, Readable };

template <typename T, Op op>
struct Operation {
    struct Empty {};
    using Owner = std::conditional_t<op == Op::Send, Senders<T>, State<T>>;
    using Result = std::conditional_t<op == Op::Recv, std::optional<T>, void>;

    std::shared_ptr<Owner> owner;
    [[no_unique_address]] std::conditional_t<op == Op::Send, T, Empty>
        message{};

    // when_any 可移动 Operation，等待节点和接收槽仅在 co_await 时构造。
    struct Waiter : util::noncopyable {
        explicit Waiter(Operation &&input) noexcept
            : operation(std::move(input)) {
            if constexpr (op == Op::Send) {
                node.send = std::addressof(operation.message);
            } else if constexpr (op == Op::Recv) {
                node.recv = &value;
            }
        }

        State<T> &state() const noexcept {
            if constexpr (op == Op::Send) {
                return *operation.owner->state;
            } else {
                return *operation.owner;
            }
        }

        struct Cancel {
            Waiter &waiter;

            void operator()() const noexcept {
                waiter.state().cancel(waiter.node);
            }
        };

        bool await_ready() const noexcept {
            return false;
        }

        template <typename P>
        bool await_suspend(std::coroutine_handle<P> caller) noexcept {
            if constexpr (op == Op::Send) {
                if (!operation.owner) {
                    node.error = Error::ChannelClosed;
                    return false;
                }
            }
            if (state().attempt(node, caller.promise().token)) {
                return false;
            }
            current_scheduler().defer_wait(*this);
            return true;
        }

        void commit_wait(TaskPromiseBase &caller) noexcept {
            // 注册可能同步触发取消。随后在通道锁下复查令牌和队列。
            if (caller.token.stop_possible()) {
                on_stop.emplace(caller.token, Cancel{*this});
            }
            if (state().attempt(node, caller.token, &caller)) {
                current_scheduler().wake(caller);
            }
        }

        util::Expected<Result> await_resume() noexcept {
            on_stop.reset();
            if (node.error != Error::Success) {
                return util::Unexpected{util::make_error_code(node.error)};
            }
            if constexpr (op == Op::Recv) {
                return std::move(value);
            } else {
                return {};
            }
        }

        Operation operation;
        [[no_unique_address]] std::conditional_t<op == Op::Recv, Result, Empty>
            value;
        typename State<T>::Node node;
        std::optional<std::stop_callback<Cancel>> on_stop;
    };

    auto operator co_await() && noexcept {
        return Waiter{std::move(*this)};
    }
};
} // namespace detail

template <typename T>
[[nodiscard]] auto channel(std::size_t capacity);

template <typename T>
class Sender {
    friend auto channel<T>(std::size_t);

    explicit Sender(std::shared_ptr<detail::State<T>> state)
        : senders_(std::make_shared<detail::Senders<T>>(std::move(state))) {
    }

  public:
    [[nodiscard]] auto send(T value) const noexcept {
        return detail::Operation<T, detail::Op::Send>{senders_,
                                                      std::move(value)};
    }

    // 仅发送成功时移动 value。
    [[nodiscard]] util::Expected<> try_send(T &&value) const noexcept {
        if (!senders_) {
            return util::Unexpected{
                util::make_error_code(util::Error::ChannelClosed)};
        }
        return senders_->state->try_now({.send = std::addressof(value)});
    }

    // 仅释放当前发送端，其他副本和已创建的 send 仍可使用。
    void reset() noexcept {
        senders_.reset();
    }

    [[nodiscard]] bool is_closed() const noexcept {
        return !senders_ || senders_->state->is_closed();
    }

  private:
    std::shared_ptr<detail::Senders<T>> senders_;
};

template <typename T>
class Receiver {
    friend auto channel<T>(std::size_t);

    explicit Receiver(std::shared_ptr<detail::State<T>> state) noexcept
        : state_(std::move(state)) {
    }

  public:
    Receiver(const Receiver &) = delete;
    Receiver(Receiver &&) noexcept = default;

    Receiver &operator=(Receiver other) noexcept {
        state_.swap(other.state_);
        return *this;
    }

    ~Receiver() {
        if (state_) {
            state_->close(/*discard=*/true);
        }
    }

    [[nodiscard]] auto recv() noexcept {
        return detail::Operation<T, detail::Op::Recv>{state_};
    }

    // 可读或已关闭时完成，不取出消息。可安全地与 when_any 组合。
    [[nodiscard]] auto wait_readable() noexcept {
        return detail::Operation<T, detail::Op::Readable>{state_};
    }

    // 开放但暂时为空返回 ChannelEmpty，关闭且已排空返回 nullopt。
    [[nodiscard]] util::Expected<std::optional<T>> try_recv() noexcept {
        std::optional<T> result;
        if (auto status = state_->try_now({.recv = &result}); !status) {
            return util::Unexpected{status.error()};
        }
        return result;
    }

    void close() noexcept {
        state_->close();
    }

    [[nodiscard]] bool is_closed() const noexcept {
        return state_->is_closed();
    }

  private:
    std::shared_ptr<detail::State<T>> state_;
};

template <typename T>
[[nodiscard]] auto channel(std::size_t capacity) {
    NEXIO_ASSERT(capacity > 0, "mpsc channel capacity must be positive");
    auto state = std::make_shared<detail::State<T>>(capacity);
    return std::pair{Sender<T>{state}, Receiver<T>{std::move(state)}};
}
} // namespace nexio::async::mpsc
