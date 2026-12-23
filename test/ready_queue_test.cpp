#include "ready_queue_test.hpp"
#include "vexio/async/local_queue.hpp"
#include "vexio/async/task_list.hpp"
#include "vexio/async/worker_registry.hpp"
#include "vexio/util/concurrent_batch_queue.hpp"
#include "vexio/util/intrusive_queue.hpp"
#include "vexio/util/work_stealing_queue.hpp"
#include <array>
#include <atomic>
#include <barrier>
#include <cstddef>
#include <stop_token>
#include <thread>
#include <unistd.h>
#include <vector>

namespace queue_test {
void test_queue_templates() {
    struct Node {
        Node *next{};
        Node *other{};
    };
    using Batch = vexio::util::IntrusiveQueue<Node, &Node::next>;
    using Shared = vexio::util::ConcurrentBatchQueue<Batch>;
    using Ring = vexio::util::WorkStealingQueue<Shared, 4>;

    std::array<Node, 5> nodes{};
    vexio::util::IntrusiveQueue<Node, &Node::other> independent;
    Shared shared;
    Ring source, destination;
    for (auto &node : nodes) {
        independent.push_back(node);
        source.push(node, shared);
    }
    check(shared.size() == 2 && source.size() == 3, "small ring overflow");
    check(source.steal_into(destination) == &nodes[2] &&
              destination.pop(shared) == &nodes[3] &&
              source.pop(shared) == &nodes[4],
          "small ring steal");
    check(source.pop(shared) == &nodes[0] &&
              destination.pop(shared) == &nodes[1] && shared.empty(),
          "small ring refill");

    independent.append(independent);
    independent.take_half(independent, 2);
    for (auto &node : nodes) {
        check(independent.pop_front() == &node && !node.next && !node.other,
              "intrusive links interfered or remained attached");
    }
    check(independent.empty(), "self transfer corrupted list");
}

void test_task_list() {
    std::array<TaskPromiseBase, 6> tasks;
    TaskList source, batch;
    batch.push_back(tasks[0]);
    for (std::size_t i = 1; i < tasks.size(); ++i) {
        source.push_back(tasks[i]);
    }
    source.take_half(batch, 2);
    check(batch.size() == 3 && source.size() == 3, "wrong split size");
    source.take_half(batch, 3);
    check(batch.size() == 5 && source.size() == 1, "wrong odd split");
    batch.append(source);
    check(source.empty() && batch.size() == tasks.size(), "wrong splice");
    for (auto &task : tasks) {
        check(batch.pop_front() == &task, "splice lost FIFO order");
    }
    source.push_back(tasks[0]);
    source.take_half(batch, 1);
    check(source.empty() && batch.pop_front() == &tasks[0] && batch.empty(),
          "stale links after list reuse");
}

void test_overflow_and_refill() {
    static_assert(LocalQueue::capacity == 256);
    std::array<TaskPromiseBase, 513> tasks;
    LocalQueue local;
    GlobalQueue global;
    for (std::size_t i = 0; i < 256; ++i) {
        local.push(tasks[i], global);
    }
    check(local.size() == 256 && global.size() == 0, "premature overflow");
    local.push(tasks[256], global);
    check(local.size() == 129 && global.size() == 128, "wrong spill size");

    // Spill twice more before draining either queue.
    for (std::size_t i = 257; i < tasks.size(); ++i) {
        local.push(tasks[i], global);
    }
    check(local.size() == 129 && global.size() == 384,
          "repeated spills lost tasks");
    auto expect_range = [&](std::size_t begin, std::size_t end) {
        for (auto i = begin; i < end; ++i) {
            check(local.pop(global) == &tasks[i], "wrong queue order");
        }
    };
    expect_range(384, 513);
    expect_range(0, 1);
    check(local.size() == 127 && global.size() == 256, "refill exceeded cap");
    expect_range(1, 257);
    check(local.size() == 63 && global.size() == 64, "wrong even refill");
    expect_range(257, 384);
    check(!local.pop(global) && local.empty() && global.empty(),
          "queues did not drain");

    for (std::size_t i = 0; i < 3; ++i) {
        global.push_back(tasks[i]);
    }
    expect_range(0, 1);
    check(local.size() == 1 && global.size() == 1, "wrong odd refill");
    expect_range(1, 3);

    global.push_back(tasks[0]);
    global.push_back(tasks[1]);
    check(global.pop_front() == &tasks[0] && global.pop_front() == &tasks[1],
          "wrong global order before reuse");
    global.push_back(tasks[0]);
    check(local.pop(global) == &tasks[0] && !local.pop(global),
          "reused task retained a stale link");
    global.push_back(tasks[2]);
    check(local.pop(global) == &tasks[2], "global tail did not reset");
}

void test_steal() {
    constexpr auto capacity = LocalQueue::capacity;
    std::array<TaskPromiseBase, capacity * 2> tasks;
    LocalQueue src, dst;
    GlobalQueue global;
    check(!src.steal_into(dst), "stole from an empty queue");
    src.push(tasks[0], global);
    check(!src.steal_into(src), "stole from own queue");
    check(src.steal_into(dst) == &tasks[0] && src.empty() && dst.empty(),
          "single steal must return the task directly");

    // Advance both rings so the next batch wraps in both src and dst.
    for (std::size_t i = 1; i < capacity - 2; ++i) {
        src.push(tasks[i], global);
        check(src.pop(global) == &tasks[i], "advance source");
        dst.push(tasks[i], global);
        check(dst.pop(global) == &tasks[i], "advance destination");
    }
    for (std::size_t i = 0; i < 9; ++i) {
        src.push(tasks[i], global);
    }
    check(src.steal_into(dst) == &tasks[0] && src.size() == 4 &&
              dst.size() == 4,
          "odd steal did not round up");
    for (std::size_t i = 1; i < 9; ++i) {
        check((i < 5 ? dst : src).pop(global) == &tasks[i],
              "wrong task after wrapped steal");
    }

    for (std::size_t i = 0; i < capacity; ++i) {
        src.push(tasks[i], global);
    }
    for (std::size_t i = 0; i <= capacity / 2; ++i) {
        dst.push(tasks[capacity + i], global);
    }
    check(!src.steal_into(dst) && src.size() == capacity &&
              dst.size() == capacity / 2 + 1,
          "steal into a crowded destination changed a queue");
    check(dst.pop(global) == &tasks[capacity], "wrong destination head");
    check(src.steal_into(dst) == &tasks[0] && src.size() == capacity / 2 &&
              dst.size() == capacity - 1,
          "full batch did not fit");
    for (std::size_t i = 1; i <= capacity / 2; ++i) {
        check(dst.pop(global) == &tasks[capacity + i], "overwrote destination");
    }
    for (std::size_t i = 1; i < capacity; ++i) {
        check((i < capacity / 2 ? dst : src).pop(global) == &tasks[i],
              "wrong task after full batch steal");
    }
    check(src.empty() && dst.empty() && global.empty(), "leftover tasks");
}

void test_single_victim() {
    WorkerRegistry registry;
    LocalQueue local, busy, idle;
    WorkerRegistry::Registration self{registry, local};
    WorkerRegistry::Registration first{registry, busy};
    WorkerRegistry::Registration second{registry, idle};

    GlobalQueue global;
    TaskPromiseBase task;
    busy.push(task, global);
    unsigned hits = 0, misses = 0;
    for (int i = 0; i < 64; ++i) {
        if (auto *stolen = registry.steal(local)) {
            check(stolen == &task && busy.empty(), "wrong steal target");
            busy.push(task, global);
            ++hits;
        } else {
            check(busy.size() == 1, "miss changed the other queue");
            ++misses;
        }
    }
    check(hits && misses, "steal did not stop at the selected queue");
    check(busy.pop(global) == &task, "lost task after single-victim steal");
}

void test_concurrent_steal() {
    struct Item : TaskPromiseBase {
        std::size_t id{};
        std::atomic<bool> seen{false};
    };
    constexpr std::size_t count = LocalQueue::capacity * 256;
    constexpr std::size_t initial = LocalQueue::capacity * 4;
    std::vector<Item> items(count);
    LocalQueue local;
    GlobalQueue global;
    auto submit = [&](std::size_t i) {
        items[i].id = i;
        local.push(items[i], global);
    };
    auto consume = [&](TaskPromiseBase *task) {
        auto &item = *static_cast<Item *>(task);
        check(item.id < count && &item == &items[item.id],
              "unpublished task data");
        check(!item.seen.exchange(true, std::memory_order_relaxed),
              "concurrent steal returned a task twice");
    };

    // Start with a full ring and a backlog that only the owner can refill from.
    for (std::size_t i = 0; i < initial; ++i) {
        submit(i);
    }
    std::array<std::jthread, 4> thieves;
    std::barrier start{static_cast<std::ptrdiff_t>(thieves.size() + 1)};
    for (auto &thread : thieves) {
        thread = std::jthread([&](std::stop_token stop) {
            LocalQueue dst;
            GlobalQueue backlog;
            start.arrive_and_wait();
            while (!stop.stop_requested()) {
                if (auto *task = local.steal_into(dst)) {
                    consume(task);
                    while (auto *next = dst.pop(backlog)) {
                        consume(next);
                    }
                } else {
                    std::this_thread::yield();
                }
                check(local.size() <= LocalQueue::capacity,
                      "invalid queue size");
            }
        });
    }
    start.arrive_and_wait();
    while (!local.empty()) {
        std::this_thread::yield();
    }
    check(global.size() == initial - LocalQueue::capacity,
          "remote consumer drained the global queue");

    // Race push, spill, pop and refill against concurrent reservations.
    for (std::size_t i = initial; i < count; ++i) {
        submit(i);
        if (i % 8 == 0) {
            if (auto *task = local.pop(global)) {
                consume(task);
            }
        }
    }
    while (auto *task = local.pop(global)) {
        consume(task);
    }
    for (auto &thread : thieves) {
        thread.request_stop();
        thread.join();
    }
    check(local.empty() && global.empty(), "concurrent drain left tasks");
    for (auto &item : items) {
        check(item.seen.load(std::memory_order_relaxed), "lost task");
    }
}

void test_shared_batches() {
    constexpr auto per_thread = 8192u;
    constexpr auto workers = 4u;
    struct Item : TaskPromiseBase {
        std::atomic<bool> seen{false};
    };
    std::vector<Item> items(per_thread * workers);
    GlobalQueue global;
    std::array<LocalQueue, workers> locals;
    std::array<std::jthread, workers> threads;
    std::barrier start{workers};
    auto consume = [](TaskPromiseBase *task) {
        check(!static_cast<Item *>(task)->seen.exchange(true),
              "duplicate global task");
    };
    for (std::size_t i = 0; i < workers; ++i) {
        threads[i] = std::jthread([&, i] {
            auto &local = locals[i];
            start.arrive_and_wait();
            for (std::size_t n = 0; n < per_thread; ++n) {
                local.push(items[per_thread * i + n], global);
                if (n % 3 == 0) {
                    if (auto *task = global.pop_front()) {
                        consume(task);
                    }
                }
            }
            while (auto *task = local.pop(global)) {
                consume(task);
            }
        });
    }
    for (auto &thread : threads) {
        thread.join();
    }
    check(global.empty(), "global backlog after drain");
    for (auto &item : items) {
        check(item.seen.load(), "missing global task");
    }
}

void test_mixed_overflow() {
    std::array<TaskPromiseBase, LocalQueue::capacity + 1> tasks;
    LocalQueue local;
    GlobalQueue global;
    tasks[0].state = async::detail::TaskState::Ready;
    tasks[1].completion.context = &tasks[0];
    tasks[2].state = async::detail::TaskState::Ready;
    tasks[2].completion.context = &tasks[1];
    for (auto &task : tasks) {
        local.push(task, global);
    }
    check(global.size() == LocalQueue::capacity / 2, "wrong spill size");
    for (std::size_t i = 0; i < LocalQueue::capacity / 2; ++i) {
        check(global.pop_front() == &tasks[i],
              "task state or completion context changed spill order");
    }
}

} // namespace queue_test

int main() {
    using namespace queue_test;
    ::alarm(10);
    test_queue_templates();
    test_task_list();
    test_overflow_and_refill();
    test_steal();
    test_single_victim();
    test_concurrent_steal();
    test_shared_batches();
    test_mixed_overflow();
    run_scheduler_tests();
    run_idle_tests();
}
