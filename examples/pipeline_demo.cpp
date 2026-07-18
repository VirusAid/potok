// potok — example: a concurrent producer/consumer pipeline plus a fan-out of
// parallel work joined with when_all. SPDX-License-Identifier: MIT
#include <cstdio>
#include <string>
#include <vector>

#include "potok/potok.hpp"

using namespace potok;
using namespace std::chrono_literals;

// Fan-out: run N independent computations in parallel on the pool.
static task<int> work_item(static_thread_pool& pool, int x) {
    co_await pool.schedule();               // run on a worker thread
    co_await pool.schedule_after(10ms);     // pretend it takes a while
    co_return x * x;
}

static task<int> fan_out(static_thread_pool& pool) {
    std::vector<task<int>> items;
    for (int i = 1; i <= 8; ++i) items.push_back(work_item(pool, i));
    std::vector<int> results = co_await when_all(std::move(items));  // join
    int total = 0;
    for (int r : results) total += r;
    co_return total;
}

// Pipeline: a producer feeds a bounded channel; a consumer drains it.
static task<void> produce(static_thread_pool& pool, channel<std::string>& ch) {
    co_await pool.schedule();
    for (int i = 0; i < 5; ++i) co_await ch.send("msg#" + std::to_string(i));
    ch.close();
}
static task<void> consume(static_thread_pool& pool, channel<std::string>& ch) {
    co_await pool.schedule();
    while (auto msg = co_await ch.recv()) std::printf("  received %s\n", msg->c_str());
}
static task<void> pipeline(static_thread_pool& pool) {
    channel<std::string> ch(2);  // small buffer -> real back-pressure
    std::vector<task<void>> both;
    both.push_back(produce(pool, ch));
    both.push_back(consume(pool, ch));
    co_await when_all(std::move(both));
}

int main() {
    static_thread_pool pool(4);

    std::printf("fan-out of 8 parallel tasks:\n");
    int sum = sync_wait(fan_out(pool));
    std::printf("  sum of squares 1..8 = %d\n\n", sum);

    std::printf("producer/consumer pipeline:\n");
    sync_wait(pipeline(pool));

    std::printf("\ndone.\n");
    return 0;
}
