// potok — functional test suite for the coroutine runtime: task/sync_wait,
// thread pool + timers, when_all, async mutex/event, channel, generator.
// Returns a non-zero code on any failure. SPDX-License-Identifier: MIT
#include <atomic>
#include <chrono>
#include <cstdio>
#include <stdexcept>
#include <string>
#include <vector>

#include "potok/potok.hpp"

using namespace potok;
using namespace std::chrono_literals;

static int g_failed = 0, g_total = 0;
static void check(bool cond, const char* name) {
    ++g_total;
    std::printf(cond ? "  [ok]   %s\n" : "  [FAIL] %s\n", name);
    if (!cond) ++g_failed;
}

// --- task / sync_wait ------------------------------------------------------

static task<int> add(int a, int b) { co_return a + b; }
static task<int> chained() {
    int a = co_await add(2, 3);
    int b = co_await add(a, 10);
    co_return b;
}
static task<int> boom() {
    throw std::runtime_error("boom");
    co_return 0;
}

static void test_task() {
    std::printf("task / sync_wait:\n");
    check(sync_wait(add(2, 3)) == 5, "co_return value");
    check(sync_wait(chained()) == 15, "awaiting nested tasks");
    bool threw = false;
    try {
        sync_wait(boom());
    } catch (const std::runtime_error& e) {
        threw = std::string(e.what()) == "boom";
    }
    check(threw, "exception propagates through sync_wait");
}

// --- thread pool -----------------------------------------------------------

static task<std::thread::id> where(static_thread_pool& p) {
    co_await p.schedule();
    co_return std::this_thread::get_id();
}
static task<int> after_delay(static_thread_pool& p) {
    auto start = std::chrono::steady_clock::now();
    co_await p.schedule_after(40ms);
    auto elapsed = std::chrono::steady_clock::now() - start;
    co_return static_cast<int>(
        std::chrono::duration_cast<std::chrono::milliseconds>(elapsed).count());
}

static void test_thread_pool() {
    std::printf("thread pool:\n");
    static_thread_pool pool(4);
    auto tid = sync_wait(where(pool));
    check(tid != std::this_thread::get_id(), "schedule() moves off the caller thread");
    int ms = sync_wait(after_delay(pool));
    check(ms >= 35, "schedule_after waits at least the delay");
}

// --- when_all --------------------------------------------------------------

static task<int> square_on(static_thread_pool& p, int x) {
    co_await p.schedule();
    co_return x * x;
}
static task<int> sum_of_squares(static_thread_pool& p, int n) {
    std::vector<task<int>> tasks;
    for (int i = 1; i <= n; ++i) tasks.push_back(square_on(p, i));
    std::vector<int> results = co_await when_all(std::move(tasks));
    int s = 0;
    for (int r : results) s += r;
    co_return s;
}
static task<std::string> greet(static_thread_pool& p) {
    co_await p.schedule();
    co_return std::string("hello");
}
static task<int> forty_two(static_thread_pool& p) {
    co_await p.schedule();
    co_return 42;
}
static task<std::tuple<std::string, int>> heterogeneous(static_thread_pool& p) {
    co_return co_await when_all(greet(p), forty_two(p));
}

static void test_when_all() {
    std::printf("when_all:\n");
    static_thread_pool pool(4);
    // 1^2 + ... + 10^2 = 385
    check(sync_wait(sum_of_squares(pool, 10)) == 385, "vector<task<int>> concurrent");
    auto tup = sync_wait(heterogeneous(pool));
    check(std::get<0>(tup) == "hello" && std::get<1>(tup) == 42, "variadic tuple result");
}

// --- async_mutex -----------------------------------------------------------

static task<void> incr_worker(static_thread_pool& p, async_mutex& mx, int& counter,
                              int iters) {
    for (int i = 0; i < iters; ++i) {
        co_await p.schedule();
        auto guard = co_await mx.lock();
        ++counter;  // protected critical section
    }
}
static task<int> mutex_stress(static_thread_pool& p) {
    async_mutex mx;
    int counter = 0;
    const int workers = 8, iters = 500;
    std::vector<task<void>> ts;
    for (int i = 0; i < workers; ++i) ts.push_back(incr_worker(p, mx, counter, iters));
    co_await when_all(std::move(ts));
    co_return counter;
}

static void test_async_mutex() {
    std::printf("async_mutex:\n");
    static_thread_pool pool(4);
    check(sync_wait(mutex_stress(pool)) == 8 * 500, "no lost updates under contention");
}

// --- async_event -----------------------------------------------------------

static task<void> await_event(async_manual_reset_event& ev, int& out) {
    co_await ev;
    out = 42;
}
static task<void> set_event_later(static_thread_pool& p,
                                  async_manual_reset_event& ev) {
    co_await p.schedule_after(20ms);
    ev.set();
}
static task<int> event_test(static_thread_pool& p) {
    async_manual_reset_event ev;
    int out = 0;
    std::vector<task<void>> ts;
    ts.push_back(await_event(ev, out));
    ts.push_back(set_event_later(p, ev));
    co_await when_all(std::move(ts));
    co_return out;
}

static void test_async_event() {
    std::printf("async_event:\n");
    static_thread_pool pool(4);
    check(sync_wait(event_test(pool)) == 42, "waiter resumes when event is set");
}

// --- channel ---------------------------------------------------------------

static task<void> producer(static_thread_pool& p, channel<int>& ch, int n) {
    co_await p.schedule();
    for (int i = 0; i < n; ++i) co_await ch.send(i);
    ch.close();
}
static task<void> consumer(static_thread_pool& p, channel<int>& ch, long& sum,
                           int& count) {
    co_await p.schedule();
    while (true) {
        std::optional<int> v = co_await ch.recv();
        if (!v) break;
        sum += *v;
        ++count;
    }
}
static task<long> pipe(static_thread_pool& p, int n) {
    channel<int> ch(4);
    long sum = 0;
    int count = 0;
    std::vector<task<void>> ts;
    ts.push_back(producer(p, ch, n));
    ts.push_back(consumer(p, ch, sum, count));
    co_await when_all(std::move(ts));
    // n items consumed; sum of 0..n-1
    if (count != n) co_return -1;
    co_return sum;
}

static void test_channel() {
    std::printf("channel:\n");
    static_thread_pool pool(4);
    const int n = 1000;
    long expected = static_cast<long>(n) * (n - 1) / 2;  // 0 + 1 + ... + (n-1)
    check(sync_wait(pipe(pool, n)) == expected, "producer/consumer over a channel");
}

// --- generator -------------------------------------------------------------

static generator<int> range(int n) {
    for (int i = 0; i < n; ++i) co_yield i;
}
static generator<int> squares() {
    for (int i = 1;; ++i) co_yield i * i;  // infinite
}

static void test_generator() {
    std::printf("generator:\n");
    int sum = 0, cnt = 0;
    for (int x : range(5)) {
        sum += x;
        ++cnt;
    }
    check(cnt == 5 && sum == 0 + 1 + 2 + 3 + 4, "finite range");

    int total = 0, taken = 0;
    for (int sq : squares()) {
        total += sq;
        if (++taken == 5) break;  // 1+4+9+16+25
    }
    check(total == 55, "infinite generator consumed lazily");
}

int main() {
    std::printf("== potok test suite ==\n\n");
    test_task();
    test_thread_pool();
    test_when_all();
    test_async_mutex();
    test_async_event();
    test_channel();
    test_generator();

    std::printf("\n%d/%d checks passed.\n", g_total - g_failed, g_total);
    if (g_failed) {
        std::printf("FAILED: %d\n", g_failed);
        return 1;
    }
    std::printf("All tests passed.\n");
    return 0;
}
