// potok — a C++20 coroutine runtime for structured concurrency.
// SPDX-License-Identifier: MIT
//
// thread_pool.hpp — a fixed pool of worker threads that run coroutines, plus a
// timer thread for delays.
//
//   co_await pool.schedule();              // resume on a pool thread
//   co_await pool.schedule_after(50ms);    // resume after a delay
//
// Awaiting schedule() suspends the current coroutine and hands its handle to a
// worker, so execution continues off the calling thread. This is the primitive
// that turns lazy tasks into genuinely parallel work.
#ifndef POTOK_THREAD_POOL_HPP
#define POTOK_THREAD_POOL_HPP

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <coroutine>
#include <cstddef>
#include <mutex>
#include <queue>
#include <thread>
#include <vector>

namespace potok {

class static_thread_pool {
public:
    /// Create the pool. `thread_count == 0` uses hardware_concurrency().
    explicit static_thread_pool(std::size_t thread_count = 0);
    ~static_thread_pool();

    static_thread_pool(const static_thread_pool&) = delete;
    static_thread_pool& operator=(const static_thread_pool&) = delete;

    std::size_t thread_count() const noexcept { return workers_.size(); }

    /// Awaitable that resumes the current coroutine on a pool thread.
    struct schedule_awaiter {
        static_thread_pool* pool;
        bool await_ready() const noexcept { return false; }
        void await_suspend(std::coroutine_handle<> h) const noexcept {
            pool->enqueue(h);
        }
        void await_resume() const noexcept {}
    };
    schedule_awaiter schedule() noexcept { return {this}; }

    /// Awaitable that resumes the current coroutine on a pool thread after the
    /// given delay.
    struct schedule_after_awaiter {
        static_thread_pool* pool;
        std::chrono::steady_clock::time_point when;
        bool await_ready() const noexcept {
            return when <= std::chrono::steady_clock::now();
        }
        void await_suspend(std::coroutine_handle<> h) const noexcept {
            pool->enqueue_timer(when, h);
        }
        void await_resume() const noexcept {}
    };
    template <typename Rep, typename Period>
    schedule_after_awaiter schedule_after(std::chrono::duration<Rep, Period> d) noexcept {
        return {this, std::chrono::steady_clock::now() +
                          std::chrono::duration_cast<std::chrono::steady_clock::duration>(d)};
    }

    /// Enqueue a ready coroutine handle to run on a worker (public so other
    /// runtime pieces, like the timer or channels, can wake coroutines here).
    void enqueue(std::coroutine_handle<> h);

private:
    void enqueue_timer(std::chrono::steady_clock::time_point when,
                       std::coroutine_handle<> h);
    void worker_loop();
    void timer_loop();

    struct timer_item {
        std::chrono::steady_clock::time_point when;
        std::coroutine_handle<> handle;
        bool operator>(const timer_item& o) const { return when > o.when; }
    };

    std::vector<std::thread> workers_;
    std::thread timer_thread_;

    std::mutex work_mu_;
    std::condition_variable work_cv_;
    std::queue<std::coroutine_handle<>> work_;

    std::mutex timer_mu_;
    std::condition_variable timer_cv_;
    std::priority_queue<timer_item, std::vector<timer_item>, std::greater<>> timers_;

    std::atomic<bool> stop_{false};
};

}  // namespace potok

#endif  // POTOK_THREAD_POOL_HPP
