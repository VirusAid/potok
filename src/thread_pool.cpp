// potok — thread pool and timer implementation. SPDX-License-Identifier: MIT
#include "potok/thread_pool.hpp"

namespace potok {

static_thread_pool::static_thread_pool(std::size_t thread_count) {
    if (thread_count == 0) {
        thread_count = std::thread::hardware_concurrency();
        if (thread_count == 0) thread_count = 1;
    }
    workers_.reserve(thread_count);
    for (std::size_t i = 0; i < thread_count; ++i)
        workers_.emplace_back([this] { worker_loop(); });
    timer_thread_ = std::thread([this] { timer_loop(); });
}

static_thread_pool::~static_thread_pool() {
    stop_.store(true);
    work_cv_.notify_all();
    timer_cv_.notify_all();
    for (auto& t : workers_)
        if (t.joinable()) t.join();
    if (timer_thread_.joinable()) timer_thread_.join();
}

void static_thread_pool::enqueue(std::coroutine_handle<> h) {
    {
        std::lock_guard<std::mutex> lk(work_mu_);
        work_.push(h);
    }
    work_cv_.notify_one();
}

void static_thread_pool::enqueue_timer(std::chrono::steady_clock::time_point when,
                                       std::coroutine_handle<> h) {
    {
        std::lock_guard<std::mutex> lk(timer_mu_);
        timers_.push({when, h});
    }
    timer_cv_.notify_one();
}

void static_thread_pool::worker_loop() {
    for (;;) {
        std::coroutine_handle<> h;
        {
            std::unique_lock<std::mutex> lk(work_mu_);
            work_cv_.wait(lk, [this] { return stop_.load() || !work_.empty(); });
            if (work_.empty()) {
                if (stop_.load()) return;
                continue;
            }
            h = work_.front();
            work_.pop();
        }
        h.resume();
    }
}

void static_thread_pool::timer_loop() {
    for (;;) {
        std::unique_lock<std::mutex> lk(timer_mu_);
        if (stop_.load()) return;
        if (timers_.empty()) {
            timer_cv_.wait(lk, [this] { return stop_.load() || !timers_.empty(); });
            if (stop_.load()) return;
            continue;
        }
        const auto next = timers_.top().when;
        if (timer_cv_.wait_until(lk, next, [this] { return stop_.load(); })) {
            return;  // woken by shutdown
        }
        // Move out every timer whose deadline has passed, then wake them.
        const auto now = std::chrono::steady_clock::now();
        std::vector<std::coroutine_handle<>> due;
        while (!timers_.empty() && timers_.top().when <= now) {
            due.push_back(timers_.top().handle);
            timers_.pop();
        }
        lk.unlock();
        for (auto h : due) enqueue(h);
    }
}

}  // namespace potok
