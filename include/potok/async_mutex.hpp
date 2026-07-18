// potok — a C++20 coroutine runtime for structured concurrency.
// SPDX-License-Identifier: MIT
//
// async_mutex.hpp — a mutex whose lock operation is co_awaited instead of
// blocking the thread. A coroutine that cannot acquire the lock suspends; when
// the holder unlocks, the next waiter is resumed. Awaiting lock() yields an RAII
// guard that unlocks on scope exit.
//
//   {
//     auto guard = co_await mutex.lock();
//     ... critical section ...
//   }  // unlocked here
#ifndef POTOK_ASYNC_MUTEX_HPP
#define POTOK_ASYNC_MUTEX_HPP

#include <coroutine>
#include <mutex>
#include <queue>
#include <utility>

namespace potok {

class async_mutex;

/// RAII guard returned by co_await mutex.lock(). Unlocks on destruction.
class async_mutex_lock {
public:
    explicit async_mutex_lock(async_mutex* m) noexcept : mutex_(m) {}
    async_mutex_lock(async_mutex_lock&& o) noexcept
        : mutex_(std::exchange(o.mutex_, nullptr)) {}
    async_mutex_lock& operator=(async_mutex_lock&&) = delete;
    async_mutex_lock(const async_mutex_lock&) = delete;
    ~async_mutex_lock();

private:
    async_mutex* mutex_;
};

class async_mutex {
public:
    async_mutex() = default;
    async_mutex(const async_mutex&) = delete;
    async_mutex& operator=(const async_mutex&) = delete;

    /// Try to acquire without suspending. Returns true on success.
    bool try_lock() {
        std::lock_guard<std::mutex> lk(m_);
        if (locked_) return false;
        locked_ = true;
        return true;
    }

    struct lock_awaiter {
        async_mutex* mutex;
        bool await_ready() const noexcept { return false; }
        bool await_suspend(std::coroutine_handle<> h) const {
            std::lock_guard<std::mutex> lk(mutex->m_);
            if (!mutex->locked_) {
                mutex->locked_ = true;
                return false;  // acquired without suspending
            }
            mutex->waiters_.push(h);
            return true;
        }
        async_mutex_lock await_resume() const noexcept {
            return async_mutex_lock{mutex};
        }
    };

    /// co_await this to acquire the lock; yields an async_mutex_lock guard.
    lock_awaiter lock() noexcept { return lock_awaiter{this}; }

    /// Release the lock, resuming the next waiter (ownership passes to it).
    void unlock() {
        std::coroutine_handle<> next;
        {
            std::lock_guard<std::mutex> lk(m_);
            if (!waiters_.empty()) {
                next = waiters_.front();
                waiters_.pop();  // keep locked_ == true: ownership transferred
            } else {
                locked_ = false;
            }
        }
        if (next) next.resume();
    }

private:
    std::mutex m_;
    bool locked_ = false;
    std::queue<std::coroutine_handle<>> waiters_;
};

inline async_mutex_lock::~async_mutex_lock() {
    if (mutex_) mutex_->unlock();
}

}  // namespace potok

#endif  // POTOK_ASYNC_MUTEX_HPP
