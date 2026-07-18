// potok — a C++20 coroutine runtime for structured concurrency.
// SPDX-License-Identifier: MIT
//
// async_event.hpp — a manual-reset event that coroutines can await. Awaiting an
// unset event suspends the coroutine; set() resumes every waiter. Once set it
// stays set (waiters awaiting later continue immediately) until reset(). Safe to
// signal from any thread.
#ifndef POTOK_ASYNC_EVENT_HPP
#define POTOK_ASYNC_EVENT_HPP

#include <coroutine>
#include <mutex>
#include <vector>

namespace potok {

class async_manual_reset_event {
public:
    explicit async_manual_reset_event(bool initially_set = false)
        : set_(initially_set) {}

    async_manual_reset_event(const async_manual_reset_event&) = delete;
    async_manual_reset_event& operator=(const async_manual_reset_event&) = delete;

    bool is_set() const {
        std::lock_guard<std::mutex> lk(m_);
        return set_;
    }

    void set() {
        std::vector<std::coroutine_handle<>> to_resume;
        {
            std::lock_guard<std::mutex> lk(m_);
            if (set_) return;
            set_ = true;
            to_resume.swap(waiters_);
        }
        for (auto h : to_resume) h.resume();
    }

    void reset() {
        std::lock_guard<std::mutex> lk(m_);
        set_ = false;
    }

    struct awaiter {
        async_manual_reset_event* event;
        bool await_ready() const noexcept { return false; }
        bool await_suspend(std::coroutine_handle<> h) const {
            std::lock_guard<std::mutex> lk(event->m_);
            if (event->set_) return false;  // already set: don't suspend
            event->waiters_.push_back(h);
            return true;
        }
        void await_resume() const noexcept {}
    };

    awaiter operator co_await() noexcept { return awaiter{this}; }

private:
    mutable std::mutex m_;
    bool set_;
    std::vector<std::coroutine_handle<>> waiters_;
};

}  // namespace potok

#endif  // POTOK_ASYNC_EVENT_HPP
