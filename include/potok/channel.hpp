// potok — a C++20 coroutine runtime for structured concurrency.
// SPDX-License-Identifier: MIT
//
// channel.hpp — a bounded, multi-producer / multi-consumer queue that
// coroutines communicate through.
//
//   co_await ch.send(x);                 // suspends if the buffer is full
//   std::optional<T> v = co_await ch.recv();  // suspends if empty; nullopt once
//                                             // the channel is closed and drained
//
// A capacity of 0 makes it a rendezvous channel: each send is handed straight to
// a waiting receiver. Safe to use from multiple threads.
#ifndef POTOK_CHANNEL_HPP
#define POTOK_CHANNEL_HPP

#include <coroutine>
#include <cstddef>
#include <deque>
#include <mutex>
#include <optional>
#include <queue>
#include <utility>

namespace potok {

template <typename T>
class channel {
public:
    explicit channel(std::size_t capacity = 0) : capacity_(capacity) {}
    channel(const channel&) = delete;
    channel& operator=(const channel&) = delete;

    // --- send ---
    struct send_awaiter {
        channel* ch;
        T value;
        bool ok = false;

        bool await_ready() const noexcept { return false; }
        bool await_suspend(std::coroutine_handle<> h) {
            std::unique_lock<std::mutex> lk(ch->m_);
            if (ch->closed_) {
                ok = false;
                return false;
            }
            // Hand directly to a waiting receiver, if any.
            if (!ch->recv_waiters_.empty()) {
                recv_waiter rw = ch->recv_waiters_.front();
                ch->recv_waiters_.pop();
                *rw.out = std::move(value);
                ok = true;
                lk.unlock();
                rw.h.resume();
                return false;
            }
            if (ch->buffer_.size() < ch->capacity_) {
                ch->buffer_.push_back(std::move(value));
                ok = true;
                return false;
            }
            // Buffer full: park until a receiver makes room.
            ch->send_waiters_.push(send_waiter{std::move(value), h, &ok});
            return true;
        }
        /// Returns false if the channel was closed before the value was accepted.
        bool await_resume() const noexcept { return ok; }
    };

    /// Send a value; awaiting yields false if the channel is closed.
    send_awaiter send(T value) { return send_awaiter{this, std::move(value), false}; }

    // --- recv ---
    struct recv_awaiter {
        channel* ch;
        std::optional<T> out;

        bool await_ready() const noexcept { return false; }
        bool await_suspend(std::coroutine_handle<> h) {
            std::unique_lock<std::mutex> lk(ch->m_);
            if (!ch->buffer_.empty()) {
                out = std::move(ch->buffer_.front());
                ch->buffer_.pop_front();
                std::coroutine_handle<> wake = ch->admit_one_sender_locked();
                lk.unlock();
                if (wake) wake.resume();  // resume the parked sender off-lock
                return false;
            }
            if (!ch->send_waiters_.empty()) {  // capacity 0 rendezvous
                send_waiter sw = std::move(ch->send_waiters_.front());
                ch->send_waiters_.pop();
                out = std::move(sw.value);
                *sw.ok = true;
                lk.unlock();
                sw.h.resume();
                return false;
            }
            if (ch->closed_) {
                out = std::nullopt;
                return false;
            }
            ch->recv_waiters_.push(recv_waiter_ref{&out, h});
            return true;
        }
        std::optional<T> await_resume() { return std::move(out); }
    };

    /// Receive a value; awaiting yields nullopt once closed and drained.
    recv_awaiter recv() { return recv_awaiter{this, std::nullopt}; }

    /// Close the channel: pending and future receivers get nullopt, pending
    /// senders get false.
    void close() {
        std::queue<std::coroutine_handle<>> wake;
        {
            std::lock_guard<std::mutex> lk(m_);
            if (closed_) return;
            closed_ = true;
            while (!recv_waiters_.empty()) {
                recv_waiter_ref rw = recv_waiters_.front();
                recv_waiters_.pop();
                *rw.out = std::nullopt;
                wake.push(rw.h);
            }
            while (!send_waiters_.empty()) {
                send_waiter sw = std::move(send_waiters_.front());
                send_waiters_.pop();
                *sw.ok = false;
                wake.push(sw.h);
            }
        }
        while (!wake.empty()) {
            auto h = wake.front();
            wake.pop();
            h.resume();
        }
    }

private:
    struct send_waiter {
        T value;
        std::coroutine_handle<> h;
        bool* ok;
    };
    struct recv_waiter_ref {
        std::optional<T>* out;
        std::coroutine_handle<> h;
    };
    // Alias so send_awaiter can name the receiver waiter type.
    using recv_waiter = recv_waiter_ref;

    // Called while holding m_ after freeing a buffer slot: move one parked
    // sender's value into the buffer and return its handle so the CALLER can
    // resume it after releasing the lock (resuming under the lock would deadlock
    // if the sender re-enters the channel).
    std::coroutine_handle<> admit_one_sender_locked() {
        if (send_waiters_.empty()) return {};
        send_waiter sw = std::move(send_waiters_.front());
        send_waiters_.pop();
        buffer_.push_back(std::move(sw.value));
        *sw.ok = true;
        return sw.h;
    }

    std::mutex m_;
    std::size_t capacity_;
    bool closed_ = false;
    std::deque<T> buffer_;
    std::queue<send_waiter> send_waiters_;
    std::queue<recv_waiter_ref> recv_waiters_;
};

}  // namespace potok

#endif  // POTOK_CHANNEL_HPP
