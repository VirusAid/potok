// potok — a C++20 coroutine runtime for structured concurrency.
// SPDX-License-Identifier: MIT
//
// sync_wait.hpp — the bridge from ordinary code into async code. sync_wait
// starts an awaitable and blocks the calling thread until it completes,
// returning its result (or rethrowing its exception). This is how you launch
// the root of an async program from main().
#ifndef POTOK_SYNC_WAIT_HPP
#define POTOK_SYNC_WAIT_HPP

#include <condition_variable>
#include <exception>
#include <mutex>
#include <optional>
#include <utility>

#include "potok/detached_task.hpp"
#include "potok/traits.hpp"

namespace potok {
namespace detail {

struct sync_state {
    std::mutex m;
    std::condition_variable cv;
    bool done = false;
    std::exception_ptr err;

    void signal() {
        {
            std::lock_guard<std::mutex> lk(m);
            done = true;
        }
        cv.notify_all();
    }
    void wait() {
        std::unique_lock<std::mutex> lk(m);
        cv.wait(lk, [&] { return done; });
    }
};

// Free-function drivers: the awaitable is taken by value so it lives in the
// coroutine frame for the whole suspension (avoids the lambda-coroutine
// dangling-capture trap).
template <typename Awaitable, typename T>
detached_task sync_wait_driver(Awaitable awaitable, sync_state* st,
                               std::optional<T>* out) {
    try {
        out->emplace(co_await std::move(awaitable));
    } catch (...) {
        st->err = std::current_exception();
    }
    st->signal();
}

template <typename Awaitable>
detached_task sync_wait_driver_void(Awaitable awaitable, sync_state* st) {
    try {
        co_await std::move(awaitable);
    } catch (...) {
        st->err = std::current_exception();
    }
    st->signal();
}

}  // namespace detail

/// Run `awaitable` to completion on a driver coroutine, blocking the caller.
/// Returns the awaited value (by value); rethrows any exception it produced.
template <typename Awaitable>
auto sync_wait(Awaitable&& awaitable) {
    using T = detail::await_result_t<Awaitable>;
    detail::sync_state st;
    if constexpr (std::is_void_v<T>) {
        detail::sync_wait_driver_void(std::forward<Awaitable>(awaitable), &st);
        st.wait();
        if (st.err) std::rethrow_exception(st.err);
    } else {
        std::optional<std::remove_reference_t<T>> result;
        detail::sync_wait_driver(std::forward<Awaitable>(awaitable), &st, &result);
        st.wait();
        if (st.err) std::rethrow_exception(st.err);
        return std::move(*result);
    }
}

}  // namespace potok

#endif  // POTOK_SYNC_WAIT_HPP
