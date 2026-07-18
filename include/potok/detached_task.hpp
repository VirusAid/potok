// potok — a C++20 coroutine runtime for structured concurrency.
// SPDX-License-Identifier: MIT
//
// detached_task.hpp — a fire-and-forget coroutine. It starts eagerly and
// destroys its own frame when it finishes. Used internally to bootstrap tasks
// (sync_wait) and available for genuine background work. It has no result and
// swallows nothing: an escaping exception calls std::terminate, so catch inside.
#ifndef POTOK_DETACHED_TASK_HPP
#define POTOK_DETACHED_TASK_HPP

#include <coroutine>
#include <exception>

namespace potok {

struct detached_task {
    struct promise_type {
        detached_task get_return_object() noexcept { return {}; }
        std::suspend_never initial_suspend() noexcept { return {}; }
        std::suspend_never final_suspend() noexcept { return {}; }
        void return_void() noexcept {}
        void unhandled_exception() noexcept { std::terminate(); }
    };
};

}  // namespace potok

#endif  // POTOK_DETACHED_TASK_HPP
