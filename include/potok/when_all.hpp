// potok — a C++20 coroutine runtime for structured concurrency.
// SPDX-License-Identifier: MIT
//
// when_all.hpp — await several tasks concurrently and continue once all of them
// finish. Results are returned together (a vector or a tuple); if any task
// threw, the first exception is rethrown after all have completed. The tasks
// run concurrently to the extent they hand themselves to an executor (e.g. via
// co_await pool.schedule()).
#ifndef POTOK_WHEN_ALL_HPP
#define POTOK_WHEN_ALL_HPP

#include <array>
#include <atomic>
#include <cstddef>
#include <exception>
#include <memory>
#include <optional>
#include <tuple>
#include <utility>
#include <vector>

#include "potok/async_event.hpp"
#include "potok/detached_task.hpp"
#include "potok/task.hpp"

namespace potok {
namespace detail {

// Shared completion state for a group of concurrent tasks.
struct when_all_state {
    std::atomic<std::size_t> remaining;
    async_manual_reset_event done;
    explicit when_all_state(std::size_t n) : remaining(n) {}
    void arrive() {
        if (remaining.fetch_sub(1, std::memory_order_acq_rel) == 1) done.set();
    }
};

// Drivers take everything by value (parameters live in the coroutine frame), so
// there are no dangling captures while suspended.
template <typename T>
detached_task when_all_driver(task<T> t, std::optional<T>* out,
                              std::exception_ptr* err,
                              std::shared_ptr<when_all_state> st) {
    try {
        out->emplace(co_await std::move(t));
    } catch (...) {
        *err = std::current_exception();
    }
    st->arrive();
}

inline detached_task when_all_driver_void(task<void> t, std::exception_ptr* err,
                                          std::shared_ptr<when_all_state> st) {
    try {
        co_await std::move(t);
    } catch (...) {
        *err = std::current_exception();
    }
    st->arrive();
}

}  // namespace detail

/// Run a vector of tasks concurrently; returns their results in order.
template <typename T>
task<std::vector<T>> when_all(std::vector<task<T>> tasks) {
    const std::size_t n = tasks.size();
    std::vector<T> out;
    if (n == 0) co_return out;

    std::vector<std::optional<T>> results(n);
    std::vector<std::exception_ptr> errs(n);
    auto st = std::make_shared<detail::when_all_state>(n);
    for (std::size_t i = 0; i < n; ++i)
        detail::when_all_driver(std::move(tasks[i]), &results[i], &errs[i], st);

    co_await st->done;
    for (auto& e : errs)
        if (e) std::rethrow_exception(e);

    out.reserve(n);
    for (auto& r : results) out.push_back(std::move(*r));
    co_return out;
}

/// Run a vector of void tasks concurrently; completes when all are done.
inline task<void> when_all(std::vector<task<void>> tasks) {
    const std::size_t n = tasks.size();
    if (n == 0) co_return;

    std::vector<std::exception_ptr> errs(n);
    auto st = std::make_shared<detail::when_all_state>(n);
    for (std::size_t i = 0; i < n; ++i)
        detail::when_all_driver_void(std::move(tasks[i]), &errs[i], st);

    co_await st->done;
    for (auto& e : errs)
        if (e) std::rethrow_exception(e);
}

namespace detail {
template <typename... Ts, std::size_t... Is>
task<std::tuple<Ts...>> when_all_tuple(std::tuple<task<Ts>...> tasks,
                                       std::index_sequence<Is...>) {
    constexpr std::size_t n = sizeof...(Ts);
    std::tuple<std::optional<Ts>...> results;
    std::array<std::exception_ptr, n> errs{};
    auto st = std::make_shared<when_all_state>(n);
    (when_all_driver(std::move(std::get<Is>(tasks)), &std::get<Is>(results),
                     &errs[Is], st),
     ...);

    co_await st->done;
    for (auto& e : errs)
        if (e) std::rethrow_exception(e);
    co_return std::make_tuple(std::move(*std::get<Is>(results))...);
}
}  // namespace detail

/// Run several tasks (with non-void results) concurrently; returns a tuple.
template <typename... Ts>
    requires(sizeof...(Ts) > 0)
task<std::tuple<Ts...>> when_all(task<Ts>... tasks) {
    return detail::when_all_tuple<Ts...>(
        std::make_tuple(std::move(tasks)...), std::index_sequence_for<Ts...>{});
}

}  // namespace potok

#endif  // POTOK_WHEN_ALL_HPP
