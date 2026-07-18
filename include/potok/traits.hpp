// potok — a C++20 coroutine runtime for structured concurrency.
// SPDX-License-Identifier: MIT
//
// traits.hpp — awaiter/awaitable helpers. Resolves the awaiter for any
// awaitable (member operator co_await, non-member, or a bare awaiter) and the
// type its co_await produces.
#ifndef POTOK_TRAITS_HPP
#define POTOK_TRAITS_HPP

#include <type_traits>
#include <utility>

namespace potok {
namespace detail {

template <typename T>
concept has_member_co_await = requires(T&& t) { std::forward<T>(t).operator co_await(); };

template <typename T>
concept has_free_co_await = requires(T&& t) { operator co_await(std::forward<T>(t)); };

/// Return the awaiter object for an awaitable.
template <typename Awaitable>
decltype(auto) get_awaiter(Awaitable&& a) {
    if constexpr (has_member_co_await<Awaitable>)
        return std::forward<Awaitable>(a).operator co_await();
    else if constexpr (has_free_co_await<Awaitable>)
        return operator co_await(std::forward<Awaitable>(a));
    else
        return std::forward<Awaitable>(a);
}

/// The type produced by `co_await awaitable`.
template <typename Awaitable>
using await_result_t =
    decltype(get_awaiter(std::declval<Awaitable>()).await_resume());

}  // namespace detail
}  // namespace potok

#endif  // POTOK_TRAITS_HPP
