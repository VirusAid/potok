// potok — a C++20 coroutine runtime for structured concurrency.
// SPDX-License-Identifier: MIT
//
// task.hpp — task<T>, the core lazy coroutine type. A task does nothing until
// it is co_awaited; awaiting it starts it via symmetric transfer (no extra
// stack frame) and, when it finishes, resumes the awaiting coroutine. Results
// and exceptions propagate to the awaiter. Move-only; the coroutine frame is
// destroyed with the task.
#ifndef POTOK_TASK_HPP
#define POTOK_TASK_HPP

#include <coroutine>
#include <exception>
#include <stdexcept>
#include <type_traits>
#include <utility>
#include <variant>

namespace potok {

template <typename T = void>
class task;

namespace detail {

struct task_promise_base {
    // On completion, transfer control straight to whoever awaited us.
    struct final_awaitable {
        bool await_ready() const noexcept { return false; }
        template <typename Promise>
        std::coroutine_handle<> await_suspend(
            std::coroutine_handle<Promise> me) noexcept {
            return me.promise().continuation_;
        }
        void await_resume() const noexcept {}
    };

    std::suspend_always initial_suspend() noexcept { return {}; }
    final_awaitable final_suspend() noexcept { return {}; }

    void set_continuation(std::coroutine_handle<> c) noexcept { continuation_ = c; }

    // Resumed when this coroutine finishes; defaults to noop so a task run
    // without an awaiter (e.g. detached) safely stops.
    std::coroutine_handle<> continuation_ = std::noop_coroutine();
};

template <typename T>
struct task_promise final : task_promise_base {
    task<T> get_return_object() noexcept;

    void unhandled_exception() noexcept { result_.template emplace<2>(std::current_exception()); }

    template <typename V>
        requires std::convertible_to<V&&, T>
    void return_value(V&& value) {
        result_.template emplace<1>(std::forward<V>(value));
    }

    T&& result() {
        if (result_.index() == 2) std::rethrow_exception(std::get<2>(result_));
        return std::move(std::get<1>(result_));
    }

    std::variant<std::monostate, T, std::exception_ptr> result_;
};

template <>
struct task_promise<void> final : task_promise_base {
    task<void> get_return_object() noexcept;
    void return_void() noexcept {}
    void unhandled_exception() noexcept { exception_ = std::current_exception(); }
    void result() const {
        if (exception_) std::rethrow_exception(exception_);
    }
    std::exception_ptr exception_;
};

template <typename T>
struct task_promise<T&> final : task_promise_base {
    task<T&> get_return_object() noexcept;
    void unhandled_exception() noexcept { exception_ = std::current_exception(); }
    void return_value(T& value) noexcept { value_ = std::addressof(value); }
    T& result() {
        if (exception_) std::rethrow_exception(exception_);
        return *value_;
    }
    T* value_ = nullptr;
    std::exception_ptr exception_;
};

}  // namespace detail

template <typename T>
class [[nodiscard]] task {
public:
    using promise_type = detail::task_promise<T>;
    using value_type = T;

    task() noexcept = default;
    explicit task(std::coroutine_handle<promise_type> h) noexcept : handle_(h) {}

    task(task&& o) noexcept : handle_(std::exchange(o.handle_, {})) {}
    task& operator=(task&& o) noexcept {
        if (this != &o) {
            if (handle_) handle_.destroy();
            handle_ = std::exchange(o.handle_, {});
        }
        return *this;
    }
    task(const task&) = delete;
    task& operator=(const task&) = delete;

    ~task() {
        if (handle_) handle_.destroy();
    }

    bool is_ready() const noexcept { return !handle_ || handle_.done(); }

    /// The handle, for runtime machinery (when_all, sync_wait). Ownership stays
    /// with the task.
    std::coroutine_handle<promise_type> handle() const noexcept { return handle_; }

    auto operator co_await() const& noexcept {
        struct awaiter : awaiter_base {
            decltype(auto) await_resume() {
                if (!this->coro_) throw std::logic_error("co_await on empty task");
                return this->coro_.promise().result();
            }
        };
        return awaiter{handle_};
    }

    auto operator co_await() const&& noexcept {
        struct awaiter : awaiter_base {
            decltype(auto) await_resume() {
                if (!this->coro_) throw std::logic_error("co_await on empty task");
                return std::move(this->coro_.promise()).result();
            }
        };
        return awaiter{handle_};
    }

private:
    struct awaiter_base {
        std::coroutine_handle<promise_type> coro_;
        bool await_ready() const noexcept { return !coro_ || coro_.done(); }
        std::coroutine_handle<> await_suspend(std::coroutine_handle<> awaiting) noexcept {
            coro_.promise().set_continuation(awaiting);
            return coro_;  // symmetric transfer: start the task now
        }
    };

    std::coroutine_handle<promise_type> handle_;
};

namespace detail {
template <typename T>
task<T> task_promise<T>::get_return_object() noexcept {
    return task<T>{std::coroutine_handle<task_promise>::from_promise(*this)};
}
inline task<void> task_promise<void>::get_return_object() noexcept {
    return task<void>{std::coroutine_handle<task_promise>::from_promise(*this)};
}
template <typename T>
task<T&> task_promise<T&>::get_return_object() noexcept {
    return task<T&>{std::coroutine_handle<task_promise>::from_promise(*this)};
}
}  // namespace detail

}  // namespace potok

#endif  // POTOK_TASK_HPP
