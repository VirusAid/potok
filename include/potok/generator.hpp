// potok — a C++20 coroutine runtime for structured concurrency.
// SPDX-License-Identifier: MIT
//
// generator.hpp — a lazy synchronous sequence produced with co_yield. Each
// increment resumes the coroutine until the next co_yield; values are produced
// on demand, so infinite and expensive sequences cost only what you consume.
//
//   generator<int> squares() { for (int i = 0;; ++i) co_yield i * i; }
//   for (int x : squares()) { if (x > 100) break; use(x); }
#ifndef POTOK_GENERATOR_HPP
#define POTOK_GENERATOR_HPP

#include <coroutine>
#include <exception>
#include <iterator>
#include <memory>
#include <utility>

namespace potok {

template <typename T>
class generator {
public:
    struct promise_type {
        std::remove_reference_t<T>* value_ = nullptr;
        std::exception_ptr exception_;

        generator get_return_object() noexcept {
            return generator{std::coroutine_handle<promise_type>::from_promise(*this)};
        }
        std::suspend_always initial_suspend() const noexcept { return {}; }
        std::suspend_always final_suspend() const noexcept { return {}; }

        std::suspend_always yield_value(std::remove_reference_t<T>& v) noexcept {
            value_ = std::addressof(v);
            return {};
        }
        std::suspend_always yield_value(std::remove_reference_t<T>&& v) noexcept {
            value_ = std::addressof(v);
            return {};
        }

        void return_void() noexcept {}
        void unhandled_exception() noexcept { exception_ = std::current_exception(); }

        // A generator is a pull sequence, not an async coroutine.
        void await_transform() = delete;
    };

    generator() noexcept = default;
    generator(generator&& o) noexcept : handle_(std::exchange(o.handle_, {})) {}
    generator& operator=(generator&& o) noexcept {
        if (this != &o) {
            if (handle_) handle_.destroy();
            handle_ = std::exchange(o.handle_, {});
        }
        return *this;
    }
    generator(const generator&) = delete;
    generator& operator=(const generator&) = delete;
    ~generator() {
        if (handle_) handle_.destroy();
    }

    class iterator {
    public:
        using iterator_category = std::input_iterator_tag;
        using value_type = std::remove_reference_t<T>;
        using difference_type = std::ptrdiff_t;
        using reference = T&;
        using pointer = value_type*;

        iterator() noexcept = default;
        explicit iterator(std::coroutine_handle<promise_type> h) noexcept : handle_(h) {}

        iterator& operator++() {
            handle_.resume();
            if (handle_.done()) {
                auto h = handle_;
                handle_ = nullptr;
                if (h.promise().exception_) std::rethrow_exception(h.promise().exception_);
            }
            return *this;
        }
        void operator++(int) { ++*this; }

        reference operator*() const noexcept { return *handle_.promise().value_; }
        pointer operator->() const noexcept { return handle_.promise().value_; }

        bool operator==(const iterator& o) const noexcept { return handle_ == o.handle_; }
        bool operator!=(const iterator& o) const noexcept { return handle_ != o.handle_; }

    private:
        std::coroutine_handle<promise_type> handle_ = nullptr;
    };

    iterator begin() {
        if (!handle_) return iterator{};
        handle_.resume();
        if (handle_.done()) {
            if (handle_.promise().exception_)
                std::rethrow_exception(handle_.promise().exception_);
            return iterator{};
        }
        return iterator{handle_};
    }
    iterator end() noexcept { return iterator{}; }

private:
    explicit generator(std::coroutine_handle<promise_type> h) noexcept : handle_(h) {}
    std::coroutine_handle<promise_type> handle_;
};

}  // namespace potok

#endif  // POTOK_GENERATOR_HPP
