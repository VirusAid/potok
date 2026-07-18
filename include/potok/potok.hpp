// potok — a C++20 coroutine runtime for structured concurrency.
// SPDX-License-Identifier: MIT
//
// potok.hpp — the single umbrella header.
//
//   #include <potok/potok.hpp>
//   using namespace potok;
#ifndef POTOK_POTOK_HPP
#define POTOK_POTOK_HPP

#include "potok/traits.hpp"
#include "potok/task.hpp"
#include "potok/detached_task.hpp"
#include "potok/sync_wait.hpp"
#include "potok/thread_pool.hpp"
#include "potok/async_event.hpp"
#include "potok/async_mutex.hpp"
#include "potok/when_all.hpp"
#include "potok/channel.hpp"
#include "potok/generator.hpp"

#define POTOK_VERSION_MAJOR 0
#define POTOK_VERSION_MINOR 1
#define POTOK_VERSION_PATCH 0
#define POTOK_VERSION_STRING "0.1.0"

#endif  // POTOK_POTOK_HPP
