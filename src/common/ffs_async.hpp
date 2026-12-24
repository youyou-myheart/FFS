#pragma once

#include <algorithm>
#include <condition_variable>
#include <cstddef>
#include <deque>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <thread>
#include <type_traits>
#include <utility>
#include <vector>

namespace ffsys {

// Lightweight async handle aligning FFS backend interfaces with concurrent
// striped I/O pipelines (both real FStore bRPC multi-server fan-out and in-memory tests).
template <typename T>
class AsyncTask {
public:
    AsyncTask() = default;
    explicit AsyncTask(std::future<T> fut) : future_(std::move(fut)) {}

    static AsyncTask Ready(T value) {
        std::promise<T> p;
        p.set_value(std::move(value));
        return AsyncTask(p.get_future());
    }

    T get() { return future_.get(); }
    bool valid() const noexcept { return future_.valid(); }

private:
    std::future<T> future_;
};

// Bounded shared worker pool powering concurrent cross-stripe chunk I/O and cache fill
// without per-RPC OS thread creation overhead.
class AsyncExecutor {
public:
    explicit AsyncExecutor(std::size_t worker_count = 0) {
        if (worker_count == 0) {
            const std::size_t hw = std::thread::hardware_concurrency();
            worker_count = std::clamp<std::size_t>(hw ? hw : 4U, 4U, 16U);
        }
        workers_.reserve(worker_count);
        for (std::size_t i = 0; i < worker_count; ++i) {
            workers_.emplace_back([this]() { WorkerLoop(); });
        }
    }

    ~AsyncExecutor() {
        {
            std::lock_guard<std::mutex> lock(mu_);
            stopping_ = true;
        }
        cv_.notify_all();
        for (auto& w : workers_) {
            if (w.joinable()) w.join();
        }
    }

    AsyncExecutor(const AsyncExecutor&) = delete;
    AsyncExecutor& operator=(const AsyncExecutor&) = delete;

    static AsyncExecutor& Default() {
        static AsyncExecutor instance;
        return instance;
    }

    template <typename Fn>
    auto Submit(Fn&& fn) -> AsyncTask<std::invoke_result_t<std::decay_t<Fn>>> {
        using R = std::invoke_result_t<std::decay_t<Fn>>;
        auto task = std::make_shared<std::packaged_task<R()>>(std::forward<Fn>(fn));
        auto fut = task->get_future();
        {
            std::lock_guard<std::mutex> lock(mu_);
            if (stopping_) {
                (*task)();
                return AsyncTask<R>(std::move(fut));
            }
            queue_.emplace_back([t = std::move(task)]() mutable { (*t)(); });
        }
        cv_.notify_one();
        return AsyncTask<R>(std::move(fut));
    }

    std::size_t WorkerCount() const noexcept { return workers_.size(); }

private:
    void WorkerLoop() {
        for (;;) {
            std::function<void()> job;
            {
                std::unique_lock<std::mutex> lock(mu_);
                cv_.wait(lock, [this]() { return stopping_ || !queue_.empty(); });
                if (stopping_ && queue_.empty()) return;
                job = std::move(queue_.front());
                queue_.pop_front();
            }
            job();
        }
    }

    std::mutex mu_;
    std::condition_variable cv_;
    bool stopping_ = false;
    std::deque<std::function<void()>> queue_;
    std::vector<std::thread> workers_;
};

}  // namespace ffsys
