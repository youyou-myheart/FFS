#pragma once

#include <future>
#include <utility>

namespace ffsys {

// Lightweight async handle aligning FFS backend interfaces with FStore's
// C++20 async::Task<T> data path without requiring external runtime dependencies
// in standalone/reference builds.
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

}  // namespace ffsys
