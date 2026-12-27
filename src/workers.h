// A small pool of threads that share one job with the thread that starts it.
#pragma once

#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <mutex>
#include <thread>
#include <type_traits>
#include <vector>

class Workers {
public:
    explicit Workers(unsigned count)
    {
        for (unsigned i = 0; i < count; ++i) {
            threads_.emplace_back([this] { work(); });
        }
    }
    ~Workers()
    {
        {
            std::lock_guard lock(mutex_);
            stop_ = true;
        }
        wake_.notify_all();
        for (auto &t : threads_) {
            t.join();
        }
    }
    Workers(const Workers &) = delete;
    Workers &operator=(const Workers &) = delete;

    [[nodiscard]] std::size_t size() const { return threads_.size(); }

    // Calls f(0) … f(count - 1), each once, on the workers and this thread; returns when all are done.
    // f must not throw.
    template <typename F>
    void run(std::size_t count, F &&f)
    {
        if (threads_.empty() || count < 2) {
            for (std::size_t i = 0; i < count; ++i) {
                f(i);
            }
            return;
        }
        start(count, f);
        finish();
    }

    // The same without waiting: the workers begin, this thread goes on. f has to stay where it is until finish().
    // One job at a time; start, run and finish belong to one thread.
    template <typename F>
    void start(std::size_t count, F &f)
    {
        {
            std::lock_guard lock(mutex_);
            call_ = [](void *c, std::size_t i) { (*static_cast<F *>(c))(i); };
            context_ = const_cast<void *>(static_cast<const void *>(&f));
            count_ = count;
            next_.store(0, std::memory_order_relaxed);
            ++round_;
        }
        wake_.notify_all();
    }

    // Does one part of the job, if there is one that nobody has begun. Between start and finish only.
    bool help()
    {
        const auto i = next_.fetch_add(1, std::memory_order_relaxed);
        if (i >= count_) {
            return false;
        }
        call_(context_, i);
        return true;
    }

    // Helps with what is left of the job, then waits until all of it is done.
    void finish()
    {
        take(call_, context_, count_);
        // Workers that have not woken yet have nothing left to do: close the round, then wait for those inside it.
        std::unique_lock lock(mutex_);
        call_ = nullptr;
        done_.wait(lock, [this] { return inside_ == 0; });
    }

private:
    using Call = void (*)(void *, std::size_t);

    void take(Call call, void *context, std::size_t count)
    {
        for (std::size_t i; (i = next_.fetch_add(1, std::memory_order_relaxed)) < count;) {
            call(context, i);
        }
    }

    void work()
    {
        std::uint64_t seen = 0;
        std::unique_lock lock(mutex_);
        while (true) {
            wake_.wait(lock, [&] { return stop_ || (round_ != seen && call_); });
            if (stop_) {
                return;
            }
            seen = round_;
            ++inside_;
            const auto call = call_;
            auto *const context = context_;
            const auto count = count_;
            lock.unlock();
            take(call, context, count);
            lock.lock();
            if (--inside_ == 0) {
                done_.notify_one();
            }
        }
    }

    std::vector<std::thread> threads_;
    std::mutex mutex_;
    std::condition_variable wake_, done_;
    std::uint64_t round_ = 0;
    unsigned inside_ = 0;
    bool stop_ = false;
    Call call_ = nullptr;
    void *context_ = nullptr;
    std::size_t count_ = 0;
    alignas(64) std::atomic<std::size_t> next_{0};
};
