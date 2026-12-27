#include "compress.h"

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <cstring>
#include <deque>
#include <memory>
#include <mutex>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <vector>

#include "bds.h"
#include "patch.h"

namespace compress {
namespace {

using Clock = std::chrono::steady_clock;
using SendFn = void (*)(void *peer, const std::string &data, int reliability, int compressibility);
using AllocFn = void *(*)(int level);
using CompressFn = std::size_t (*)(void *compressor, const void *in, std::size_t size, void *out, std::size_t space);
using BoundFn = std::size_t (*)(void *compressor, std::size_t size);
using FreeFn = void (*)(void *compressor);

constexpr std::size_t kSmallest = 256;               // not worth handing over
constexpr auto kForget = std::chrono::seconds(20);  // the player is gone, so nobody came for it

struct Job {
    enum State { Waiting, Begun, Done };
    std::size_t hash;
    std::string in, out;
    Clock::time_point since;
    std::atomic<int> state = Waiting;
};

struct Shard {
    std::mutex mutex;
    std::unordered_multimap<std::size_t, std::shared_ptr<Job>> jobs;
    std::uint64_t offers = 0;
};

// Not in an object that goes away: the server's thread may still be on its way out when the plugin is unloaded
AllocFn alloc = nullptr;
CompressFn deflate = nullptr;
BoundFn bound = nullptr;
FreeFn release = nullptr;
patch::SlotHook send;
SendFn original = nullptr;
std::atomic<int> inside = 0, wanted_level = 6;
std::atomic<std::uint64_t> ready = 0, late = 0, other = 0;
std::array<Shard, 16> shards;
std::mutex mutex;
std::condition_variable wake;
std::deque<std::shared_ptr<Job>> queue;
bool stopping = false;
std::atomic<bool> running = false;
std::vector<std::thread> threads;

template <typename T>
const T &at(const void *p, std::size_t offset)
{
    return *reinterpret_cast<const T *>(static_cast<const char *>(p) + offset);
}

struct Compressors {
    std::array<void *, 13> of{};
    ~Compressors()
    {
        for (auto *c : of) {
            if (c) {
                release(c);
            }
        }
    }
};

// As the server writes it: a byte that says how it is compressed, then the data. Empty if it cannot be compressed.
void compressTo(Compressors &compressors, const std::string &in, std::string &out)
{
    const auto level = static_cast<std::size_t>(wanted_level.load(std::memory_order_relaxed));
    auto *&compressor = compressors.of[level];
    if (!compressor && !(compressor = alloc(static_cast<int>(level)))) {
        out.clear();
        return;
    }
    out.resize_and_overwrite(1 + bound(compressor, in.size()), [&](char *to, std::size_t space) -> std::size_t {
        to[0] = 0;  // zlib
        const auto n = deflate(compressor, in.data(), in.size(), to + 1, space - 1);
        return n == 0 || n >= in.size() ? 0 : n + 1;
    });
}

#ifdef BEDROCK_THREADS_VERIFY
// Test build: everything is decompressed again, and has to be what it was
std::atomic<std::uint64_t> compared = 0, wrong = 0, bytes_in = 0, bytes_out = 0;
void *(*new_decompressor)() = nullptr;
int (*decompress)(void *, const void *in, std::size_t in_size, void *out, std::size_t space, std::size_t *size) = nullptr;

void check(const std::string &in, const std::string &out)
{
    static thread_local void *decompressor = new_decompressor();
    static thread_local std::string again;
    if (out.empty()) {
        return;
    }
    again.resize(in.size());
    std::size_t size = 0;
    const auto failed = decompress(decompressor, out.data() + 1, out.size() - 1, again.data(), again.size(), &size);
    wrong += failed != 0 || size != in.size() || again != in || out[0] != 0;
    ++compared;
    bytes_in += in.size();
    bytes_out += out.size();
}
#endif

// For the server's own thread
std::mutex server_mutex;
std::unique_ptr<Compressors> server_compressors;

void work()
{
    Compressors compressors;
    std::string out;
    std::unique_lock lock(mutex);
    while (true) {
        wake.wait(lock, [] { return stopping || !queue.empty(); });
        if (stopping) {
            return;
        }
        const auto job = std::move(queue.front());
        queue.pop_front();
        lock.unlock();
        if (int expected = Job::Waiting; job->state.compare_exchange_strong(expected, Job::Begun)) {
            compressTo(compressors, job->in, out);
            job->out.assign(out);
            job->state.store(Job::Done);
            job->state.notify_all();
        }
        lock.lock();
    }
}

std::shared_ptr<Job> find(const std::string &data)
{
    const auto hash = std::hash<std::string_view>{}(data);
    auto &shard = shards[hash % shards.size()];
    std::lock_guard lock(shard.mutex);
    const auto it = shard.jobs.find(hash);
    if (it == shard.jobs.end() || it->second->in != data) {
        return nullptr;
    }
    auto job = std::move(it->second);
    shard.jobs.erase(it);
    return job;
}

// Instead of EndstoneCompressedNetworkPeer::sendPacket. Runs on the thread that sends everyone their batches.
void sendPacket(void *peer, const std::string &data, int reliability, int compressibility)
{
    struct Inside {
        Inside() { inside.fetch_add(1); }
        ~Inside() { inside.fetch_sub(1); }
    } here;
    if (data.size() >= kSmallest) {
        if (auto job = find(data)) {
            const auto threshold = at<std::uint16_t>(peer, bds::CompressedThreshold);
            const bool as_expected = at<bool>(peer, bds::CompressedEnabled) && at<bool>(peer, bds::CompressedHybrid) &&
                                     at<std::uint16_t>(peer, bds::CompressedAlgorithm) == 0 &&
                                     compressibility != bds::Incompressible && threshold != 0 &&
                                     data.size() >= threshold;
            if (as_expected) {
                if (int expected = Job::Waiting; job->state.compare_exchange_strong(expected, Job::Begun)) {
                    const std::lock_guard lock(server_mutex);
                    compressTo(*server_compressors, job->in, job->out);
                    late.fetch_add(1, std::memory_order_relaxed);
                }
                else {
                    job->state.wait(Job::Begun);
                    ready.fetch_add(1, std::memory_order_relaxed);
                }
#ifdef BEDROCK_THREADS_VERIFY
                check(data, job->out);
#endif
                if (!job->out.empty()) {
                    auto *next = at<void *>(peer, bds::CompressedNext);
                    bds::vcall<void>(next, bds::PeerSendPacket * sizeof(void *), &job->out, reliability, compressibility);
                    return;
                }
            }
        }
    }
    other.fetch_add(1, std::memory_order_relaxed);
    original(peer, data, reliability, compressibility);
}

}  // namespace

bool start(const std::string &runtime, unsigned count)
{
    const auto function = [&](const bds::NamedFn &fn) {
        auto *address = patch::symbol(runtime, fn.name);
        return patch::matches(address, fn) ? address : nullptr;
    };
    auto *const sender = function(bds::CompressedSendPacket);
    alloc = reinterpret_cast<AllocFn>(function(bds::DeflateAlloc));
    deflate = reinterpret_cast<CompressFn>(function(bds::DeflateCompress));
    bound = reinterpret_cast<BoundFn>(function(bds::DeflateBound));
    release = reinterpret_cast<FreeFn>(function(bds::DeflateFree));
    auto **const table = static_cast<void **>(patch::symbol(runtime, bds::CompressedPeerTable));
    if (count == 0 || !sender || !alloc || !deflate || !bound || !release || !table) {
        return false;
    }
    auto **const slot = table + 2 + bds::PeerSendPacket;
#ifdef BEDROCK_THREADS_VERIFY
    new_decompressor = reinterpret_cast<void *(*)()>(patch::symbol(runtime, "libdeflate_alloc_decompressor"));
    decompress = reinterpret_cast<decltype(decompress)>(patch::symbol(runtime, "libdeflate_deflate_decompress"));
#endif
    if (*slot != sender) {
        return false;
    }
    original = reinterpret_cast<SendFn>(sender);
    stopping = false;
    server_compressors = std::make_unique<Compressors>();
    if (!send.install(slot, reinterpret_cast<void *>(&sendPacket))) {
        return false;
    }
    for (unsigned i = 0; i < count; ++i) {
        threads.emplace_back(work);
    }
    running = true;
    return true;
}

void stop()
{
    if (!running.exchange(false)) {
        return;
    }
    send.remove();
    // The server's thread may be on its way in or out; what it waits for is still being done
    do {
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    } while (inside.load() != 0);
    {
        std::lock_guard lock(mutex);
        stopping = true;
        queue.clear();
    }
    wake.notify_all();
    for (auto &t : threads) {
        t.join();
    }
    threads.clear();
    server_compressors.reset();
    for (auto &shard : shards) {
        shard.jobs.clear();
    }
}

void offer(const std::string &batch)
{
    if (!running.load(std::memory_order_relaxed) || batch.size() < kSmallest) {
        return;
    }
    const auto now = Clock::now();
    auto job = std::make_shared<Job>();
    job->hash = std::hash<std::string_view>{}(batch);
    job->in = batch;
    job->since = now;
    auto &shard = shards[job->hash % shards.size()];
    {
        std::lock_guard lock(shard.mutex);
        if (++shard.offers % 1024 == 0) {
            std::erase_if(shard.jobs, [now](const auto &e) { return now - e.second->since > kForget; });
        }
        shard.jobs.emplace(job->hash, job);
    }
    {
        std::lock_guard lock(mutex);
        queue.push_back(std::move(job));
    }
    wake.notify_one();
}

void setLevel(int level)
{
    wanted_level.store(std::clamp(level, 1, 12), std::memory_order_relaxed);
}

#ifdef BEDROCK_THREADS_VERIFY
void report()
{
    std::printf("VERIFY %lu batches decompressed again, %lu WRONG, %lu bytes became %lu; %lu ready, %lu late, %lu other\n",
                compared.load(), wrong.load(), bytes_in.load(), bytes_out.load(), ready.load(), late.load(), other.load());
}
#endif

Totals totals()
{
    return {ready.load(), late.load(), other.load()};
}

}  // namespace compress
