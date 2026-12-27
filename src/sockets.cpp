#include "sockets.h"

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdio>
#include <cstring>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include "bds.h"
#include "patch.h"

// Everything here runs on the network thread, also while the plugin is being loaded or unloaded
namespace sockets {
namespace {

using bds::at;
using SendToFn = int (*)(void *socket, const void *data, std::size_t size, const void *address, const void *options);
using GetConnectionFn = void *(*)(void *port, const void *address);

std::uintptr_t base = 0;
patch::SlotHook send_to;
std::array<patch::SlotHook, std::size(bds::PortGetConnectionSlots)> get_connection;
SendToFn original_send_to = nullptr;
GetConnectionFn original_get_connection = nullptr;
std::atomic<int> inside = 0;  // threads that are in here
std::atomic<bool> spare_sending = true, spare_receiving = true;
std::atomic<std::uint32_t> epoch = 1;  // never 0 for long: a step is half a second

#ifdef BEDROCK_THREADS_VERIFY
std::atomic<std::uint64_t> spared = 0, wrongly_spared = 0;
#endif

// Those that were not asked would have had no connection with the sender
void *none([[maybe_unused]] void *port, [[maybe_unused]] const void *address)
{
#ifdef BEDROCK_THREADS_VERIFY
    ++spared;
    wrongly_spared += original_get_connection(port, address) != nullptr;
#endif
    return nullptr;
}

struct Inside {
    Inside() { inside.fetch_add(1, std::memory_order_relaxed); }
    ~Inside() { inside.fetch_sub(1, std::memory_order_release); }
};

// Whether everything in this list leads, step by step, to a connection that does nothing when a packet was sent
bool nobodyMinds(const char *list, std::size_t step)
{
    struct Step {
        std::uintptr_t method;
        std::size_t next;
    };
    static constexpr std::array<Step, 4> steps{{{bds::PortSentPacket.rva, bds::PortSentList},
                                                {bds::IceSentPacket.rva, bds::IceSentList},
                                                {bds::DtlsSentPacket.rva, bds::DtlsSentList},
                                                {bds::RtpSentPacket.rva, bds::RtpSentCallbacks}}};
    for (const auto *entry = at<const char *>(list, bds::SentNext); entry != list;
         entry = at<const char *>(entry, bds::SentNext)) {
        // What is stored is one of its base classes; its table says how far that is from the beginning
        const auto *object = at<const char *>(entry, bds::SentObject);
        object += *(at<const std::ptrdiff_t *>(object, 0) - 2);
        auto method = at<std::uintptr_t>(entry, bds::SentMethod);
        if (method % 2 != 0) {  // a virtual one: its place in the table
            method = at<std::uintptr_t>(at<const char *>(object, 0), method - 1);
        }
        if (method != base + steps[step].method || at<std::ptrdiff_t>(entry, bds::SentAdjust) != 0) {
            return false;
        }
        const auto *next = object + steps[step].next;
        if (step + 1 == steps.size() ? at<const void *>(next, 0) != at<const void *>(next, 8) : !nobodyMinds(next, step + 1)) {
            return false;
        }
    }
    return true;
}

// The socket tells each connection about every packet sent, whoever it was for, and none does anything about it
int sendTo(void *socket, const void *data, std::size_t size, const void *address, const void *options)
{
    const Inside here;
    // Looked at again now and then, and whenever another connection may have come
    static thread_local const void *looked_at = nullptr, *last = nullptr;
    static thread_local unsigned count = 0;
    static thread_local bool skip = false;
    auto *list = &at<char *>(socket, bds::SocketSentList);
    if (looked_at != socket || last != list[0] || ++count % 1024 == 0) {
        looked_at = socket;
        last = list[0];
        skip = nobodyMinds(reinterpret_cast<const char *>(list), 0);
    }
    if (!skip || !spare_sending.load(std::memory_order_relaxed)) {
        return original_send_to(socket, data, size, address, options);
    }
    // A std::list: with its first entry being its end, it is empty
    auto *first = std::exchange(list[1], reinterpret_cast<char *>(list));
    const auto result = original_send_to(socket, data, size, address, options);
    list[1] = first;
    return result;
}

struct Address {
    std::uint64_t high = 0, low = 0;
    std::uint32_t family = 0, port = 0;
    bool operator==(const Address &) const = default;
};
struct AddressHash {
    std::size_t operator()(const Address &a) const
    {
        return ((a.high * 0x9e3779b97f4a7c15ULL ^ a.low) * 0x9e3779b97f4a7c15ULL ^ a.port) * 0x9e3779b97f4a7c15ULL >> 16;
    }
};

// Which ports (one for each connection) know an address
struct Known {
    std::uint32_t epoch = 0;
    bool complete = false;         // all ports have been asked in this epoch
    const void *first = nullptr;  // the port that was asked first
    std::vector<const void *> ports;
};

// For a packet received, the server asks every port whether it has a connection with the sender. Those that had none are
// not asked again for half a second. Until then nothing is missed: a new connection begins with packets of another kind
// (STUN), which do not go this way, and what comes from an address that nobody knew always goes to all.
struct Receiving {
    // All that is needed for most calls: the sender of this packet, as it is in memory, and the one port that knows it
    std::uint64_t family_ip = 0;
    std::uint32_t port = 0;
    std::uint32_t epoch = 0;
    const void *only = nullptr;

    std::unordered_map<Address, Known, AddressHash> all;
    Address last;
    Known *known = nullptr;
};

[[gnu::noinline]] void *lookUp(Receiving &r, void *port, const void *address)
{
    const auto family = at<std::uint32_t>(address, bds::AddressFamily);
    r.only = nullptr;
    if ((family != 2 && family != 10) || !spare_receiving.load(std::memory_order_relaxed)) {
        return original_get_connection(port, address);
    }
    Address now{0, 0, family, at<std::uint16_t>(address, bds::AddressPort)};
    if (family == 2) {
        now.low = at<std::uint32_t>(address, bds::AddressIp);
    }
    else {
        std::memcpy(&now.high, static_cast<const char *>(address) + bds::AddressIp, 8);
        std::memcpy(&now.low, static_cast<const char *>(address) + bds::AddressIp + 8, 8);
    }
    if (!r.known || now != r.last) {
        if (r.all.size() > 4096) {
            r.all.clear();
        }
        r.last = now;
        r.known = &r.all[now];
        if (port != r.known->first) {
            r.known->epoch = 0;  // It came through another socket, or the first port is gone
        }
    }
    auto &known = *r.known;
    const auto current = epoch.load(std::memory_order_relaxed);
    if (known.epoch != current) {
        known.epoch = current;
        known.complete = false;
        known.first = port;
        known.ports.clear();
    }
    else if (port == known.first && !known.ports.empty()) {
        known.complete = true;  // This is the next packet
    }
    if (known.complete) {
        if (family == 2 && known.ports.size() == 1) {
            r.family_ip = at<std::uint64_t>(address, bds::AddressFamily);
            r.port = now.port;
            r.epoch = current;
            r.only = known.ports.front();
        }
        return std::ranges::find(known.ports, port) != known.ports.end() ? original_get_connection(port, address)
                                                                          : none(port, address);
    }
    auto *connection = original_get_connection(port, address);
    if (connection && std::ranges::find(known.ports, port) == known.ports.end()) {
        known.ports.push_back(port);
    }
    return connection;
}

void *getConnection(void *port, const void *address)
{
    // Left behind when the plugin goes: a destructor here would keep it from being unloaded
    static thread_local constinit Receiving *receiving = nullptr;
    auto *r = receiving;
    if (!r) {
        r = receiving = new Receiving;
    }
    if (r->only && r->only != port && at<std::uint64_t>(address, bds::AddressFamily) == r->family_ip &&
        at<std::uint16_t>(address, bds::AddressPort) == r->port && epoch.load(std::memory_order_relaxed) == r->epoch) {
        return none(port, address);
    }
    return lookUp(*r, port, address);
}

}  // namespace

bool start(std::uintptr_t server_base)
{
    base = server_base;
    auto **slot = reinterpret_cast<void **>(base + bds::SocketSendToSlot);
    original_send_to = reinterpret_cast<SendToFn>(base + bds::SocketSendTo.rva);
    original_get_connection = reinterpret_cast<GetConnectionFn>(base + bds::PortGetConnection.rva);
    if (*slot != reinterpret_cast<void *>(original_send_to) || !send_to.install(slot, reinterpret_cast<void *>(&sendTo))) {
        return false;
    }
    for (std::size_t i = 0; i < get_connection.size(); ++i) {
        slot = reinterpret_cast<void **>(base + bds::PortGetConnectionSlots[i]);
        if (*slot != reinterpret_cast<void *>(original_get_connection) ||
            !get_connection[i].install(slot, reinterpret_cast<void *>(&getConnection))) {
            return false;
        }
    }
    return true;
}

void stop()
{
    send_to.remove();
    for (auto &hook : get_connection) {
        hook.remove();
    }
    // The network thread may be on its way in or out. Where it is called too often to count that, it is gone at once.
    do {
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
    } while (inside.load(std::memory_order_acquire) != 0);
}

#ifdef BEDROCK_THREADS_VERIFY
void report()
{
    std::printf("VERIFY %lu ports not asked about a packet, %lu WRONG\n", spared.load(), wrongly_spared.load());
}
#endif

void update(bool sending, bool receiving)
{
    spare_sending.store(sending, std::memory_order_relaxed);
    spare_receiving.store(receiving, std::memory_order_relaxed);
    epoch.fetch_add(1, std::memory_order_relaxed);
}

}  // namespace sockets
