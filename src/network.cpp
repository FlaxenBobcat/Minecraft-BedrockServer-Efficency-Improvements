#include "network.h"

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string_view>
#include <unordered_map>
#include <vector>

#include <pthread.h>

#include "bds.h"
#include "patch.h"
#include "workers.h"

namespace network {
namespace {

using bds::at;

using GetServerPlayerFn = void *(*)(void *handler, const void *id, std::uint8_t sub_id);
using SendToMultipleFn = void (*)(void *sender, const void *recipients, void *packet);
using SendInternalFn = void (*)(void *network, const void *id, void *packet, const std::string &data);
using PacketSentFn = void (*)(void *stats, const void *id, void *packet, std::uint32_t size);
using StatEntryFn = void *(*)(void *map, int id, int key, const void *zero);
using SendPacketFn = void (*)(void *peer, const std::string &data, int reliability, int compressibility);
using UpdateFn = void (*)(void *peer);
using FlushFn = void (*)(void *peer, void *callback);
using GetStatusFn = void *(*)(void *result, void *peer);
using ReceiveFn = int (*)(void *peer, void *data, const void *time);
using DestroyFn = void (*)(void *player);
using UpdateConnectionsFn = void (*)(void *network, void *players);
using SendForEntityFn = void (*)(void *dimension, void *actor, void *packet, void *except);
using SendForPositionFn = void (*)(void *dimension, const void *position, void *packet, const void *except);
using SendFn = void (*)(void *network, const void *id, void *packet, std::uint8_t sub_id);
using ForEachUserFn = void (*)(const void *users, const void *function);
struct SeenEntryResult {
    char *entry;
    bool added;
};
using SeenEntryFn = SeenEntryResult (*)(void *map, const std::int64_t *id, const void *, void *id_tuple, void *tuple);
using ChangeVisibleFn = void *(*)(void *player, void *, void *, void *);
using AddRecipientFn = bool (*)(void *closure, void *player);
using TickPlayersFn = void (*)(void *manager);
using UpdateWaypointFn = void (*)(void *manager, void *waypoint);
using CreateConnectionFn = void (*)(void *manager, void *viewer, void *waypoint);
using SendPlayerLocationFn = void (*)(void *manager, const void *viewer, const void *waypoint, const void *position);
using UpdatePlaceFn = bool (*)(void *waypoint, const void *player);
using LocatorTickFn = void (*)(void *manager, void *player, bool enabled);
using UpdatePairFn = void (*)(void *pair);
using UniqueIdFn = std::int64_t *(*)(void *actor);
using IsEventRegisteredFn = bool (*)(const void *plugins, std::string_view event);

constexpr int kCompressible = 0;
// Below this many connections, waking other threads costs more than it saves
constexpr std::size_t kParallelConnections = 8;
// The same for finding out which players see which entities, in players x packets
constexpr std::size_t kParallelChecks = 4096;
// The same for noting down which entities players see
constexpr std::size_t kParallelLooks = 2048;
// The same for comparing players that moved with all others for the locator bar, in pairs
constexpr std::size_t kParallelPairs = 256;
// Room for packets is reused; that of larger ones is given back
constexpr std::size_t kKeptCapacity = 4096;

// A packet that goes to one or more players, already serialised
struct Packet {
    std::string data;
    int reliability = 0;
    int id = 0;  // set for broadcasts only
};

// Sends of one kind of packet, for the statistics
struct Tally {
    int id;
    std::uint32_t sends, bytes;
};

struct Key {
    std::uint64_t value;
    int type;
    bool operator==(const Key &) const = default;
};

// The packets waiting for one connection, in order
struct Pending {
    void *peer = nullptr;
    std::shared_ptr<void> keep;  // keeps the peer alive while packets wait
    std::vector<std::uint32_t> packets;  // sent to this player
    std::vector<std::uint32_t> seen;     // sent to all who see some entity, this player among them
    std::uint64_t counted = 0;  // last round in which the server's own statistics saw this connection
    std::uint64_t used = 0;
    char *connection = nullptr;  // only until the end of the call that found it
    bool update = false;         // the server wants the connection updated at the end of the round

    // What the workers are writing while the server thread collects the next round
    std::shared_ptr<void> leaving_keep;
    std::vector<std::uint32_t> leaving_packets, leaving_seen;
    std::atomic<bool> busy = false;     // not written to the end yet
    std::uint32_t viewer = UINT32_MAX;  // whose view decides about the round's last broadcasts: a place in the list
    std::vector<Tally> tallies;         // what that player got of them
};

// A packet for all who see an entity. Who that is, is found out later, by the worker threads.
struct Broadcast {
    std::uint32_t number;
    std::uint32_t entity;  // its place in Views::entities
    const void *dimension;
    const void *except;  // player that does not get it, or null
};

#ifdef BEDROCK_THREADS_SWITCH
// Test build: parts can be turned off while the server runs, to compare
int parts = -1;
#define PART(n) ((parts & (n)) != 0)
#else
#define PART(n) true
#endif

#ifdef BEDROCK_THREADS_COUNT
// Test build: what is sent, by packet id and by the way it takes
struct Counted {
    std::uint64_t packets = 0, sends = 0, bytes = 0;
};
std::unordered_map<std::string, Counted> counted;
void countPacket(const char *way, int id, std::size_t sends, std::size_t bytes)
{
    auto &c = counted[std::string(way) + " " + std::to_string(id)];
    ++c.packets;
    c.sends += sends;
    c.bytes += bytes;
}
// Time the server thread spends in a part of the plugin, apart for each choice of parts
#ifndef BEDROCK_THREADS_SWITCH
constexpr int parts = -1;
#endif
std::unordered_map<int, std::uint64_t> rounds, ticks;
struct Timer {
    std::uint64_t &sum;
    std::chrono::steady_clock::time_point from = std::chrono::steady_clock::now();
    ~Timer() { sum += std::chrono::nanoseconds(std::chrono::steady_clock::now() - from).count(); }
};
std::unordered_map<std::string, std::uint64_t> times;
#define TIMED(name) Timer timer_##name{times[std::to_string(parts) + " " #name]}
#else
#define TIMED(name)
#endif

struct Entity {
    std::int64_t id;
    std::uint64_t hash;
};

// A player that was sent something for a position this round
struct Neighbour {
    const void *player;
    std::uint32_t entity;  // changes when the memory is used for another player
    Pending *pending;      // null if the connection is gone
    Key key;
};

// A player who may get broadcasts
struct Viewer {
    char *player;
    const void *dimension;
    std::int64_t id;
    Pending *pending;
    std::size_t before;  // size of pending->seen before the broadcasts were handed out
};

// Broadcasts, the entities they are about, and the players who may get them
struct Views {
    std::vector<Broadcast> broadcasts;
    std::vector<Entity> entities;
    std::vector<Viewer> viewers;
    void clear()
    {
        broadcasts.clear();
        entities.clear();
        viewers.clear();
    }
};

#ifdef BEDROCK_THREADS_VERIFY
// Test build: the server's own answer to who gets each broadcast, taken when it was sent
struct Verify {
    std::unordered_map<std::uint32_t, std::vector<const void *>> expected, leaving_expected;
    std::uint64_t checked_later = 0;  // … by the workers while the server thread went on
    std::uint64_t checked = 0, missing = 0, extra = 0, unordered = 0;
    std::unordered_map<std::string, std::uint64_t> kinds;
    std::unordered_map<const void *, Key> connections;
} verify;
#endif

// Where a player or connection was last found. Always checked against the server's own list before it is used.
struct Slot {
    Key key{0, -1};
    std::uint32_t index = 0;
    std::uint8_t sub_id = 0;
    Pending *pending = nullptr;
};
using Table = std::array<Slot, 4096>;

// A packet that was just sent to one player, in case the next one gets the same
struct Repeated {
    std::uint64_t round = 0;
    std::uint32_t number = 0, size = 0;
    std::uint8_t sub_id = 0;
    std::int64_t time = 0;
    std::array<char, bds::MoveDeltaPacketSize - 8> content{};
};

// The same for an item on the ground, while everyone is told about new entities
struct RepeatedItem {
    std::uint32_t number, size;
    std::uint8_t sub_id;
    std::int64_t time;
    std::array<char, bds::AddItemEnd - bds::AddItemEntity> content;
};

// One entity in one player's map of what it sees: ShowEntities finds or adds these. It gets `noted` instead of the real
// entry; what it writes there is written to the maps afterwards.
struct Look {
    std::int64_t id;
    void *actor;
    char *entry;  // null if there is none yet
    std::uint8_t flag;
};
struct LookRun {
    std::uint32_t begin, end, next;  // looks at the same map; next run for that map, or 0
};
struct LookMap {
    void *map;
    std::uint32_t first, last;  // runs
    bool missing = false;
};
struct Looking {
    bool active = false;
    void *map = nullptr;  // of the look that `noted` is for
    std::int64_t id = 0;
    alignas(8) std::array<char, 0x28> noted{};
    std::vector<Look> looks;
    std::vector<LookRun> runs;
    std::vector<LookMap> maps;
    std::unordered_map<void *, std::uint32_t> map_numbers;
};

// The locator bar: each player that moved is compared with every other one. Endstone does that at the start of a tick for
// all, and again in each player's own tick, for that player. Here the start of the next tick does it instead, once for
// each pair. Pairs do not depend on each other, so the workers do them. What that leads to outside of the pair is noted,
// and done by the server thread.
struct Location {  // to be sent: where a player is, or that it is hidden
    const void *viewer, *waypoint;
    alignas(4) std::array<char, 16> position;  // std::optional<Vec3>
};
struct Moved {
    void *waypoint;
    std::vector<Location> locations;           // from comparing it with every viewer
    std::vector<Location> after;               // what the server thread was to send before the next one's turn
    std::vector<std::pair<void *, void *>> missing;  // pairs that do not exist yet
};
struct Locator {
    bool collecting = false;
    void *manager = nullptr;
    std::vector<Moved> moved;
    std::size_t count = 0;
};
thread_local Moved *comparing = nullptr;  // what this thread works on

struct State {
    Settings settings;
    std::uintptr_t base = 0;
    pthread_t thread{};  // the server thread: the one that updates connections
    std::atomic<bool> thread_known = false;
    const void *plugins = nullptr;
    IsEventRegisteredFn is_event_registered = nullptr;
    void **peer_vtable = nullptr;
    bool batching = false;  // settings.batching, until something unexpected is seen
    bool delivering = false;

    patch::Hook get_server_player, send_to_multiple, send_internal;
    patch::Hook send_for_position, send, for_each_user, seen_entry;
    patch::Hook send_for_entity, update_visible, show_entities, show_entity, clear_visible, reset_visible;
    patch::Hook update_connections;
    patch::Hook tick_players, update_waypoint, create_connection, send_player_location, update_place;
#ifdef BEDROCK_THREADS_COUNT
    patch::Hook locator_tick;
#endif
#ifdef BEDROCK_THREADS_VERIFY
    patch::Hook update_pair;
    UpdatePairFn update_bar = nullptr, update_location = nullptr;
#endif
    patch::SlotHook send_packet, update, flush, get_status, receive, destroy_player, delete_player;
    SendPacketFn original_send_packet = nullptr;

    Table connections, users;
    std::unordered_map<void *, std::unique_ptr<Pending>> pending;
    std::vector<Pending *> active;
    std::vector<Packet> packets;
    std::size_t packet_count = 0;
    bool updating = false;             // the server is going through all connections
    std::vector<void *> updates;       // … which were these
    bool writing = false;              // the server thread itself is writing to connections, or updating them
    bool leaving = false;              // the workers may still be writing these:
    std::vector<Pending *> leaving_active;
    std::vector<Packet> leaving_packets;
    std::size_t leaving_count = 0;
    Views leaving_views;
    std::size_t waiting = 0;  // sends not delivered yet
    std::uint64_t round = 1;
    std::uint64_t checked_round = 0;
    bool listened = false;  // a plugin listens to every packet sent, as of checked_round

    Views views;  // broadcasts not handed out yet
    std::unordered_map<std::int64_t, std::uint32_t> entity_numbers;
    std::vector<Neighbour> neighbours;  // everyone looked at this round
    std::vector<Pending *> near;
    std::vector<Tally> tallies;
    Repeated move;
    bool telling = false;  // everyone is being told about new entities
    std::vector<RepeatedItem> items;
    Looking looking;
    Locator locator;
    void *network = nullptr;
    bool resolving = false;
    // Dimensions looked at this round, and whether packets can be broadcast in them
    std::vector<std::pair<const void *, bool>> dimensions;
    alignas(8) std::array<char, bds::RecipientSize> recipient{};  // some player of the last of them

    // The packet the server is about to send: its place in `packets`, or -1 if it went the usual way
    enum class Capture { No, AndSend, Only } capture = Capture::No;
    std::int64_t captured = -1;

    std::unique_ptr<Workers> workers;
    bool use_workers = false;  // never without workers
    Totals totals;
};
std::unique_ptr<State> g;

[[nodiscard]] bool onServerThread()
{
    return g->thread_known.load(std::memory_order_acquire) && pthread_equal(pthread_self(), g->thread) != 0;
}

[[nodiscard]] std::optional<Key> keyOf(const void *id)
{
    const auto type = at<int>(id, bds::IdType);
    if (type == bds::TypeNetherNet && at<int>(id, bds::IdNetherNetIndex) == 1) {
        return Key{at<std::uint64_t>(id, bds::IdNetherNetValue), type};
    }
    if (type == bds::TypeRakNet) {
        return Key{at<std::uint64_t>(id, bds::IdRakNetGuid), type};
    }
    return std::nullopt;
}

[[nodiscard]] Slot &slotOf(Table &table, const Key &key, std::uint8_t sub_id = 0)
{
    const auto h = (key.value + sub_id) * 0x9e3779b97f4a7c15ULL;
    return table[h >> 52];
}

// ---- Looking up players ----

// Asks the server's own function about one entry of the player list only, by showing it a level with just that player.
struct OneUser {
    struct List {
        char *begin, *end;
    } list{};
    std::array<void *, bds::LevelGetUsers / 8 + 1> vtable{};
    struct Level {
        void *vtable;
        List *list;
    } level{};
    bool alive = true;
    alignas(8) std::array<char, bds::HandlerLevel + 8> handler{};

    static void *users(void *self) { return static_cast<Level *>(self)->list; }

    OneUser()
    {
        vtable[bds::LevelGetUsers / 8] = reinterpret_cast<void *>(&users);
        level = {vtable.data(), &list};
        at<void *>(handler.data(), bds::HandlerLevelControl) = &alive;
        at<void *>(handler.data(), bds::HandlerLevel) = &level;
    }
    void *ask(char *entry, const void *id, std::uint8_t sub_id)
    {
        list = {entry, entry + bds::UserSize};
        return g->get_server_player.original<GetServerPlayerFn>()(handler.data(), id, sub_id);
    }
};

void *getServerPlayer(void *handler, const void *id, std::uint8_t sub_id)
{
    const auto original = g->get_server_player.original<GetServerPlayerFn>();
    const auto key = keyOf(id);
    auto *control = at<const bool *>(handler, bds::HandlerLevelControl);
    if (!key || !onServerThread() || !control || !*control) {
        return original(handler, id, sub_id);
    }
    static OneUser one;
    const auto &users = *bds::vcall<const OneUser::List *>(at<void *>(handler, bds::HandlerLevel), bds::LevelGetUsers);
    const auto count = static_cast<std::size_t>(users.end - users.begin) / bds::UserSize;
    auto &slot = slotOf(g->users, *key, sub_id);
    if (slot.key == *key && slot.sub_id == sub_id && slot.index < count) {
        if (auto *player = one.ask(users.begin + slot.index * bds::UserSize, id, sub_id)) {
            return player;
        }
    }
    auto *player = original(handler, id, sub_id);
    if (player) {
        for (std::size_t i = 0; i < count; ++i) {
            if (one.ask(users.begin + i * bds::UserSize, id, sub_id) == player) {
                slot = {*key, static_cast<std::uint32_t>(i), sub_id, nullptr};
                break;
            }
        }
    }
    return player;
}

// ---- Delivering collected packets ----

[[nodiscard]] std::size_t varIntSize(std::size_t v)
{
    std::size_t n = 1;
    for (; v >= 0x80; v >>= 7) {
        ++n;
    }
    return n;
}

// The peer whose batch packets are written to: BDS's own once it sends in the background
[[nodiscard]] char *batchOf(void *peer)
{
    return static_cast<char *>(at<bool>(peer, bds::PeerAsyncEnabled) ? at<void *>(peer, bds::PeerAsync) : peer);
}

// Adds a packet to a batch as the peer does
void append(std::string &batch, const std::string &data)
{
    char length[10];
    std::size_t n = 0;
    auto v = data.size();
    for (; v >= 0x80; v >>= 7) {
        length[n++] = static_cast<char>(v | 0x80);
    }
    length[n++] = static_cast<char>(v);
    batch.append(length, n);
    batch.append(data);
}

// Has a connection send its batch
void sendBatch(void *peer)
{
    std::function<void()> nothing;
    g->flush.original<FlushFn>()(peer, &nothing);
}

// Writes the waiting packets of one connection into its batch. Runs on any thread; each connection on one at a time.
void deliver(void *to, const std::vector<std::uint32_t> &sent, const std::vector<std::uint32_t> &seen,
             const std::vector<Packet> &packets)
{
    const auto count = sent.size() + seen.size();
    if (count == 0) {
        return;
    }
    // Both lists are in the order the packets were sent in; so must be the result
    std::size_t a = 0, b = 0;
    const auto next = [&]() -> const std::string & {
        const bool first = b == seen.size() || (a < sent.size() && sent[a] < seen[b]);
        return packets[first ? sent[a++] : seen[b++]].data;
    };
    auto *peer = batchOf(to);
    if (peer != to && !at<std::string *>(to, bds::PeerBatchBuffer)->empty()) {
        sendBatch(to);  // What it has from before it began to send in the background
    }
    auto &batch = *at<std::string *>(peer, bds::PeerBatchBuffer);
    auto &compressible = at<std::size_t>(peer, bds::PeerCompressibleBytes);

    const auto &first = next();
    append(batch, first);
    at<std::string_view>(peer, bds::PeerBatchView) = batch;
    compressible += first.size();
    if (static_cast<float>(compressible) / static_cast<float>(batch.size()) <= 0.2F) {
        // As the peer does: what cannot be compressed is not sent together with what can
        sendBatch(to);
    }
    if (count == 1) {
        return;
    }
    std::size_t bytes = 0, size = batch.size();
    for (const auto *list : {&sent, &seen}) {
        for (const auto number : *list) {
            const auto n = packets[number].data.size();
            bytes += n;
            size += n + varIntSize(n);
        }
    }
    bytes -= first.size();
    if (size > batch.capacity()) {
        batch.reserve(size + size / 4);
    }
    for (std::size_t i = 1; i < count; ++i) {
        append(batch, next());
    }
    at<std::string_view>(peer, bds::PeerBatchView) = batch;
    compressible += bytes;
}

void findViewers();
void handOut(const Viewer &viewer, const Views &views, const std::vector<Packet> &packets, std::vector<std::uint32_t> &to);
void addUpViews(const Views &views, const std::vector<Packet> &packets, bool left);
void resolve();

// Tidies up after the last round has been written out
void settled()
{
    auto &s = *g;
    addUpViews(s.leaving_views, s.leaving_packets, true);
    s.leaving_views.clear();
    for (auto *p : s.leaving_active) {
        p->leaving_keep.reset();
        p->leaving_packets.clear();
        p->leaving_seen.clear();
    }
    s.leaving_active.clear();
    for (std::size_t i = 0; i < s.leaving_count; ++i) {
        if (s.leaving_packets[i].data.capacity() > kKeptCapacity) {
            std::string().swap(s.leaving_packets[i].data);
        }
    }
    s.leaving = false;
}

// Waits until the workers are done with the last round. Has to happen before the server thread touches a connection,
// or anything that decides about what players see.
void settle([[maybe_unused]] int line = __builtin_LINE())
{
    auto &s = *g;
    if (!s.leaving || s.writing) {
        return;
    }
#ifdef BEDROCK_THREADS_COUNT
    Timer timer{times[std::to_string(parts) + " settle, called in line " + std::to_string(line)]};
#endif
    s.writing = true;
    s.workers->finish();
    s.writing = false;
    settled();
}

// The same for one connection only
void settleOne(void *peer)
{
    auto &s = *g;
    if (!s.leaving || s.writing) {
        return;
    }
    if (!PART(128)) {
        settle();
        return;
    }
    const auto it = s.pending.find(peer);
    if (it == s.pending.end()) {
        return;
    }
    TIMED(settle_one);
    while (it->second->busy.load(std::memory_order_acquire)) {
        s.writing = true;
        const bool helped = s.workers->help();
        s.writing = false;
        if (!helped) {
            settle();
            return;
        }
    }
}

template <typename F>
void forEach(std::size_t count, bool parallel, F &&f)
{
    if (parallel) {
        settle();
        g->workers->run(count, f);
        return;
    }
    for (std::size_t i = 0; i < count; ++i) {
        f(i);
    }
}

// Finds out what one player sees of the last round, writes out everything the player was sent in it, and lets the
// connection do what it does once a tick
struct Leave {
    void operator()(std::size_t i) const
    {
        auto &s = *g;
        auto &p = *s.leaving_active[i];
        if (p.viewer != UINT32_MAX) {
            handOut(s.leaving_views.viewers[p.viewer], s.leaving_views, s.leaving_packets, p.leaving_seen);
            p.viewer = UINT32_MAX;
        }
        deliver(p.peer, p.leaving_packets, p.leaving_seen, s.leaving_packets);
        if (p.update) {
            p.update = false;
            s.update.original<UpdateFn>()(p.peer);
        }
        p.busy.store(false, std::memory_order_release);
    }
};
constexpr Leave leave;

// Has the packets of this round delivered and the connections in `updates` updated, if possible while the server thread
// goes on: then all of that is up to the workers until settle().
void deliverAll()
{
    auto &s = *g;
    if (s.delivering) {
        return;
    }
    settle();
    if (s.packet_count == 0) {
        return;
    }
    // The players must not be gone before the workers have looked at them, see destroyPlayer()
    findViewers();
    const bool later = s.use_workers && s.active.size() >= kParallelConnections;
    if (!later || !PART(32) ||
        !std::ranges::all_of(s.views.viewers, [&s](const auto &viewer) {
            return at<std::uintptr_t>(viewer.player, 0) == s.base + bds::ServerPlayerTable;
        })) {
        resolve();
    }
    TIMED(deliver_all);
    s.delivering = true;
    for (std::uint32_t i = 0; i < s.views.viewers.size(); ++i) {
        s.views.viewers[i].pending->viewer = i;
    }
    for (auto *peer : s.updates) {
        if (const auto it = s.pending.find(peer); it != s.pending.end() && it->second->keep) {
            it->second->update = true;
        }
    }
    std::erase_if(s.updates, [&s](void *peer) {
        const auto it = s.pending.find(peer);
        return it != s.pending.end() && it->second->update;
    });
    for (auto *p : s.active) {
        p->busy.store(true, std::memory_order_relaxed);
        p->leaving_keep = std::move(p->keep);
        p->leaving_packets.swap(p->packets);
        p->leaving_seen.swap(p->seen);
    }
    s.leaving_active.swap(s.active);
    s.leaving_packets.swap(s.packets);
    s.leaving_count = s.packet_count;
    std::swap(s.leaving_views, s.views);
#ifdef BEDROCK_THREADS_VERIFY
    std::swap(verify.leaving_expected, verify.expected);
#endif
    s.entity_numbers.clear();
    s.packet_count = 0;
    s.waiting = 0;
    s.dimensions.clear();
    s.neighbours.clear();
    ++s.totals.ticks;
    if (++s.round % 1200 == 0) {
        // Forget connections that have been gone for a while
        for (auto &slot : s.connections) {
            slot.pending = nullptr;
        }
        std::erase_if(s.pending, [&s](const auto &e) { return s.round - e.second->used > 1200; });
    }
    s.leaving = true;
    if (later) {
        s.workers->start(s.leaving_active.size(), leave);
        ++s.totals.parallel;
        s.totals.checks += !s.leaving_views.broadcasts.empty();
        s.totals.parallel_checks += !s.leaving_views.broadcasts.empty();
        if (!PART(16)) {
            settle();
        }
    }
    else {
        for (std::size_t i = 0; i < s.leaving_active.size(); ++i) {
            leave(i);
        }
        settled();
    }
    s.delivering = false;
}

void deliverTo(void *peer)
{
    auto &s = *g;
    if (s.delivering || s.writing) {
        return;
    }
    settle();
    if (s.packet_count == 0) {
        return;
    }
    resolve();
    if (const auto it = s.pending.find(peer); it != s.pending.end()) {
        auto &p = *it->second;
        s.delivering = true;
        s.waiting -= p.packets.size() + p.seen.size();
        deliver(p.peer, p.packets, p.seen, s.packets);  // It stays in `active`, which holds each once a round
        p.packets.clear();
        p.seen.clear();
        s.delivering = false;
    }
}

// Whatever reaches a peer another way must find the collected packets already written
void sendPacket(void *peer, const std::string &data, int reliability, int compressibility)
{
    if (onServerThread()) {
        deliverTo(peer);
    }
    g->original_send_packet(peer, data, reliability, compressibility);
}
void update(void *peer)
{
    auto &s = *g;
    if (!s.thread_known.load(std::memory_order_acquire)) {
        s.thread = pthread_self();
        s.thread_known.store(true, std::memory_order_release);
    }
    if (onServerThread()) {
        if (s.updating) {
            s.updates.push_back(peer);
            return;
        }
        deliverAll();
        settle();
    }
    s.update.original<UpdateFn>()(peer);
}
void updateConnections(void *network, void *players)
{
    auto &s = *g;
    const bool all = s.batching && (!s.thread_known.load(std::memory_order_acquire) || onServerThread());
    TIMED(update_connections);
#ifdef BEDROCK_THREADS_COUNT
    ++rounds[parts];
#endif
    s.updating = all;
    s.update_connections.original<UpdateConnectionsFn>()(network, players);
    if (!all) {
        return;
    }
    s.updating = false;
    deliverAll();
    s.writing = true;
    for (auto *peer : s.updates) {
        s.update.original<UpdateFn>()(peer);  // Nothing was sent to these, so the workers do not touch them
    }
    s.writing = false;
    s.updates.clear();
}
void flush(void *peer, void *callback)
{
    if (onServerThread()) {
        deliverTo(peer);
    }
    g->flush.original<FlushFn>()(peer, callback);
}
void *getStatus(void *result, void *peer)
{
    if (onServerThread()) {
        settleOne(peer);
    }
    return g->get_status.original<GetStatusFn>()(result, peer);
}
int receive(void *peer, void *data, const void *time)
{
    if (onServerThread()) {
        settleOne(peer);
    }
    return g->receive.original<ReceiveFn>()(peer, data, time);
}

// ---- Collecting packets ----

// These are changed by Endstone on their way out, or tell it how far a login has come
[[nodiscard]] bool isSpecial(int packet_id)
{
    return packet_id == 11 /* StartGame */ || packet_id == 6 /* ResourcePacksInfo */ ||
           packet_id == 7 /* ResourcePackStack */ || packet_id == 67 /* MapData */ ||
           packet_id == 83 /* ResourcePackChunkData */;
}

// Finds a connection as _sendInternal does: the first with this id
[[nodiscard]] char *findConnection(void *network, const Key &key, Slot &slot)
{
    auto **begin = at<char **>(network, bds::Connections);
    const auto count = static_cast<std::size_t>(at<char **>(network, bds::Connections + 8) - begin);
    if (slot.key == key && slot.index < count && keyOf(begin[slot.index]) == key) {
        return begin[slot.index];
    }
    for (std::size_t i = 0; i < count; ++i) {
        if (keyOf(begin[i]) == key) {
            slot = {key, static_cast<std::uint32_t>(i), 0, nullptr};
            return begin[i];
        }
    }
    return nullptr;
}

// The layout of a connection's batch must be what it was when this was written
[[nodiscard]] bool layoutIsKnown(void *peer)
{
    const auto owns = [](void *p) {
        return at<void *>(p, bds::PeerBatchBuffer) == static_cast<char *>(p) + bds::PeerBatchOwned;
    };
    auto *async = at<void *>(peer, bds::PeerAsync);
    return at<std::uint8_t>(peer, bds::PeerAsyncEnabled) <= 1 && owns(peer) && async && owns(async);
}

struct Stats {
    void *object = nullptr;  // null: nothing counts packets
    void *total = nullptr;   // the server's process-wide counters
    bool known = false, total_known = false;  // can they be added to directly?
    std::uint32_t more = 0, total_more = 0;   // sends still to be added
};

[[nodiscard]] Stats statsOf(void *network)
{
    const auto *control = at<const bool *>(network, bds::StatsControl);
    const auto *global = reinterpret_cast<const char *>(g->base + bds::GlobalPacketObserver);
    const auto *global_control = at<const bool *>(global, 0);
    Stats stats;
    stats.object = control && *control ? at<void *>(network, bds::Stats) : nullptr;
    stats.total = global_control && *global_control ? at<void *>(global, 0x10) : nullptr;
    const auto counts = [](void *object, const bds::Fn &fn) {
        return object && at<std::uintptr_t>(at<void *>(object, 0), 0x10) == g->base + fn.rva;
    };
    stats.known = counts(stats.object, bds::PacketSentStat);
    stats.total_known = counts(stats.total, bds::GlobalPacketSent) &&
                        at<char>(reinterpret_cast<void *>(g->base), bds::GlobalCountersReady);
    return stats;
}

// Counts a send in the server's statistics. Its own function also writes out the address of the player each time, only
// to find that it has it already; so that is called once per connection and round, and the rest is added up.
void count(Stats &stats, Pending *pending, const void *id, void *packet, std::uint32_t size)
{
    if (stats.total) {
        if (stats.total_known) {
            ++stats.total_more;
        }
        else {
            bds::vcall<void>(stats.total, 0x10, id, packet, size);
        }
    }
    if (!stats.object) {
        return;
    }
    if (stats.known && pending && pending->counted == g->round) {
        ++stats.more;
        return;
    }
    bds::vcall<void>(stats.object, 0x10, id, packet, size);
    if (pending) {
        pending->counted = g->round;
    }
}

void addTo(const Stats &stats, int packet_id, std::uint32_t sends, std::uint32_t total_sends, std::uint32_t bytes,
           std::uint32_t total_bytes)
{
    if (total_sends > 0) {
        at<std::uint32_t>(stats.total, bds::GlobalSent) += total_sends;
        at<std::uint32_t>(stats.total, bds::GlobalSentToo) += total_sends;
        at<std::uint32_t>(stats.total, bds::GlobalBytes) += total_bytes;
        auto *server = reinterpret_cast<void *>(g->base);
        at<std::uint32_t>(server, bds::GlobalPacketsSent) += total_sends;
        at<std::uint32_t>(server, bds::GlobalBytesSent) += total_bytes;
    }
    if (sends == 0) {
        return;
    }
    const std::array<int, 6> zero{packet_id};
    auto *entry = reinterpret_cast<StatEntryFn>(g->base + bds::StatEntry.rva)(
        static_cast<char *>(stats.object) + bds::StatsPackets, packet_id, packet_id, zero.data());
    at<std::uint32_t>(entry, bds::StatEntryCount) += sends;
    at<std::uint32_t>(entry, bds::StatEntryBytes) += bytes;
    at<std::uint32_t>(stats.object, bds::StatsBytesSent) += bytes;
}

void addUp(const Stats &stats, int packet_id, std::uint32_t size)
{
    addTo(stats, packet_id, stats.more, stats.total_more, stats.more * size, stats.total_more * size);
}

// Can packets be collected at the moment?
[[nodiscard]] bool canCollect()
{
    auto &s = *g;
    if (s.checked_round != s.round) {
        s.checked_round = s.round;
        s.listened = s.is_event_registered(s.plugins, "PacketSendEvent");
        s.totals.listened = s.listened;
    }
    return s.batching && !s.listened;
}

enum class Found { Yes, Closed, Unknown };

// The packets waiting for a connection, which from now on is delivered to at the end of the round
[[nodiscard]] Found pendingOf(void *network, const void *id, Pending *&pending)
{
    auto &s = *g;
    const auto key = keyOf(id);
    if (!key) {
        return Found::Unknown;
    }
    auto &slot = slotOf(s.connections, *key);
    auto *connection = findConnection(network, *key, slot);
    if (!connection || at<bool>(connection, bds::ConnectionClosing) || !at<void *>(connection, bds::ConnectionPeer)) {
        return Found::Closed;
    }
    auto &peer = at<std::shared_ptr<void>>(connection, bds::ConnectionPeer);
    pending = slot.pending;
    if (!pending || pending->peer != peer.get()) {
        if (at<void **>(peer.get(), 0) != s.peer_vtable) {
            return Found::Unknown;
        }
        if (!layoutIsKnown(peer.get())) {
            s.batching = false;
            return Found::Unknown;
        }
        auto &entry = s.pending[peer.get()];
        if (!entry) {
            entry = std::make_unique<Pending>();
            entry->peer = peer.get();
        }
        slot.pending = pending = entry.get();
    }
    if (!pending->keep) {
        pending->keep = peer;
        pending->used = s.round;
        s.active.push_back(pending);
    }
    pending->connection = connection;
    return Found::Yes;
}

// Adds a packet for one player. False if it has to go the usual way.
[[nodiscard]] bool collect(void *network, const void *id, void *packet, std::uint32_t number, std::uint32_t size,
                           Stats &stats)
{
    auto &s = *g;
    Pending *pending = nullptr;
    switch (pendingOf(network, id, pending)) {
    case Found::Unknown:
        return false;
    case Found::Closed:
        count(stats, nullptr, id, packet, size);
        return true;  // The server drops these too
    case Found::Yes:
        break;
    }
    count(stats, pending, id, packet, size);
    pending->packets.push_back(number);
    ++s.waiting;
    ++s.totals.sends;
    return true;
}

[[nodiscard]] bool collectable(void *packet)
{
    return at<int>(packet, bds::PacketCompressibility) == kCompressible &&
           !isSpecial(bds::vcall<int>(packet, bds::PacketGetId));
}

void sendInternal(void *network, const void *id, void *packet, const std::string &data)
{
    auto &s = *g;
    const auto original = s.send_internal.original<SendInternalFn>();
#ifdef BEDROCK_THREADS_COUNT
    if (s.capture == State::Capture::No) {
        countPacket("single", bds::vcall<int>(packet, bds::PacketGetId), 1, data.size());
    }
#endif
    if (!onServerThread()) {
        original(network, id, packet, data);
        return;
    }
    if (!data.empty() && collectable(packet) && canCollect()) {
        const auto number = static_cast<std::uint32_t>(s.packet_count);
        if (s.packets.size() == number) {
            s.packets.emplace_back();
        }
        s.packets[number].data.assign(data);
        s.packets[number].reliability = at<int>(packet, bds::PacketReliability);
        ++s.packet_count;
        if (s.capture == State::Capture::Only) {
            s.captured = number;
            return;
        }
        const auto size = static_cast<std::uint32_t>(data.size());
        auto stats = statsOf(network);
        if (collect(network, id, packet, number, size, stats)) {
            addUp(stats, bds::vcall<int>(packet, bds::PacketGetId), size);
            ++s.totals.packets;
            s.captured = number;
            return;
        }
    }
    if (s.capture == State::Capture::Only) {
        return;
    }
    ++s.totals.direct;
    original(network, id, packet, data);
}

// Before a packet goes out, the server lets scripts stop it, for which it first looks up every player it goes to.
// True if there is nobody to ask, so that the answer is always to send it.
[[nodiscard]] bool nobodyFilters(void *network)
{
    const auto base = g->base;
    const auto *observers = &at<void **>(network, bds::NetworkObservers);
    if (observers[1] || observers[2] || observers[3]) {
        return false;
    }
    if (!observers[0]) {
        return true;
    }
    auto *callback = static_cast<char *>(*observers[0]);
    if (at<std::uintptr_t>(at<void *>(callback, 0), 0x58) != base + bds::AllowOutgoing.rva) {
        return false;
    }
    auto *handler = callback - bds::HandlerCallbackBase;
    const auto *control = at<const bool *>(handler, bds::HandlerLevelControl);
    if (!control || !*control) {
        return false;
    }
    auto *events = bds::vcall<char *>(at<void *>(handler, bds::HandlerLevel), bds::LevelGetServerNetworkEvents);
    auto *script = at<char *>(events, 0x68);
    const auto *functions = at<std::uintptr_t *>(script, 0);
    if (functions[2] != base + bds::EventHandlerDispatch || functions[3] != base + bds::EventHandler.rva ||
        at<void *>(script, 0x20) != at<void *>(script, 0x28)) {
        return false;
    }
    for (auto **l = at<void **>(events, 0x08), **end = at<void **>(events, 0x10); l != end; ++l) {
        if (!*l) {
            continue;
        }
        const auto *f = at<std::uintptr_t *>(*l, 0);
        if (f[2] != base + bds::ListenerPass.rva &&
            (f[2] != base + bds::ListenerGeneric.rva || f[8] != base + bds::ListenerPassSend.rva)) {
            return false;
        }
    }
    return true;
}

void sendToMultiple(void *sender, const void *recipients, void *packet)
{
    auto &s = *g;
    const auto original = s.send_to_multiple.original<SendToMultipleFn>();
    const auto *begin = at<const char *>(recipients, 0), *end = at<const char *>(recipients, 8);
    if (!onServerThread() || static_cast<std::size_t>(end - begin) < 2 * bds::RecipientSize ||
        at<int>(sender, bds::SenderKind) != 1 || !canCollect()) {
        original(sender, recipients, packet);
        return;
    }
    TIMED(send_to_multiple);
    // Players that share a connection (split screen) get a packet of their own
    const auto sub_id = at<std::uint8_t>(begin, bds::RecipientSubId);
    for (const auto *r = begin + bds::RecipientSize; r != end; r += bds::RecipientSize) {
        if (at<std::uint8_t>(r, bds::RecipientSubId) != sub_id) {
            original(sender, recipients, packet);
            return;
        }
    }
    auto *network = at<char *>(sender, bds::SenderNetwork);
    if (!nobodyFilters(network)) {
        original(sender, recipients, packet);
        return;
    }

    // The server serialises the packet for the first player; the others get the same bytes
    const struct {
        const char *begin, *end, *capacity;
    } first{begin, begin + bds::RecipientSize, begin + bds::RecipientSize};
    s.capture = State::Capture::AndSend;
    s.captured = -1;
    original(sender, &first, packet);
    s.capture = State::Capture::No;

    auto *base = network + bds::NetworkBase;
    const auto number = s.captured;
    const auto size = number < 0 ? 0 : static_cast<std::uint32_t>(s.packets[number].data.size());
    auto stats = statsOf(base);
    for (const auto *r = begin + bds::RecipientSize; r != end; r += bds::RecipientSize) {
        if (number >= 0 && collect(base, r, packet, static_cast<std::uint32_t>(number), size, stats)) {
            continue;
        }
        ++s.totals.direct;
        s.send_internal.original<SendInternalFn>()(
            base, r, packet, number >= 0 ? s.packets[number].data : *at<std::string *>(network, bds::NetworkSendBuffer));
    }
    addUp(stats, bds::vcall<int>(packet, bds::PacketGetId), size);
#ifdef BEDROCK_THREADS_COUNT
    countPacket("many", bds::vcall<int>(packet, bds::PacketGetId), (end - begin) / bds::RecipientSize, size);
#endif
}

// ---- Packets for all who see an entity ----

[[nodiscard]] std::int64_t idOf(void *actor)
{
    return *reinterpret_cast<UniqueIdFn>(g->base + bds::UniqueId.rva)(actor);
}

// As ActorUniqueID is hashed
[[nodiscard]] std::uint64_t hashOf(std::int64_t id)
{
    const auto high = static_cast<std::uint64_t>(id >> 32) + 0x9e3779b9;
    const auto low = static_cast<std::uint64_t>(id) & 0xffffffff;
    return high ^ (0x9e3779b9 + (high << 6) + (high >> 2) + low);
}

// A player's hash map of what it sees
struct SeenMap {
    struct Node {
        Node *next;
        std::uint64_t hash;
        std::int64_t id;
    };
    Node **buckets;
    std::uint64_t bucket_count;
    Node *first;
    std::uint64_t size;

    [[nodiscard]] std::uint64_t place(std::uint64_t hash) const
    {
        return (bucket_count & (bucket_count - 1)) == 0 ? hash & (bucket_count - 1)
               : hash < bucket_count                    ? hash
                                                        : hash % bucket_count;
    }
    [[nodiscard]] Node *find(std::int64_t id, std::uint64_t hash) const
    {
        if (bucket_count == 0 || size == 0) {
            return nullptr;
        }
        const auto mine = place(hash);
        const auto *before = buckets[mine];
        return before ? find(before->next, id, hash, mine) : nullptr;
    }
    [[nodiscard]] Node *find(Node *n, std::int64_t id, std::uint64_t hash, std::uint64_t mine) const
    {
        for (; n; n = n->next) {
            if (n->hash == hash) {
                if (n->id == id) {
                    return n;
                }
            }
            else if (place(n->hash) != mine) {
                return nullptr;
            }
        }
        return nullptr;
    }
};
static_assert(bds::PlayerSeenBuckets == bds::PlayerSeen + offsetof(SeenMap, bucket_count) &&
              bds::PlayerSeenCount == bds::PlayerSeen + offsetof(SeenMap, size));

// Player's own check, for an entity that may be gone by now
[[nodiscard]] bool sees(const Viewer &viewer, const Entity &entity)
{
    return viewer.id == entity.id || at<SeenMap>(viewer.player, bds::PlayerSeen).find(entity.id, entity.hash);
}

// Calls f(recipient) with what the server would send to for this player, if the player sees `actor` or that is null
template <typename F>
void recipientOf(void *dimension, void *player, void *actor, const void *except, F &&f)
{
    // The server's own code adds the player to a list if it sees an entity: itself, in this case
    alignas(8) std::array<char, bds::RecipientSize> recipient;
    struct {
        char *begin, *end, *capacity;
    } list{recipient.data(), recipient.data(), recipient.data() + recipient.size()};
    struct {
        void *list;
        const void **except;
        void *actor, *dimension;
    } closure{&list, &except, actor ? actor : player, dimension};
    reinterpret_cast<AddRecipientFn>(g->base + bds::AddRecipient.rva)(&closure, player);
    if (list.end != list.begin) {
        f(recipient.data());
    }
}

// Calls f(player, recipient) for every player in a dimension who sees `actor`, or for every player if that is null
template <typename F>
void forEachPlayer(void *dimension, F &&f, void *actor = nullptr, const void *except = nullptr)
{
    struct Context {
        void *dimension, *actor;
        const void *except;
        F &f;
    } context{dimension, actor, except, f};
    const auto each = [](void *c, void *player) -> bool {
        auto &context = *static_cast<Context *>(c);
        recipientOf(context.dimension, player, context.actor, context.except,
                    [&](const char *recipient) { context.f(static_cast<char *>(player), recipient); });
        return true;
    };
    bds::vcall<void>(dimension, bds::DimensionForEachPlayer, +each, static_cast<void *>(&context));
}

#ifdef BEDROCK_THREADS_VERIFY
[[nodiscard]] bool isOpen(const Key &key)
{
    Slot slot;
    const auto *connection = findConnection(g->network, key, slot);
    return connection && !at<bool>(connection, bds::ConnectionClosing) && at<void *>(connection, bds::ConnectionPeer);
}
#endif

// Lists the players who may get the broadcasts so far
void findViewers()
{
    auto &s = *g;
    auto &views = s.views;
    views.viewers.clear();
    s.resolving = true;
    const void *last = nullptr;
    for (const auto &b : views.broadcasts) {
        if (b.dimension == last || std::ranges::contains(views.viewers, b.dimension, &Viewer::dimension)) {
            continue;
        }
        last = b.dimension;
        forEachPlayer(const_cast<void *>(b.dimension), [&](char *player, const char *recipient) {
            Pending *pending = nullptr;
            if (at<std::uint8_t>(recipient, bds::RecipientSubId) == 0 &&
                pendingOf(s.network, recipient, pending) == Found::Yes) {
                views.viewers.push_back({player, b.dimension, idOf(player), pending, pending->seen.size()});
            }
        });
    }
    s.resolving = false;
}

// Adds the broadcasts one player gets to the list of what it is sent. Runs on any thread.
void handOut(const Viewer &viewer, const Views &views, const std::vector<Packet> &packets, std::vector<std::uint32_t> &to)
{
    thread_local std::vector<char> seen;
    seen.clear();
    for (const auto &entity : views.entities) {
        seen.push_back(sees(viewer, entity));
    }
    auto &tallies = viewer.pending->tallies;
    tallies.clear();
    for (const auto &b : views.broadcasts) {
        if (seen[b.entity] && b.dimension == viewer.dimension && b.except != viewer.player) {
            to.push_back(b.number);
            const auto &packet = packets[b.number];
            auto tally = std::ranges::find(tallies, packet.id, &Tally::id);
            if (tally == tallies.end()) {
                tally = tallies.insert(tallies.end(), {packet.id, 0, 0});
            }
            ++tally->sends;
            tally->bytes += static_cast<std::uint32_t>(packet.data.size());
        }
    }
}

// Adds what was handed out to the server's statistics. `left`: was that done while writing out the round?
void addUpViews(const Views &views, [[maybe_unused]] const std::vector<Packet> &packets, [[maybe_unused]] bool left)
{
    auto &s = *g;
    if (views.broadcasts.empty()) {
        return;
    }
#ifdef BEDROCK_THREADS_VERIFY
    auto &expected = left ? verify.leaving_expected : verify.expected;
    for (const auto &viewer : views.viewers) {
        const auto &seen = left ? viewer.pending->leaving_seen : viewer.pending->seen;
        for (std::size_t i = viewer.before; i < seen.size(); ++i) {
            if (std::erase(expected[seen[i]], viewer.player) != 1) {
                ++verify.extra;
                ++verify.kinds["extra, packet " + std::to_string(packets[seen[i]].id)];
            }
            verify.unordered += i > 0 && seen[i - 1] >= seen[i];
            ++verify.checked;
        }
        verify.checked_later += left ? seen.size() - viewer.before : 0;
    }
    for (const auto &[number, players] : expected) {
        verify.missing += players.size();
        for (const auto *player : players) {
            const auto viewer = std::ranges::find(views.viewers, player, &Viewer::player);
            const auto &b = *std::ranges::find(views.broadcasts, number, &Broadcast::number);
            ++verify.kinds[std::string("missing, player ") +
                           (viewer == views.viewers.end() ? (isOpen(verify.connections[player]) ? "gone, still connected" : "disconnected") :
                            viewer->dimension != b.dimension ? "in another dimension" :
                            "no longer sees it, seen " + std::to_string(at<std::uint64_t>(viewer->player, bds::PlayerSeenCount) > 0)) +
                           ", self " + std::to_string(viewer != views.viewers.end() && viewer->id == views.entities[b.entity].id) +
                           ", packet " + std::to_string(packets[number].id)];
        }
    }
    expected.clear();
#endif
    std::vector<Tally> &sum = s.tallies;
    sum.clear();
    for (const auto &viewer : views.viewers) {
        for (const auto &t : viewer.pending->tallies) {
            auto total = std::ranges::find(sum, t.id, &Tally::id);
            if (total == sum.end()) {
                total = sum.insert(sum.end(), {t.id, 0, 0});
            }
            total->sends += t.sends;
            total->bytes += t.bytes;
        }
    }
    const auto stats = statsOf(s.network);
    for (const auto &t : sum) {
#ifdef BEDROCK_THREADS_COUNT
        countPacket("entity", t.id, t.sends, t.bytes);
#endif
        s.totals.sends += t.sends;
        addTo(stats, t.id, stats.object ? t.sends : 0, stats.total ? t.sends : 0, t.bytes, t.bytes);
    }
}

// Finds out who gets the broadcasts so far. Has to happen before any player starts or stops seeing an entity.
void resolve()
{
    auto &s = *g;
    settle();
    if (s.views.broadcasts.empty() || s.resolving) {
        return;
    }
    TIMED(resolve);
    findViewers();
    s.resolving = true;
    auto &views = s.views;
    const bool parallel = s.use_workers && views.viewers.size() * views.broadcasts.size() >= kParallelChecks;
    forEach(views.viewers.size(), parallel, [&s](std::size_t i) {
        const auto &viewer = s.views.viewers[i];
        handOut(viewer, s.views, s.packets, viewer.pending->seen);
    });
    s.totals.parallel_checks += parallel;
    ++s.totals.checks;
    addUpViews(views, s.packets, false);
    views.clear();
    s.entity_numbers.clear();
    s.resolving = false;
}

// Is there anyone to broadcast to in this dimension, and nobody on a split screen? Asked once a round.
[[nodiscard]] bool canBroadcast(void *dimension)
{
    auto &s = *g;
    for (const auto &[known, can] : s.dimensions) {
        if (known == dimension) {
            return can;
        }
    }
    bool can = at<std::uintptr_t>(at<void *>(dimension, 0), bds::DimensionCanSee) == s.base + bds::CanSeeThunk.rva;
    std::size_t count = 0;
    if (can) {
        forEachPlayer(dimension, [&](char *player, const char *recipient) {
            ++count;
            can = can && at<std::uint8_t>(recipient, bds::RecipientSubId) == 0 && keyOf(recipient) &&
                  at<std::uintptr_t>(at<void *>(player, 0), bds::PlayerCanSee) == s.base + bds::CanSee.rva;
            std::memcpy(s.recipient.data(), recipient, s.recipient.size());
        });
    }
    return s.dimensions.emplace_back(dimension, can && count > 0).second;
}

// The sender of a dimension if a packet can be broadcast there without the server's help, or null
[[nodiscard]] char *senderFor(void *dimension, void *packet)
{
    auto &s = *g;
    if (!onServerThread() || s.resolving || s.delivering || !collectable(packet) || !canCollect()) {
        return nullptr;
    }
    auto *sender = bds::vcall<char *>(at<void *>(dimension, bds::DimensionLevel), bds::LevelGetPacketSender);
    if (at<std::uintptr_t>(at<void *>(sender, 0), bds::SenderSendToMultiple) != s.base + bds::SendToMultiple.rva ||
        at<int>(sender, bds::SenderKind) != 1) {
        return nullptr;
    }
    auto *network = at<char *>(sender, bds::SenderNetwork);
    const auto stats = statsOf(network + bds::NetworkBase);
    if ((stats.object && !stats.known) || (stats.total && !stats.total_known) || !nobodyFilters(network) ||
        !canBroadcast(dimension)) {
        return nullptr;
    }
    return sender;
}

// Lets the server serialise a packet, as if for one player. Returns its number, or nothing if that did not work.
[[nodiscard]] std::optional<std::uint32_t> serialise(void *sender, void *packet)
{
    auto &s = *g;
    const auto *begin = s.recipient.data();
    const struct {
        const char *begin, *end, *capacity;
    } one{begin, begin + bds::RecipientSize, begin + bds::RecipientSize};
    s.capture = State::Capture::Only;
    s.captured = -1;
    s.send_to_multiple.original<SendToMultipleFn>()(sender, &one, packet);
    s.capture = State::Capture::No;
    if (s.captured < 0) {
        return std::nullopt;
    }
    const auto number = static_cast<std::uint32_t>(s.captured);
    s.packets[number].id = bds::vcall<int>(packet, bds::PacketGetId);
    return number;
}

void sendForEntity(void *dimension, void *actor, void *packet, void *except)
{
    auto &s = *g;
    auto *sender = senderFor(dimension, packet);
    const auto serialised = sender ? serialise(sender, packet) : std::nullopt;
    if (!serialised) {
        s.send_for_entity.original<SendForEntityFn>()(dimension, actor, packet, except);
        return;
    }
    TIMED(send_for_entity);
    const auto number = *serialised;
    s.network = at<char *>(sender, bds::SenderNetwork) + bds::NetworkBase;

    const auto id = idOf(actor);
    const auto [entry, added] = s.entity_numbers.try_emplace(id, static_cast<std::uint32_t>(s.views.entities.size()));
    if (added) {
        s.views.entities.push_back({id, hashOf(id)});
    }
    s.views.broadcasts.push_back({number, entry->second, dimension, except});
#ifdef BEDROCK_THREADS_VERIFY
    auto &expected = verify.expected[number];
    const auto expect = [&](char *player, const char *recipient) {
        if (Pending *pending = nullptr; pendingOf(s.network, recipient, pending) != Found::Closed) {
            expected.push_back(player);
            verify.connections[player] = *keyOf(recipient);
        }
    };
    forEachPlayer(dimension, expect, actor, except);
#endif
    ++s.totals.packets;
}

// ---- Packets for all who are near a block ----

// What is known about a player's connection; `expected` is where it is likely to be in the list
[[nodiscard]] const Neighbour &neighbour(void *dimension, void *network, char *player, std::size_t expected)
{
    auto &s = *g;
    const auto entity = at<std::uint32_t>(player, bds::ActorEntity);
    const auto is = [&](const Neighbour &n) { return n.player == player && n.entity == entity; };
    if (expected < s.neighbours.size() && is(s.neighbours[expected])) {
        return s.neighbours[expected];
    }
    if (const auto it = std::ranges::find_if(s.neighbours, is); it != s.neighbours.end()) {
        return *it;
    }
    Neighbour found{player, entity, nullptr, {0, -1}};
    recipientOf(dimension, player, nullptr, nullptr, [&](const char *recipient) {
        found.key = keyOf(recipient).value_or(Key{0, -1});
        if (pendingOf(network, recipient, found.pending) != Found::Yes) {
            found.pending = nullptr;
        }
    });
    return s.neighbours.emplace_back(found);
}

void sendForPosition(void *dimension, const void *position, void *packet, const void *except)
{
    auto &s = *g;
    const auto usual = [&] { s.send_for_position.original<SendForPositionFn>()(dimension, position, packet, except); };
    const auto *functions = at<char *>(dimension, 0);
    auto *sender = PART(1) && at<std::uintptr_t>(functions, bds::DimensionCanSeePosition) == s.base + bds::CanSeePositionThunk.rva &&
                           at<std::uintptr_t>(functions, bds::DimensionCollectNear) == s.base + bds::CollectNear.rva
                       ? senderFor(dimension, packet)
                       : nullptr;
    if (!sender) {
        return usual();
    }
    TIMED(send_for_position);
    auto *network = at<char *>(sender, bds::SenderNetwork) + bds::NetworkBase;
    struct Context {
        void *dimension, *network;
        const void *except;
        int x, z;
        std::size_t place = 0;
#ifdef BEDROCK_THREADS_VERIFY
        std::vector<Key> keys{};
#endif
    } context{dimension, network, except, at<int>(position, 0), at<int>(position, 8)};
    s.near.clear();
    const auto each = [](void *c, void *player) -> bool {
        auto &context = *static_cast<Context *>(c);
        const auto place = context.place++;
        const auto *view = at<const char *>(player, bds::PlayerView);
        if (player == context.except || !view) {
            return true;
        }
        // As the server does it, down to what happens when numbers get too large
        const auto x = static_cast<std::uint32_t>(context.x) - at<std::uint32_t>(view, bds::ViewX);
        const auto z = static_cast<std::uint32_t>(context.z) - at<std::uint32_t>(view, bds::ViewZ);
        const auto radius = at<std::uint32_t>(view, bds::ViewRadius) + bds::ViewMargin;
        if (x * x + z * z < radius * radius) {
            const auto &n = neighbour(context.dimension, context.network, static_cast<char *>(player), place);
#ifdef BEDROCK_THREADS_VERIFY
            context.keys.push_back(n.key);
#endif
            if (n.pending) {
                g->near.push_back(n.pending);
            }
        }
        return true;
    };
    bds::vcall<void>(dimension, bds::DimensionForEachPlayer, +each, static_cast<void *>(&context));
#ifdef BEDROCK_THREADS_VERIFY
    auto *list = &at<const char *>(dimension, bds::DimensionReceivers);
    list[1] = list[0];
    bds::vcall<void>(dimension, bds::DimensionCollectNear, position, except, static_cast<void *>(list));
    for (const auto *r = list[0]; r != list[1]; r += bds::RecipientSize) {
        const auto it = std::ranges::find(context.keys, keyOf(r).value_or(Key{0, -1}));
        ++verify.kinds[it == context.keys.end() ? "MISSING near a block" : "ok near a block"];
        if (it != context.keys.end()) {
            context.keys.erase(it);
        }
    }
    if (!context.keys.empty()) {
        verify.kinds["EXTRA near a block"] += context.keys.size();
    }
#endif
    if (s.near.empty()) {
        return;
    }
    const auto serialised = serialise(sender, packet);
    if (!serialised) {
        return usual();
    }
    for (auto *pending : s.near) {
        pending->packets.push_back(*serialised);
    }
    const auto count = static_cast<std::uint32_t>(s.near.size());
    s.waiting += count;
    s.totals.sends += count;
    ++s.totals.packets;
    auto stats = statsOf(network);
    stats.more = stats.object ? count : 0;
    stats.total_more = stats.total ? count : 0;
    const auto &sent = s.packets[*serialised];
    addUp(stats, sent.id, static_cast<std::uint32_t>(sent.data.size()));
#ifdef BEDROCK_THREADS_COUNT
    countPacket("position", sent.id, count, sent.data.size());
#endif
}

// ---- The same packet for one player after the other ----

// Sends a packet that is waiting for others already to one more player. False if it has to go the usual way.
[[nodiscard]] bool sendAgain(void *network, const void *id, void *packet, const Repeated &r)
{
    auto &s = *g;
    Pending *pending = nullptr;
    const auto found = pendingOf(network, id, pending);
    if (found == Found::Unknown) {
        return false;
    }
    auto stats = statsOf(network);
    count(stats, pending, id, packet, r.size);
    addUp(stats, bds::vcall<int>(packet, bds::PacketGetId), r.size);
    if (found == Found::Yes) {
        at<std::int64_t>(pending->connection, bds::ConnectionLastSend) = r.time;
        pending->packets.push_back(r.number);
        ++s.waiting;
        ++s.totals.sends;
    }
    return true;
}

#ifdef BEDROCK_THREADS_VERIFY
// Lets the server serialise the packet as well and compares
void compareAgain(void *network, const void *id, void *packet, const Repeated &r)
{
    auto &s = *g;
    s.capture = State::Capture::Only;
    s.captured = -1;
    s.send.original<SendFn>()(network, id, packet, r.sub_id);
    s.capture = State::Capture::No;
    const bool same = s.captured >= 0 && s.packets[s.captured].data == s.packets[r.number].data &&
                      s.packets[s.captured].reliability == s.packets[r.number].reliability;
    ++verify.kinds[(same ? "ok again, packet " : "DIFFERENT again, packet ") +
                   std::to_string(bds::vcall<int>(packet, bds::PacketGetId))];
}
#endif

// Sends a packet as the server does. True if the same bytes can be sent to others.
[[nodiscard]] bool sendFirst(void *network, const void *id, void *packet, std::uint8_t sub_id)
{
    g->captured = -1;
    g->send.original<SendFn>()(network, id, packet, sub_id);
    return g->captured >= 0 && nobodyFilters(static_cast<char *>(network) - bds::NetworkBase);
}

template <typename R>
[[nodiscard]] bool trySendAgain(void *network, const void *id, void *packet, const R &r)
{
    const Repeated again{g->round, r.number, r.size, r.sub_id, r.time, {}};
#ifdef BEDROCK_THREADS_VERIFY
    compareAgain(network, id, packet, again);
#endif
#ifdef BEDROCK_THREADS_COUNT
    countPacket("again", bds::vcall<int>(packet, bds::PacketGetId), 1, r.size);
#endif
    return sendAgain(network, id, packet, again);
}

[[nodiscard]] std::int64_t now()
{
    return std::chrono::nanoseconds(std::chrono::steady_clock::now().time_since_epoch()).count();
}

// How an entity moved, sent to one player after the other from the same memory
void sendMove(void *network, const void *id, void *packet, std::uint8_t sub_id)
{
    auto &s = *g;
    auto &r = s.move;
    const auto *content = static_cast<const char *>(packet) + 8;
    if (r.round == s.round && r.sub_id == sub_id && std::memcmp(r.content.data(), content, r.content.size()) == 0 &&
        trySendAgain(network, id, packet, r)) {
        return;
    }
    r.round = 0;
    if (sendFirst(network, id, packet, sub_id)) {
        r.round = s.round;
        r.number = static_cast<std::uint32_t>(s.captured);
        r.size = static_cast<std::uint32_t>(s.packets[r.number].data.size());
        r.sub_id = sub_id;
        r.time = now();
        std::memcpy(r.content.data(), content, r.content.size());
    }
}

// An item that players now see. Nothing in the world changes until all of them have been told, so the same item is
// also the same packet.
void sendItem(void *network, const void *id, void *packet, std::uint8_t sub_id)
{
    auto &s = *g;
    decltype(RepeatedItem::content) content;
    std::memcpy(content.data(), static_cast<const char *>(packet) + bds::AddItemEntity, content.size());
    std::memset(content.data() + bds::AddItemStack - bds::AddItemEntity, 0, bds::AddItemRest - bds::AddItemStack);
    for (const auto &r : s.items) {
        if (r.sub_id == sub_id && r.content == content) {
            if (trySendAgain(network, id, packet, r)) {
                return;
            }
            break;
        }
    }
    if (sendFirst(network, id, packet, sub_id) && s.items.size() < 64) {
        const auto number = static_cast<std::uint32_t>(s.captured);
        s.items.push_back({number, static_cast<std::uint32_t>(s.packets[number].data.size()), sub_id, now(), content});
    }
}

void send(void *network, const void *id, void *packet, std::uint8_t sub_id)
{
    auto &s = *g;
    const auto type = at<std::uintptr_t>(packet, 0) - s.base;
    const bool move = type == bds::MoveDeltaPacket && PART(2), item = type == bds::AddItemPacket && s.telling && PART(4);
    if ((!move && !item) || !onServerThread() || !canCollect()) {
        s.send.original<SendFn>()(network, id, packet, sub_id);
        return;
    }
    (move ? sendMove : sendItem)(network, id, packet, sub_id);
}

void forEachUser(const void *users, const void *function)
{
    auto &s = *g;
    const auto *f = at<const void *>(function, 0x20);
    const bool telling = f && !s.telling && onServerThread() &&
                         at<std::uintptr_t>(at<void *>(f, 0), 0x30) == s.base + bds::UpdateVisibleForUser;
    if (telling) {
        s.items.clear();
        s.telling = true;
    }
    s.for_each_user.original<ForEachUserFn>()(users, function);
    if (telling) {
        s.telling = false;
    }
}

// ---- Noting down what players see ----

// Puts what ShowEntities wrote about the last entity on the list
void noteLook()
{
    auto &l = g->looking;
    if (l.map) {
        l.looks.push_back({l.id, at<void *>(l.noted.data(), bds::SeenActor), nullptr,
                           at<std::uint8_t>(l.noted.data(), bds::SeenFlag)});
        ++l.runs.back().end;
    }
}

SeenEntryResult seenEntry(void *map, const std::int64_t *id, const void *a, void *b, void *c)
{
    auto &l = g->looking;
    if (!l.active || !onServerThread()) {
        return g->seen_entry.original<SeenEntryFn>()(map, id, a, b, c);
    }
    noteLook();
    if (auto *seen = at<void *>(map, 0); seen != l.map) {
        l.map = seen;
        const auto run = static_cast<std::uint32_t>(l.runs.size());
        const auto begin = static_cast<std::uint32_t>(l.looks.size());
        l.runs.push_back({begin, begin, 0});
        const auto [it, added] = l.map_numbers.try_emplace(seen, static_cast<std::uint32_t>(l.maps.size()));
        if (added) {
            l.maps.push_back({seen, run, run});
        }
        else {
            l.runs[l.maps[it->second].last].next = run;
            l.maps[it->second].last = run;
        }
    }
    l.id = *id;
    return {l.noted.data(), false};
}

void writeLook(char *entry, const Look &look)
{
    auto &state = at<std::uint32_t>(entry, bds::SeenState);
    state = state == 0 ? 1 : 2;
    at<std::uint8_t>(entry, bds::SeenFlag) = look.flag;
    at<void *>(entry, bds::SeenActor) = look.actor;
}

// Writes the looks at one player's map. Runs on any thread. Nearly all of the time goes into waiting for memory, so
// that is asked for in advance, for many entries at once.
void writeLooks(LookMap &m)
{
    auto &l = g->looking;
    const auto &map = *static_cast<const SeenMap *>(m.map);
    if (map.bucket_count == 0 || map.size == 0) {
        m.missing = true;
        return;
    }
    struct Step {
        Look *look;
        std::uint64_t hash, place;
        SeenMap::Node *node;
    };
    std::array<Step, 32> steps;
    std::size_t n = 0;
    const auto finish = [&] {
        for (std::size_t i = 0; i < n; ++i) {
            auto &step = steps[i];
            step.node = map.buckets[step.place];
            __builtin_prefetch(step.node);
        }
        for (std::size_t i = 0; i < n; ++i) {
            auto &step = steps[i];
            step.node = step.node ? step.node->next : nullptr;
            __builtin_prefetch(step.node, 1);
        }
        for (std::size_t i = 0; i < n; ++i) {
            // Most are found here; for the others the next one is looked up in time as well
            auto &step = steps[i];
            if (step.node && step.node->id != step.look->id) {
                __builtin_prefetch(step.node->next, 1);
            }
        }
        for (std::size_t i = 0; i < n; ++i) {
            auto &step = steps[i];
            step.look->entry = reinterpret_cast<char *>(map.find(step.node, step.look->id, step.hash, step.place));
            if (step.look->entry) {
                writeLook(step.look->entry, *step.look);
            }
            else {
                m.missing = true;
            }
        }
        n = 0;
    };
    for (auto r = m.first;;) {
        const auto &run = l.runs[r];
        for (auto i = run.begin; i < run.end; ++i) {
            auto &look = l.looks[i];
            const auto hash = hashOf(look.id);
            const auto place = map.place(hash);
            __builtin_prefetch(&map.buckets[place]);
            steps[n++] = {&look, hash, place, nullptr};
            if (n == steps.size()) {
                finish();
            }
        }
        if (run.next == 0) {
            break;
        }
        r = run.next;
    }
    finish();
}

void *showEntities(void *player, void *b, void *c, void *d)
{
    auto &s = *g;
    const auto original = s.show_entities.original<ChangeVisibleFn>();
    auto &l = s.looking;
    if (!onServerThread()) {
        return original(player, b, c, d);
    }
    resolve();
    if (l.active || !PART(8)) {
        return original(player, b, c, d);
    }
    l.active = true;
    auto *result = original(player, b, c, d);
    l.active = false;
    noteLook();
    l.map = nullptr;
    TIMED(write_looks);
#ifdef BEDROCK_THREADS_VERIFY
    struct Expected {
        std::uint32_t state;
        std::uint8_t flag;
        void *actor;
    };
    std::vector<std::unordered_map<std::int64_t, Expected>> expected(l.maps.size());
    for (std::size_t i = 0; i < l.maps.size(); ++i) {
        for (auto r = l.maps[i].first;; r = l.runs[r].next) {
            for (auto k = l.runs[r].begin; k < l.runs[r].end; ++k) {
                const auto &look = l.looks[k];
                const auto *node = static_cast<const SeenMap *>(l.maps[i].map)->find(look.id, hashOf(look.id));
                auto &e = expected[i].try_emplace(look.id, node ? at<std::uint32_t>(node, bds::SeenState) : 0).first->second;
                e = {e.state == 0 ? 1U : 2U, look.flag, look.actor};
            }
            if (l.runs[r].next == 0) {
                break;
            }
        }
    }
#endif
    forEach(l.maps.size(), s.use_workers && l.looks.size() >= kParallelLooks,
            [&l](std::size_t i) { writeLooks(l.maps[i]); });
    for (const auto &m : l.maps) {
        for (auto r = m.first; m.missing;) {
            const auto &run = l.runs[r];
            for (auto i = run.begin; i < run.end; ++i) {
                const auto &look = l.looks[i];
                if (!look.entry) {
                    void *map = m.map;
                    const auto *id = &look.id;
                    char tuple = 0;
                    writeLook(s.seen_entry.original<SeenEntryFn>()(&map, id, &tuple, &id, &tuple).entry, look);
                }
            }
            if (run.next == 0) {
                break;
            }
            r = run.next;
        }
    }
#ifdef BEDROCK_THREADS_VERIFY
    for (std::size_t i = 0; i < l.maps.size(); ++i) {
        for (const auto &[id, e] : expected[i]) {
            const auto *node = static_cast<const SeenMap *>(l.maps[i].map)->find(id, hashOf(id));
            const bool same = node && at<std::uint32_t>(node, bds::SeenState) == e.state &&
                              at<std::uint8_t>(node, bds::SeenFlag) == e.flag && at<void *>(node, bds::SeenActor) == e.actor;
            ++verify.kinds[same ? e.state == 1 ? "ok look, new" : "ok look" : "WRONG look"];
        }
    }
#endif
#ifdef BEDROCK_THREADS_COUNT
    countPacket("looks", 0, l.looks.size(), l.runs.size());
#endif
    l.looks.clear();
    l.runs.clear();
    l.maps.clear();
    l.map_numbers.clear();
    return result;
}

template <patch::Hook State::*Which>
void *changeVisible(void *player, void *b, void *c, void *d)
{
    if (onServerThread()) {
        resolve();
    }
    return (g.get()->*Which).template original<ChangeVisibleFn>()(player, b, c, d);
}

// The workers may still be finding out what the player sees
template <patch::SlotHook State::*Which>
void destroyPlayer(void *player)
{
    if (onServerThread()) {
        settle();
    }
    (g.get()->*Which).template original<DestroyFn>()(player);
}

// ---- The locator bar ----

#ifdef BEDROCK_THREADS_VERIFY
// Test build: every pair is done again by the server thread, from the same start, and has to come out the same
struct PairCheck {
    char *pair;
    std::array<char, bds::PairSize> before, after;
    bool sent;
};
std::mutex pair_mutex;
std::vector<PairCheck> pair_checks;
Moved again;

// What the original does. That one starts with a jump, so it cannot be called once it is hooked.
void reallyUpdatePair(void *pair)
{
    if (at<bool>(pair, bds::PairHasBar)) {
        g->update_bar(static_cast<char *>(pair) + bds::PairBar);
    }
    g->update_location(pair);
}

void updatePair(void *pair)
{
    if (!comparing || comparing == &again) {
        reallyUpdatePair(pair);
        return;
    }
    PairCheck check;
    check.pair = static_cast<char *>(pair);
    std::memcpy(check.before.data(), pair, bds::PairSize);
    const auto had = comparing->locations.size();
    reallyUpdatePair(pair);
    check.sent = comparing->locations.size() > had;
    std::memcpy(check.after.data(), pair, bds::PairSize);
    std::lock_guard lock(pair_mutex);
    pair_checks.push_back(check);
}

void checkPairs()
{
    comparing = &again;
    for (auto &c : pair_checks) {
        std::memcpy(c.pair, c.before.data(), bds::PairSize);
        again.locations.clear();
        reallyUpdatePair(c.pair);
        const bool same = std::memcmp(c.pair, c.after.data(), bds::PairSize) == 0 && !again.locations.empty() == c.sent;
        ++verify.kinds[same ? (c.sent ? "ok locator, sent" : "ok locator") : "WRONG locator"];
        std::memcpy(c.pair, c.after.data(), bds::PairSize);
    }
    comparing = nullptr;
    pair_checks.clear();
}
#endif

void sendLocations(void *manager, const std::vector<Location> &locations)
{
    for (const auto &l : locations) {
        g->send_player_location.original<SendPlayerLocationFn>()(manager, l.viewer, l.waypoint, l.position.data());
    }
}

void sendPlayerLocation(void *manager, const void *viewer, const void *waypoint, const void *position)
{
    auto &s = *g;
    auto *to = comparing                                       ? &comparing->locations
               : s.locator.collecting && s.locator.count > 0 ? &s.locator.moved[s.locator.count - 1].after
                                                               : nullptr;
    if (!to) {
        s.send_player_location.original<SendPlayerLocationFn>()(manager, viewer, waypoint, position);
        return;
    }
    auto &l = to->emplace_back(viewer, waypoint);
    std::memcpy(l.position.data(), position, l.position.size());
}

void createConnection(void *manager, void *viewer, void *waypoint)
{
    if (!comparing) {
        g->create_connection.original<CreateConnectionFn>()(manager, viewer, waypoint);
    }
    else if (viewer != waypoint) {
        comparing->missing.emplace_back(viewer, waypoint);
    }
}

void updateWaypoint(void *manager, void *waypoint)
{
    auto &l = g->locator;
    if (!l.collecting) {
        g->update_waypoint.original<UpdateWaypointFn>()(manager, waypoint);
        return;
    }
    if (l.count == l.moved.size()) {
        l.moved.emplace_back();
    }
    l.moved[l.count++].waypoint = waypoint;
}

// Notes where a player is; returns whether that changed. In a player's own tick this waits for tickPlayers.
bool updatePlace(void *waypoint, const void *player)
{
    auto &s = *g;
    return (s.locator.collecting || !PART(64)) && s.update_place.original<UpdatePlaceFn>()(waypoint, player);
}

#ifdef BEDROCK_THREADS_COUNT
void locatorTick(void *manager, void *player, bool enabled)
{
    TIMED(locator_bar);
    g->locator_tick.original<LocatorTickFn>()(manager, player, enabled);
}
#endif

// Goes through all players once a tick, and calls updateWaypoint for those that moved, as the last thing it does.
// Between these calls it only does pairs of which the other one did not move.
void tickPlayers(void *manager)
{
    TIMED(tick_players);
    auto &s = *g;
    auto &l = s.locator;
    const auto original = s.tick_players.original<TickPlayersFn>();
    if (!PART(64)) {
#ifdef BEDROCK_THREADS_COUNT
        ++ticks[parts];
#endif
        original(manager);
        return;
    }
#ifdef BEDROCK_THREADS_COUNT
    ++ticks[parts];
#endif
    l.collecting = true;
    original(manager);
    l.collecting = false;
#ifdef BEDROCK_THREADS_COUNT
    times[std::to_string(parts) + " locator, millions that moved"] += l.count * 1000000;
#endif
    forEach(l.count, s.use_workers && l.count > 1 && l.count * s.pending.size() >= kParallelPairs, [&](std::size_t i) {
        comparing = &l.moved[i];
        s.update_waypoint.original<UpdateWaypointFn>()(manager, l.moved[i].waypoint);
        comparing = nullptr;
    });
#ifdef BEDROCK_THREADS_VERIFY
    checkPairs();
#endif
    for (std::size_t i = 0; i < l.count; ++i) {
        auto &m = l.moved[i];
        sendLocations(manager, m.locations);
        for (const auto &[viewer, waypoint] : m.missing) {
            createConnection(manager, viewer, waypoint);
        }
        sendLocations(manager, m.after);
        m.locations.clear();
        m.missing.clear();
        m.after.clear();
    }
    l.count = 0;
}

// True if this Endstone has the locator bar functions as they are known here. Without them all else still works.
bool installLocator(const std::string &runtime)
{
    auto &n = *g;
    for (const auto &fn : bds::Locator) {
        if (!patch::matches(patch::symbol(runtime, fn.name), fn)) {
            return false;
        }
    }
    const auto address = [&](const bds::NamedFn &fn) { return patch::symbol(runtime, fn.name); };
#ifdef BEDROCK_THREADS_VERIFY
    n.update_bar = reinterpret_cast<UpdatePairFn>(address(bds::UpdateBar));
    n.update_location = reinterpret_cast<UpdatePairFn>(address(bds::UpdateLocation));
#endif
    return n.create_connection.install(address(bds::CreateConnection), reinterpret_cast<void *>(&createConnection),
                                       bds::CreateConnectionPrologue) &&
           n.send_player_location.install(address(bds::SendPlayerLocation),
                                          reinterpret_cast<void *>(&sendPlayerLocation),
                                          bds::SendPlayerLocationPrologue) &&
#ifdef BEDROCK_THREADS_VERIFY
           n.update_pair.install(address(bds::UpdatePair), reinterpret_cast<void *>(&updatePair)) &&
#endif
#ifdef BEDROCK_THREADS_COUNT
           n.locator_tick.install(address(bds::LocatorTick), reinterpret_cast<void *>(&locatorTick)) &&
#endif
           n.update_place.install(address(bds::UpdatePlace), reinterpret_cast<void *>(&updatePlace)) &&
           n.update_waypoint.install(address(bds::UpdateWaypoint), reinterpret_cast<void *>(&updateWaypoint)) &&
           n.tick_players.install(address(bds::TickPlayers), reinterpret_cast<void *>(&tickPlayers),
                                  bds::TickPlayersPrologue);
}

}  // namespace

std::string enable(const Settings &settings, const endstone::PluginManager &plugins)
{
    auto s = std::make_unique<State>();
    s->settings = settings;
    s->plugins = &plugins;
    s->base = patch::serverBase();
    for (const auto &fn : bds::All) {
        if (!patch::matches(s->base, fn)) {
            return "this is not Bedrock Dedicated Server 1.26.71.1 for Linux, or another plugin has changed it";
        }
    }
    const std::string runtime = "libendstone_runtime.so";
    auto *vtable = static_cast<void **>(patch::symbol(runtime, "_ZTVN8endstone4core26EndstoneBatchedNetworkPeerE"));
    s->is_event_registered = reinterpret_cast<IsEventRegisteredFn>(patch::symbol(
        runtime, "_ZNK8endstone4core21EndstonePluginManager17isEventRegisteredENSt3__117basic_string_viewIcNS2_"
                 "11char_traitsIcEEEE"));
    if (!vtable || !s->is_event_registered) {
        return "this version of Endstone is not supported";
    }
    s->peer_vtable = vtable + 2;
    s->batching = settings.batching;

    const auto address = [base = s->base](const bds::Fn &fn) { return reinterpret_cast<void *>(base + fn.rva); };
    g = std::move(s);
    auto &n = *g;
    auto **player_vtable = reinterpret_cast<void **>(n.base + bds::ServerPlayerTable);
    bool ok = n.update.install(&n.peer_vtable[bds::PeerUpdate], reinterpret_cast<void *>(&update));
    if (ok && settings.fast_lookup) {
        ok = n.get_server_player.install(address(bds::GetServerPlayer), reinterpret_cast<void *>(&getServerPlayer));
    }
    if (ok && settings.batching) {
        n.original_send_packet = reinterpret_cast<SendPacketFn>(n.peer_vtable[bds::PeerSendPacket]);
        ok = n.send_packet.install(&n.peer_vtable[bds::PeerSendPacket], reinterpret_cast<void *>(&sendPacket)) &&
             n.flush.install(&n.peer_vtable[bds::PeerFlush], reinterpret_cast<void *>(&flush)) &&
             n.get_status.install(&n.peer_vtable[bds::PeerGetStatus], reinterpret_cast<void *>(&getStatus)) &&
             n.receive.install(&n.peer_vtable[bds::PeerReceive], reinterpret_cast<void *>(&receive)) &&
             n.destroy_player.install(&player_vtable[bds::PlayerDestroy],
                                      reinterpret_cast<void *>(&destroyPlayer<&State::destroy_player>)) &&
             n.delete_player.install(&player_vtable[bds::PlayerDelete],
                                     reinterpret_cast<void *>(&destroyPlayer<&State::delete_player>)) &&
             n.update_connections.install(address(bds::UpdateConnections), reinterpret_cast<void *>(&updateConnections),
                                          bds::UpdateConnectionsPrologue) &&
             n.send_internal.install(address(bds::SendInternal), reinterpret_cast<void *>(&sendInternal)) &&
             n.send_to_multiple.install(address(bds::SendToMultiple), reinterpret_cast<void *>(&sendToMultiple)) &&
             n.update_visible.install(address(bds::UpdateVisible),
                                      reinterpret_cast<void *>(&changeVisible<&State::update_visible>),
                                      bds::UpdateVisiblePrologue) &&
             n.show_entities.install(address(bds::ShowEntities),
                                     reinterpret_cast<void *>(&showEntities),
                                     bds::ShowEntitiesPrologue) &&
             n.show_entity.install(address(bds::ShowEntity),
                                   reinterpret_cast<void *>(&changeVisible<&State::show_entity>),
                                   bds::ShowEntityPrologue) &&
             n.clear_visible.install(address(bds::ClearVisible),
                                     reinterpret_cast<void *>(&changeVisible<&State::clear_visible>)) &&
             n.reset_visible.install(address(bds::ResetVisible),
                                     reinterpret_cast<void *>(&changeVisible<&State::reset_visible>)) &&
             n.send_for_entity.install(address(bds::SendForEntity), reinterpret_cast<void *>(&sendForEntity),
                                       bds::SendForEntityPrologue) &&
             n.send_for_position.install(address(bds::SendForPosition), reinterpret_cast<void *>(&sendForPosition),
                                         bds::SendForPositionPrologue) &&
             n.send.install(address(bds::Send), reinterpret_cast<void *>(&send)) &&
             n.for_each_user.install(address(bds::ForEachUser), reinterpret_cast<void *>(&forEachUser)) &&
             n.seen_entry.install(address(bds::SeenEntry), reinterpret_cast<void *>(&seenEntry));
        if (ok && settings.threads > 0) {
            n.workers = std::make_unique<Workers>(settings.threads);
            n.use_workers = true;
        }
        if (ok) {
            installLocator(runtime);
        }
    }
    if (!ok) {
        disable();
        return "the system does not allow changing the server's code in memory";
    }
    return {};
}

void disable()
{
    if (!g) {
        return;
    }
    deliverAll();
    settle();
    g->tick_players.remove();
    g->update_waypoint.remove();
    g->update_place.remove();
#ifdef BEDROCK_THREADS_COUNT
    g->locator_tick.remove();
#endif
    g->create_connection.remove();
    g->send_player_location.remove();
#ifdef BEDROCK_THREADS_VERIFY
    g->update_pair.remove();
#endif
    g->update_connections.remove();
    g->destroy_player.remove();
    g->delete_player.remove();
    g->receive.remove();
    g->get_status.remove();
    g->seen_entry.remove();
    g->for_each_user.remove();
    g->send.remove();
    g->send_for_position.remove();
    g->send_for_entity.remove();
    g->update_visible.remove();
    g->show_entities.remove();
    g->show_entity.remove();
    g->clear_visible.remove();
    g->reset_visible.remove();
    g->send_to_multiple.remove();
    g->send_internal.remove();
    g->get_server_player.remove();
    g->send_packet.remove();
    g->update.remove();
    g->flush.remove();
    g.reset();
}

#ifdef BEDROCK_THREADS_SWITCH
void useParts(int which)
{
    parts = which;
}
#endif

void useWorkers(bool use)
{
    if (g) {
        g->use_workers = use && g->workers;
    }
}

Totals totals()
{
#ifdef BEDROCK_THREADS_VERIFY
    std::printf("VERIFY %lu sends compared, %lu of them worked out later: %lu missing, %lu extra, %lu out of order\n",
                verify.checked, verify.checked_later, verify.missing,
                verify.extra, verify.unordered);
    for (const auto &[kind, n] : verify.kinds) {
        std::printf("VERIFY %lu %s\n", n, kind.c_str());
    }
#endif
#ifdef BEDROCK_THREADS_COUNT
    for (const auto &[what, c] : counted) {
        std::printf("COUNT %s packets %lu sends %lu bytes %lu ticks %lu\n", what.c_str(), c.packets, c.sends, c.bytes,
                    g->round);
    }
    counted.clear();
    for (const auto &[what, n] : rounds) {
        std::printf("COUNT %d rounds %lu, in ticks %lu\n", what, n, ticks[what]);
    }
    for (const auto &[what, ns] : times) {
        std::printf("TIME %s %.3f ms per round\n", what.c_str(), static_cast<double>(ns) / 1e6 / static_cast<double>(rounds[std::stoi(what)]));
    }
#endif
    return g ? g->totals : Totals{};
}

}  // namespace network
