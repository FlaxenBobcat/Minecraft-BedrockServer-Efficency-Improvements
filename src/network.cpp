#include "network.h"

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cmath>
#include <cstdio>
#include <cstring>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <vector>

#include <pthread.h>
#include <sched.h>

#include "bds.h"
#include "compress.h"
#include "patch.h"
#include "sockets.h"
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
using LookAroundFn = void (*)(void *level, const void *tick);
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
struct MayTell {
    std::uint64_t interval;
    bool now;
};
using MayTellOfMoveFn = MayTell (*)(void *tracker, void *player);
using AddRecipientFn = bool (*)(void *closure, void *player);
using TickPlayersFn = void (*)(void *manager);
using UpdateWaypointFn = void (*)(void *manager, void *waypoint);
using CreateConnectionFn = void (*)(void *manager, void *viewer, void *waypoint);
using SendPlayerLocationFn = void (*)(void *manager, const void *viewer, const void *waypoint, const void *position);
using UpdatePlaceFn = bool (*)(void *waypoint, const void *player);
using LocatorTickFn = void (*)(void *manager, void *player, bool enabled);
using UpdatePairFn = void (*)(void *pair);
using UniqueIdFn = std::int64_t *(*)(void *actor);
using EachPlayerFn = void (*)(const void *dimension, bool (*f)(void *, void *), void *object);
using PlayerOfEntityFn = void *(*)(void *entity, bool even_if_removed);
using DimensionOfFn = const int *(*)(const void *actor);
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
// From this many players on, some things that nobody notices are done less often
#ifdef BEDROCK_THREADS_VERIFY
constexpr std::size_t kManyPlayers = 40;
#else
constexpr std::size_t kManyPlayers = 100;
#endif
constexpr unsigned kLocatorTicks = 4;  // the locator bar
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
std::map<std::pair<int, std::uintptr_t>, std::pair<std::uint64_t, std::uint64_t>> askers;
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

// The same for packets that are known by a few numbers in them: which entity they are about, or all of what they say
struct RepeatedKnown {
    std::array<std::uint64_t, 4> what{};  // the kind of packet, then the numbers
    std::uint64_t moment = 0;             // the round, or the time of telling everyone about new entities
    std::int64_t time = 0;
    std::uint32_t number = 0, size = 0;
    std::uint8_t sub_id = 0;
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
// Endstone's list of the players who are online, one entry for each of the server's own weak references
struct User {
    void *registry, *registry_control;
    std::uint32_t entity;
};
struct ActivePlayer {
    User user;
    void *context, *registry;
    std::uint32_t entity;
    alignas(8) bool present;
    char *player;
};
static_assert(sizeof(User) == 0x18 && sizeof(ActivePlayer) == 0x40 && offsetof(ActivePlayer, present) == 0x30);
template <typename T>
struct Range {
    T *first, *last;
};

// The same list, with only what is needed to go through it quickly
struct Told {
    char *player;
    bool ready;  // the entries are as UpdateVisible leaves them, but for those below
    void *first = nullptr, *last = nullptr;  // entries to add or remove, taken out of the map
    std::size_t count = 0;
};
struct Online {
    std::vector<std::uint32_t> users;  // everyone's entity
    const void *control = nullptr;     // what all of their references share
    std::vector<char *> players;       // those who are there; all of them are ServerPlayers, which tell when they go
    // While everyone is being pushed, nobody moves yet: where players are then, one list for each side of their boxes
    std::array<std::vector<float>, 6> boxes;
    std::vector<int> dimensions;
};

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
    std::vector<std::uint32_t> users;  // who was online when it was last done
    unsigned waited = 0;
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
    patch::Hook each_player;
    Online online;
    std::vector<Told> told;     // looked at by the workers before everyone is told about new entities
    std::size_t told_next = 0;  // whose turn it is, most likely
    void *hidden = nullptr;     // the player whose list is hidden from UpdateVisible right now
    const Range<ActivePlayer> *active_players = nullptr;
    PlayerOfEntityFn player_of_entity = nullptr;
    DimensionOfFn dimension_of = nullptr;
    const void *registry = nullptr, *dimension_ids = nullptr;  // a registry, and its storage of actors' dimensions
    patch::Hook tick_players, update_waypoint, create_connection, send_player_location, update_place;
    patch::Hook locator_tick;
    patch::Hook touch_others, look_around;
    patch::SlotHook push_everyone;
    bool asked_priority = false;
    int old_policy = 0;
    sched_param old_priority{};
    bool pushing = false;
    bool touching = false;        // a player is looking for what it touches, which does not matter to other players
    bool may_skip_touched = false;
    std::uint64_t looked = 0;     // times the server wanted to work out who sees what
    std::uint64_t server_ticks = 0;
#ifdef BEDROCK_THREADS_VERIFY
    patch::Hook update_pair;
    UpdatePairFn update_bar = nullptr, update_location = nullptr;
#endif
    patch::SlotHook send_packet, update, flush, get_status, receive, destroy_player, delete_player;
#ifdef BEDROCK_THREADS_VERIFY
    patch::SlotHook player_can_see;
#endif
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
    std::uint64_t tellings = 0;
    std::vector<RepeatedItem> items;
    std::array<RepeatedKnown, 1024> known;  // each at the place its hash gives, until another one takes it
    std::array<std::uint32_t, 128> terrain_checks{};  // packets with terrain written so far, by what is in them
    bool terrain_wrong = false;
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

[[nodiscard]] bool manyPlayers()
{
    return g->settings.many_players && g->online.players.size() >= kManyPlayers;
}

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
            // This sends the batch: another thread will want it compressed
            if (PART(1048576)) {
                compress::offer(*at<std::string *>(batchOf(p.peer), bds::PeerBatchBuffer));
            }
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

// The game waits for nothing but its own thread, so that one goes before all others on the machine. Threads that it starts
// do not. Needs a server that runs as root, or with CAP_SYS_NICE.
void raisePriority()
{
    auto &s = *g;
    if (!s.settings.priority || std::thread::hardware_concurrency() < 4) {
        return;
    }
    s.old_policy = sched_getscheduler(0);
    if (s.old_policy < 0 || sched_getparam(0, &s.old_priority) != 0) {
        return;
    }
    const sched_param lowest{.sched_priority = sched_get_priority_min(SCHED_FIFO)};
    s.totals.priority = sched_setscheduler(0, SCHED_FIFO | SCHED_RESET_ON_FORK, &lowest) == 0;
}

void lowerPriority()
{
    if (g->totals.priority) {
        sched_setscheduler(0, g->old_policy, &g->old_priority);
        g->totals.priority = false;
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
    if (++s.server_ticks % 20 == 0) {
        compress::setLevel(manyPlayers() && PART(2097152) ? 1 : 6);
    }
    if (!s.asked_priority) {
        s.asked_priority = true;
        raisePriority();
    }
    if (s.server_ticks % 10 == 0) {
        sockets::update(PART(524288), true);
    }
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
    float most;  // entries per bucket

    // Stands for what comes before the first entry
    [[nodiscard]] Node *head() { return reinterpret_cast<Node *>(&first); }
    // Takes out the entry after `before`, as the server does
    void take(Node *before, Node *n)
    {
        const auto mine = place(n->hash);
        auto *next = n->next;
        if ((before == head() || place(before->hash) != mine) && (!next || place(next->hash) != mine)) {
            buckets[mine] = nullptr;
        }
        if (next && place(next->hash) != mine) {
            buckets[place(next->hash)] = before;
        }
        before->next = std::exchange(n->next, nullptr);
        --size;
    }
    void put(Node *n)
    {
        auto *&before = buckets[place(n->hash)];
        ++size;
        if (before) {
            n->next = std::exchange(before->next, n);
            return;
        }
        n->next = std::exchange(first, n);
        before = head();
        if (n->next) {
            buckets[place(n->next->hash)] = n;
        }
    }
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
              bds::PlayerSeenCount == bds::PlayerSeen + offsetof(SeenMap, size) && offsetof(SeenMap, most) == 0x20);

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
#ifdef BEDROCK_THREADS_VERIFY
// Nobody may ask what a player sees while its list is hidden
bool playerCanSee(void *player, void *actor)
{
    if (onServerThread()) {
        ++verify.kinds[player == g->hidden ? "WRONG look ahead, asked" : "ok asked what a player sees"];
    }
    return g->player_can_see.original<bool (*)(void *, void *)>()(player, actor);
}
#endif

[[nodiscard]] std::uintptr_t playerCanSeeAddress()
{
#ifdef BEDROCK_THREADS_VERIFY
    return reinterpret_cast<std::uintptr_t>(&playerCanSee);
#else
    return g->base + bds::CanSee.rva;
#endif
}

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
                  at<std::uintptr_t>(at<void *>(player, 0), bds::PlayerCanSee) == playerCanSeeAddress();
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

// ---- Going through the players in a dimension ----

// An entity's place in a sparse set, or -1 if it is not there
[[nodiscard]] std::uint32_t placeOf(const void *set, std::size_t sparse, std::uint32_t entity)
{
    constexpr std::uint32_t mask = 0x3ffff;
    const auto &pages = at<Range<std::uint32_t *>>(set, sparse);
    const auto page = (entity & mask) >> 11;
    if (page >= static_cast<std::size_t>(pages.last - pages.first) || !pages.first[page]) {
        return UINT32_MAX;
    }
    const auto found = pages.first[page][entity & 0x7ff];
    return ((entity & ~mask) ^ found) < mask ? found & mask : UINT32_MAX;
}

// A registry's storage of one kind of component, or null. It keeps these for good.
[[nodiscard]] const void *storageOf(const void *registry, std::uint32_t kind)
{
    const auto &buckets = at<Range<std::size_t>>(registry, 0x38);
    const auto *nodes = at<const char *>(registry, 0x50);
    if (buckets.first == buckets.last) {
        return nullptr;
    }
    for (auto i = buckets.first[(buckets.last - buckets.first - 1) & kind]; i != SIZE_MAX;) {
        const auto *node = nodes + i * 0x20;
        if (at<std::uint32_t>(node, 8) == kind) {
            return at<const void *>(node, 0x10);
        }
        i = at<std::size_t>(node, 0);
    }
    return nullptr;
}

// An entity's component, or null
[[nodiscard]] const char *componentOf(const void *storage, std::uint32_t entity, std::size_t size)
{
    const auto place = storage ? placeOf(storage, bds::StorageSparse, entity) : UINT32_MAX;
    return place != UINT32_MAX ? at<const char *const *>(storage, bds::StorageValues)[place >> 7] + (place & 0x7f) * size
                               : nullptr;
}

[[nodiscard]] int dimensionOf(const char *player)
{
    auto &s = *g;
    const auto *registry = at<const void *>(player, bds::ActorRegistry);
    if (registry != s.registry) {
        s.dimension_ids = storageOf(registry, bds::DimensionKind);
        s.registry = s.dimension_ids ? registry : nullptr;
    }
    const auto *id = componentOf(s.dimension_ids, at<std::uint32_t>(player, bds::ActorEntity), sizeof(int));
    return id && s.registry ? at<int>(id, 0) : *s.dimension_of(player);
}

// Calls f for every player who is online, not removed and in this dimension, as Endstone does. Most of the time goes into
// waiting for memory, so `mayMatter` can say early that f would do nothing for a player. If all it looks at is behind one
// pointer of the player, `Early` says where that is, and `Part` which part of it: then it is asked before anything else.
// What it sees may be out of date if the player is about to go, but the memory is still there: the server never gives back
// that of components.
template <std::size_t Early = 0, std::size_t Part = 0, typename F, typename M>
void walkPlayers(int dimension, F &&f, M &&mayMatter)
{
    const auto &players = g->online.players;
    for (std::size_t i = 0; i < players.size(); ++i) {
        auto *player = players[i];
        // Ask for the memory of those who come next in advance: first the player, then what it points to
        if (i + 12 < players.size()) {
            const auto *next = players[i + 12];
            __builtin_prefetch(next + (Early ? Early : bds::ActorRegistry));
            if (!Early) {
                __builtin_prefetch(next + bds::ActorPosition);
                __builtin_prefetch(next + bds::ActorRemoved);
            }
        }
        if (i + 6 < players.size()) {
            const auto *next = players[i + 6];
            if (Early) {
                __builtin_prefetch(at<const char *>(next, Early) + Part);
            }
            else {
                __builtin_prefetch(at<const char *>(next, bds::ActorPosition));
                __builtin_prefetch(at<const char *>(next, bds::ActorBox));
            }
        }
        if (Early && !mayMatter(player)) {
            continue;
        }
        const auto *registry = at<const void *>(player, bds::ActorRegistry);
        if (placeOf(registry, bds::RegistrySparse, at<std::uint32_t>(player, bds::ActorEntity)) <
                at<std::size_t>(registry, bds::RegistryAlive) &&
            (Early || mayMatter(player)) && !at<bool>(player, bds::ActorRemoved) && dimensionOf(player) == dimension && !f(player)) {
            break;
        }
    }
}

// Lists who is online, after Endstone has done so
void listOnline()
{
    auto &s = *g;
    auto &o = s.online;
    o.users.clear();
    o.players.clear();
    o.boxes[0].clear();
    const auto active = *s.active_players;
    if (active.first == active.last) {
        return;
    }
    o.control = active.first->user.registry_control;
    for (const auto *a = active.first; a != active.last; ++a) {
        const bool there = a->present && placeOf(a->registry, bds::RegistrySparse, a->entity) <
                                             at<std::size_t>(a->registry, bds::RegistryAlive);
        if (a->user.registry_control != o.control ||
            (there && (!a->player || at<std::uintptr_t>(a->player, 0) != s.base + bds::ServerPlayerTable ||
                       at<const void *>(a->player, bds::ActorRegistry) != a->registry ||
                       at<std::uint32_t>(a->player, bds::ActorEntity) != a->entity))) {
            // Something this does not know: leave it all to Endstone
            o.users.clear();
            o.players.clear();
            return;
        }
        o.users.push_back(a->user.entity);
        if (there) {
            o.players.push_back(a->player);
        }
    }
}

// Is that list still right?
[[nodiscard]] bool onlineIsKnown(const void *dimension)
{
    const auto &o = g->online;
    const auto users =
        *bds::vcall<const Range<const User> *>(at<void *>(dimension, bds::DimensionLevel), bds::LevelGetActiveUsers);
    const auto count = static_cast<std::size_t>(users.last - users.first);
    if (count != o.users.size() || count == 0) {
        return false;
    }
    std::uint64_t different = 0;
    for (std::size_t i = 0; i < count; ++i) {
        const auto &user = users.first[i];
        different |= (user.entity ^ o.users[i]) | (reinterpret_cast<std::uintptr_t>(user.registry_control) ^
                                                   reinterpret_cast<std::uintptr_t>(o.control));
    }
    return different == 0;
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
    static constexpr auto isNear = [](const Context &context, const char *player) {
        const auto *view = at<const char *>(player, bds::PlayerView);
        if (player == context.except || !view) {
            return false;
        }
        // As the server does it, down to what happens when numbers get too large
        const auto x = static_cast<std::uint32_t>(context.x) - at<std::uint32_t>(view, bds::ViewX);
        const auto z = static_cast<std::uint32_t>(context.z) - at<std::uint32_t>(view, bds::ViewZ);
        const auto radius = at<std::uint32_t>(view, bds::ViewRadius) + bds::ViewMargin;
        return x * x + z * z < radius * radius;
    };
    static constexpr auto add = [](Context &context, char *player) {
        const auto &n = neighbour(context.dimension, context.network, player, context.place);
#ifdef BEDROCK_THREADS_VERIFY
        context.keys.push_back(n.key);
#endif
        if (n.pending) {
            g->near.push_back(n.pending);
        }
    };
    if (PART(2048) && onlineIsKnown(dimension)) {
        // Whether a player is near is the quickest to find out, so that comes before whether it is really there
        context.place = SIZE_MAX;
        walkPlayers<bds::PlayerView, bds::ViewX>(
            bds::vcall<int>(dimension, bds::DimensionGetId),
            [&](char *player) {
                add(context, player);
                return true;
            },
            [&](const char *player) {
                ++context.place;
                return isNear(context, player);
            });
    }
    else {
        const auto each = [](void *c, void *player) -> bool {
            auto &context = *static_cast<Context *>(c);
            if (isNear(context, static_cast<const char *>(player))) {
                add(context, static_cast<char *>(player));
            }
            ++context.place;
            return true;
        };
        bds::vcall<void>(dimension, bds::DimensionForEachPlayer, +each, static_cast<void *>(&context));
    }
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

// What says that a packet is the same as an earlier one. False if this kind is not looked at.
[[nodiscard]] bool knownBy(std::uintptr_t type, const void *packet, RepeatedKnown &r)
{
    const auto &s = *g;
    const auto take = [&](std::size_t to, std::size_t from, std::size_t size) {
        std::memcpy(&r.what[to], static_cast<const char *>(packet) + from, size);
    };
    r.what[0] = type;
    // Nothing in the world changes until all players have been told, and the server makes these packets without
    // looking at who gets them, so the same entity is also the same packet
    r.moment = s.tellings;
    switch (type) {
    case bds::AddActorPacket:
        take(1, bds::AddActorEntity, 16);
        return s.telling && PART(4096);
    case bds::AddPlayerPacket:
        take(1, bds::AddPlayerEntity, 16);
        take(3, bds::AddPlayerRuntimeId, 8);
        return s.telling && PART(4096);
    case bds::RemoveActorPacket:
        take(1, bds::RemoveActorEntity, 8);
        return s.telling && PART(4096);
    case bds::PlayerLocationPacket:
        take(1, bds::PlayerLocationContent, 24);
        r.moment = s.round;
        return PART(16384);
    default:
        return false;
    }
}

void sendKnown(void *network, const void *id, void *packet, std::uint8_t sub_id, RepeatedKnown &now_sent)
{
    auto &s = *g;
    std::uint64_t hash = sub_id;
    for (const auto n : now_sent.what) {
        hash = (hash ^ n) * 0x9e3779b97f4a7c15ULL;
        hash ^= hash >> 32;
    }
    auto &r = s.known[hash % s.known.size()];
    if (r.moment == now_sent.moment && r.sub_id == sub_id && r.what == now_sent.what &&
        trySendAgain(network, id, packet, r)) {
        return;
    }
    r.moment = 0;
    if (sendFirst(network, id, packet, sub_id)) {
        now_sent.number = static_cast<std::uint32_t>(s.captured);
        now_sent.size = static_cast<std::uint32_t>(s.packets[now_sent.number].data.size());
        now_sent.sub_id = sub_id;
        now_sent.time = now();
        r = now_sent;
    }
}

// Writes a packet with terrain. All of it is in the packet already; the server's own way, which finds out about every
// value from a description of the packet, takes many times as long. Returns what is in it, for `sendTerrain`.
std::size_t writeTerrain(void *packet, std::uint8_t sub_id, std::string &out)
{
    const auto *list = at<const char *>(packet, bds::SubChunkList), *end = at<const char *>(packet, bds::SubChunkList + 8);
    const auto dataOf = [](const char *sub_chunk) {
        return at<bool>(sub_chunk, bds::SubChunkHasData) ? std::string_view(at<std::string>(sub_chunk, bds::SubChunkData))
                                                         : std::string_view();
    };
    std::size_t most = 64;
    for (const auto *c = list; c != end; c += bds::SubChunkSize) {
        most += 600 + dataOf(c).size();
    }
    out.clear();
    out.reserve(most);
    const auto number = [&out](std::uint32_t n) {
        for (; n >= 0x80; n >>= 7) {
            out.push_back(static_cast<char>(n | 0x80));
        }
        out.push_back(static_cast<char>(n));
    };
    const auto dimension = at<std::int32_t>(packet, bds::SubChunkDimension);
    std::size_t kind = std::min<std::uint32_t>(static_cast<std::uint32_t>(dimension), 3);
    number(static_cast<std::uint32_t>(bds::vcall<int>(packet, bds::PacketGetId)) | std::uint32_t{sub_id} << 10 |
           std::uint32_t{at<std::uint8_t>(packet, bds::PacketSubId)} << 12);
    out.push_back(at<char>(packet, bds::SubChunkCached));
    number(static_cast<std::uint32_t>(dimension) << 1 ^ static_cast<std::uint32_t>(dimension >> 31));
    out.append(static_cast<const char *>(packet) + bds::SubChunkCentre, 12);
    number(static_cast<std::uint32_t>((end - list) / bds::SubChunkSize));
    for (const auto *c = list; c != end; c += bds::SubChunkSize) {
        const bool has_data = at<bool>(c, bds::SubChunkHasData), has_blob = at<bool>(c, bds::SubChunkHasBlob);
        out.append(c + bds::SubChunkOffset, 3);
        out.push_back(at<char>(c, bds::SubChunkResult));
        out.push_back(has_data ? 1 : 0);
        if (has_data) {
            const auto data = dataOf(c);
            number(static_cast<std::uint32_t>(data.size()));
            out.append(data);
        }
        for (const auto place : {bds::SubChunkHeights, bds::SubChunkRendered}) {
            const auto *heights = c + place;
            const bool has_rows = at<bool>(heights, bds::HeightsHasRows);
            out.push_back(*heights);
            out.push_back(has_rows ? 1 : 0);
            for (std::size_t row = 0; has_rows && row < 16; ++row) {
                out.push_back(16);
                out.append(heights + bds::HeightsRows + row * 16, 16);
            }
            kind |= *heights > 2 ? 4 : 0;
        }
        out.push_back(has_blob ? 1 : 0);
        if (has_blob) {
            out.append(c + bds::SubChunkBlob, 8);
        }
        kind |= (at<char>(c, bds::SubChunkResult) != 1 ? 8 : 0) | (has_data ? 0 : 16) | (has_blob ? 32 : 0);
    }
    return kind | (sub_id != 0 ? 64 : 0);
}

// Terrain that a player asked for. As a precaution the first packets of each kind, and later on one in 256, are also
// written by the server. Should they ever differ, the server's one is sent, and the server writes all of them from then
// on.
[[nodiscard]] bool sendTerrain(void *network, const void *id, void *packet, std::uint8_t sub_id)
{
    auto &s = *g;
    if (s.terrain_wrong || !collectable(packet) || at<std::uint8_t>(packet, bds::SubChunkCached) != 0 ||
        !nobodyFilters(static_cast<char *>(network) - bds::NetworkBase)) {
        return false;
    }
    auto number = static_cast<std::uint32_t>(s.packet_count);
    if (s.packets.size() == number) {
        s.packets.emplace_back();
    }
    ++s.packet_count;
    auto &written = s.packets[number].data;
    auto &checks = s.terrain_checks[writeTerrain(packet, sub_id, written)];
    s.packets[number].reliability = at<int>(packet, bds::PacketReliability);
#ifndef BEDROCK_THREADS_VERIFY
    if (checks < 16 || checks % 256 == 0)
#endif
    {
        s.capture = State::Capture::Only;
        s.captured = -1;
        s.send.original<SendFn>()(network, id, packet, sub_id);
        s.capture = State::Capture::No;
        if (s.captured < 0) {
            return false;
        }
        const auto theirs = static_cast<std::uint32_t>(s.captured);
        const bool same = s.packets[theirs].data == s.packets[number].data;
#ifdef BEDROCK_THREADS_VERIFY
        ++verify.kinds[(same ? "ok terrain, kind " : "DIFFERENT terrain, kind ") +
                       std::to_string(&checks - s.terrain_checks.data())];
#endif
        if (!same) {
            s.terrain_wrong = s.totals.terrain_wrong = true;
            number = theirs;
        }
    }
    ++checks;
    const Repeated r{s.round, number, static_cast<std::uint32_t>(s.packets[number].data.size()), sub_id, now(), {}};
#ifdef BEDROCK_THREADS_COUNT
    countPacket("terrain", bds::vcall<int>(packet, bds::PacketGetId), 1, r.size);
#endif
    return sendAgain(network, id, packet, r);
}

void send(void *network, const void *id, void *packet, std::uint8_t sub_id)
{
    auto &s = *g;
    if (onServerThread() && canCollect()) {
        const auto type = at<std::uintptr_t>(packet, 0) - s.base;
        if (type == bds::MoveDeltaPacket && PART(2)) {
            sendMove(network, id, packet, sub_id);
            return;
        }
        if (type == bds::AddItemPacket && s.telling && PART(4)) {
            sendItem(network, id, packet, sub_id);
            return;
        }
        if (type == bds::SubChunkPacket) {
            if (PART(8192) && sendTerrain(network, id, packet, sub_id)) {
                return;
            }
        }
        else if (RepeatedKnown known; knownBy(type, packet, known)) {
            sendKnown(network, id, packet, sub_id, known);
            return;
        }
    }
    s.send.original<SendFn>()(network, id, packet, sub_id);
}

// Telling players about new entities and about those that are gone goes through everything each of them sees, mostly to
// find that nothing has changed. The workers do that beforehand, and leave the entries as UpdateVisible would.
void lookAhead()
{
    auto &s = *g;
    s.told.clear();
    s.told_next = 0;
    std::uint64_t entries = 0;
    for (const auto *player : s.online.players) {
        entries += at<std::uint64_t>(player, bds::PlayerSeenCount);
    }
    if (!PART(1024) || !s.use_workers || entries < kParallelLooks) {
        return;
    }
    TIMED(look_ahead);
    resolve();
    for (auto *player : s.online.players) {
        s.told.push_back({player, false});
    }
    forEach(s.told.size(), true, [&s](std::size_t i) {
        auto &told = s.told[i];
        auto &map = at<SeenMap>(told.player, bds::PlayerSeen);
        if (map.bucket_count == 0 || map.most != 1.0F) {
            return;
        }
        auto *before = map.head();
        while (auto *n = before->next) {
            auto &state = at<std::uint32_t>(n, bds::SeenState);
            if (state == bds::SeenNew || state == bds::SeenGone) {
                map.take(before, n);
                (told.last ? static_cast<SeenMap::Node *>(told.last)->next : reinterpret_cast<SeenMap::Node *&>(told.first)) = n;
                told.last = n;
                ++told.count;
                continue;
            }
            if (state == bds::SeenStill) {
                state = bds::SeenGone;  // unless it is seen again until the next time
            }
            at<void *>(n, bds::SeenActor) = nullptr;
            before = n;
        }
        told.ready = true;
    });
}

// Puts entries back that were taken out
void putBack(SeenMap &map, SeenMap::Node *list)
{
    while (list) {
        auto *n = std::exchange(list, list->next);
        if (auto *known = map.find(n->id, n->hash)) {
            // Added again in the meantime, which is not known to happen. The spare one is left alone, as it is the server's.
            std::memcpy(reinterpret_cast<char *>(known) + bds::SeenFlag, reinterpret_cast<char *>(n) + bds::SeenFlag,
                        bds::SeenActor + sizeof(void *) - bds::SeenFlag);
#ifdef BEDROCK_THREADS_VERIFY
            ++verify.kinds["WRONG look ahead, twice"];
#endif
            continue;
        }
        map.put(n);
    }
}

// For a player who was not told after all, or for whom something changes before that
void undoLookAhead(Told &told)
{
    if (!told.ready) {
        return;
    }
    told.ready = false;
    auto &map = at<SeenMap>(told.player, bds::PlayerSeen);
    for (auto *n = map.first; n; n = n->next) {
        if (auto &state = at<std::uint32_t>(n, bds::SeenState); state == bds::SeenGone) {
            state = bds::SeenStill;
        }
    }
    putBack(map, static_cast<SeenMap::Node *>(told.first));
#ifdef BEDROCK_THREADS_VERIFY
    ++verify.kinds["ok look ahead, undone"];
#endif
}

#ifdef BEDROCK_THREADS_VERIFY
// Is every entry where a search finds it, and is the number of them right?
void checkMap(const SeenMap &map, bool all_done)
{
    std::size_t count = 0;
    for (const auto *n = map.first; n; n = n->next) {
        ++count;
        const auto state = at<std::uint32_t>(n, bds::SeenState);
        ++verify.kinds[map.find(n->id, n->hash) != n ? "WRONG look ahead, not found"
                       : !all_done || ((state == bds::SeenGone || state == 0) && !at<void *>(n, bds::SeenActor))
                           ? "ok look ahead, entries" : "WRONG look ahead, entries"];
    }
    ++verify.kinds[count == map.size ? "ok look ahead, size" : "WRONG look ahead, size"];
}
#endif

[[nodiscard]] Told *toldOf(const void *player)
{
    auto &s = *g;
    for (std::size_t i = 0; i < s.told.size(); ++i) {
        auto &told = s.told[(s.told_next + i) % s.told.size()];
        if (told.player == player) {
            s.told_next = (s.told_next + i + 1) % s.told.size();
            return &told;
        }
    }
    return nullptr;
}

void *updateVisible(void *player, void *b, void *c, void *d)
{
    auto &s = *g;
    const auto original = s.update_visible.original<ChangeVisibleFn>();
    if (!onServerThread()) {
        return original(player, b, c, d);
    }
    resolve();
    auto *told = toldOf(player);
    if (!told || !told->ready || s.hidden) {
        return original(player, b, c, d);
    }
#ifdef BEDROCK_THREADS_VERIFY
    if (s.round % 2 == 0) {
        // Do the entries look the same if the server goes through them?
        undoLookAhead(*told);
        checkMap(at<SeenMap>(player, bds::PlayerSeen), false);
        auto *result = original(player, b, c, d);
        checkMap(at<SeenMap>(player, bds::PlayerSeen), true);
        return result;
    }
#endif
    told->ready = false;
    // It gets to see only what is to be added or removed: a small map of its own, that never has to grow
    auto &map = at<SeenMap>(player, bds::PlayerSeen);
    const auto whole = map;
    SeenMap::Node *bucket = told->first ? map.head() : nullptr;
    map = {&bucket, 1, static_cast<SeenMap::Node *>(told->first), told->count, 1e18F};
    if (told->last) {
        static_cast<SeenMap::Node *>(told->last)->next = nullptr;
    }
    s.hidden = player;
    auto *result = original(player, b, c, d);
    s.hidden = nullptr;
    auto *left = map.first;
    map = whole;
#ifdef BEDROCK_THREADS_VERIFY
    ++verify.kinds[told->count ? "ok look ahead, some" : "ok look ahead, none"];
#endif
    putBack(map, left);
#ifdef BEDROCK_THREADS_VERIFY
    checkMap(map, true);
#endif
    return result;
}

void forEachUser(const void *users, const void *function)
{
    auto &s = *g;
    const auto *f = at<const void *>(function, 0x20);
    const bool telling = f && !s.telling && onServerThread() &&
                         at<std::uintptr_t>(at<void *>(f, 0), 0x30) == s.base + bds::UpdateVisibleForUser;
    if (telling) {
        s.items.clear();
        ++s.tellings;
        s.telling = true;
        TIMED(tell_about_entities);
        lookAhead();
        s.for_each_user.original<ForEachUserFn>()(users, function);
        for (auto &told : s.told) {
            undoLookAhead(told);
        }
        s.told.clear();
        s.telling = false;
        return;
    }
    s.for_each_user.original<ForEachUserFn>()(users, function);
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
    for (auto &told : s.told) {
        undoLookAhead(told);
    }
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
        if (auto *told = toldOf(player)) {
            undoLookAhead(*told);
        }
#ifdef BEDROCK_THREADS_VERIFY
        if (player == g->hidden) {
            ++verify.kinds["WRONG look ahead, changed"];
        }
#endif
    }
    return (g.get()->*Which).template original<ChangeVisibleFn>()(player, b, c, d);
}

// The workers may still be finding out what the player sees
template <patch::SlotHook State::*Which>
void destroyPlayer(void *player)
{
    if (onServerThread()) {
        settle();
        g->online = {};
        if (auto *told = toldOf(player)) {
            undoLookAhead(*told);
            *told = {};
        }
    }
    (g.get()->*Which).template original<DestroyFn>()(player);
}

// ---- What the server asks about the players in a dimension ----

// Which chunk a player is in, or nothing if it is too far out to be sure
[[nodiscard]] std::optional<std::array<int, 2>> chunkOf(const char *player)
{
    const auto *position = at<const float *>(player, bds::ActorPosition);
    const auto floor = [](float v) {
        const auto whole = static_cast<int>(v);
        return whole - (static_cast<float>(whole) > v);
    };
    const auto x = position[0], z = position[2];
    if (!(std::abs(x) < 1e9F) || !(std::abs(z) < 1e9F)) {
        return std::nullopt;
    }
    return std::array{floor(x) >> 4, floor(z) >> 4};
}

// Lists who is told now that an entity moved. The further away, the less often: the rule for that is the same for all
// players, but the server copies it, with all that belongs to it, for each of them. False if this has to go the usual way.
[[nodiscard]] bool listMoveRecipients(int dimension, AddRecipientFn add, void *object)
{
    auto &s = *g;
    const auto value = [&](std::uintptr_t rva) -> std::uint64_t & { return *reinterpret_cast<std::uint64_t *>(s.base + rva); };
    auto *tracker = at<char *>(object, bds::MoveTracker);
    auto *actor = at<char *>(tracker, 0);
    auto &to_all = at<bool>(object, bds::MoveToAll);
    if (static_cast<std::uint16_t>(value(bds::MoveSwitches)) != 0 || to_all || s.online.players.empty() ||
        at<std::uintptr_t>(at<void *>(at<void *>(object, bds::MoveDimension), 0), bds::DimensionCanSee) !=
            s.base + bds::CanSeeThunk.rva) {
        return false;
    }
    const auto *registry = at<const void *>(actor, bds::ActorRegistry);
    const auto entity = at<std::uint32_t>(actor, bds::ActorEntity);
    const auto *rule = componentOf(storageOf(registry, bds::MoveRuleKind), entity, bds::MoveRuleSize);
    const auto tick = *bds::vcall<const std::uint64_t *>(at<void *>(actor, bds::ActorLevel), bds::LevelGetTick);
    float distance = 0;
    std::uint64_t interval = 0;
    bool counted = false;
    if (rule) {
        const auto *ride = componentOf(storageOf(registry, bds::RideKind), entity, sizeof(int));
        if (!ride) {
            return false;
        }
        if (at<std::uint64_t>(rule, bds::MoveRuleTick) != tick) {
            // The server works the rule out when first asked in a tick
            reinterpret_cast<MayTellOfMoveFn>(s.base + bds::MayTellOfMove.rva)(tracker, s.online.players.front());
            --value(bds::MovesAsked);
            if (at<std::uint64_t>(rule, bds::MoveRuleTick) != tick) {
                return false;
            }
        }
        counted = at<bool>(rule, bds::MoveRuleCounted);
        const auto *grounded = storageOf(registry, bds::OnGroundKind);
        const bool on_ground = grounded && placeOf(grounded, bds::StorageSparse, entity) != UINT32_MAX;
        // Whoever starts to fall, lands, mounts or dismounts is shown at once
        if ((at<std::uint8_t>(tracker, bds::TrackerFlags) & 1) == on_ground && at<int>(ride, 0) == at<int>(tracker, bds::TrackerRide)) {
            distance = at<float>(rule, bds::MoveRuleDistance);
            interval = at<std::uint64_t>(rule, bds::MoveRuleInterval);
        }
    }
    const auto most = 0.0F > distance ? 0.0F : distance;
    const auto share = static_cast<float>(interval) * bds::MoveShare;
    const auto &told = at<SeenMap>(tracker, bds::TrackerTold);
    const auto &list = *at<Range<char> *>(object, bds::MoveList);
    const auto id = idOf(actor);
    const auto hash = hashOf(id);
    const auto *from = at<const float *>(actor, bds::ActorPosition);
    walkPlayers(
        dimension,
        [&](char *player) {
            const auto player_id = idOf(player);
            if (player_id != id && !at<SeenMap>(player, bds::PlayerSeen).find(id, hash)) {
                return true;
            }
            ++value(bds::MovesAsked);
            std::uint64_t wait = 0;
            if (interval != 0) {
                const auto *to = at<const float *>(player, bds::ActorPosition);
                const auto x = from[0] - to[0], y = from[1] - to[1], z = from[2] - to[2];
                const auto away = std::sqrt(z * z + (x * x + y * y));
                const auto part = share * (most >= away ? away / most : 1.0F);
                wait = part >= 0 ? static_cast<std::uint64_t>(part) : 0;
            }
            const auto *last = told.find(player_id, hashOf(player_id));
            if (tick < (last ? at<std::uint64_t>(last, sizeof(SeenMap::Node)) : 0) + wait) {
                value(bds::MovesHeldBack) += counted;
                return true;
            }
            ++value(bds::MovesTold);
            // The server adds the player without asking again
            const auto *end = list.last;
            to_all = true;
            add(object, player);
            to_all = false;
            if (list.last != end) {
                at<std::uint64_t>(list.last - bds::MoveRecipientSize, bds::MoveRecipientInterval) = wait;
            }
            return true;
        },
        [](const char *) { return true; });
    return true;
}

// Calls f for the players whose box touches this one, while everyone is being pushed
template <typename F>
void pushedPlayers(int dimension, const std::array<float, 3> &low, const std::array<float, 3> &high, F &&f)
{
    auto &o = g->online;
    const auto count = o.players.size();
    if (o.boxes[0].size() != count) {
        for (auto &side : o.boxes) {
            side.resize(count);
        }
        o.dimensions.assign(count, -1);
        for (std::size_t i = 0; i < count; ++i) {
            const auto *box = at<const float *>(o.players[i], bds::ActorBox);
            for (std::size_t k = 0; k < 6; ++k) {
                o.boxes[k][i] = box[k];
            }
            const auto *registry = at<const void *>(o.players[i], bds::ActorRegistry);
            if (placeOf(registry, bds::RegistrySparse, at<std::uint32_t>(o.players[i], bds::ActorEntity)) <
                at<std::size_t>(registry, bds::RegistryAlive)) {
                o.dimensions[i] = dimensionOf(o.players[i]);
            }
        }
    }
    constexpr std::size_t kTogether = 16;
    const std::array<const float *, 6> b{o.boxes[0].data(), o.boxes[1].data(), o.boxes[2].data(),
                                         o.boxes[3].data(), o.boxes[4].data(), o.boxes[5].data()};
    for (std::size_t begin = 0; begin < count; begin += kTogether) {
        const auto n = std::min(kTogether, count - begin);
        std::array<int, kTogether> apart{};
        int all = -1;
        for (std::size_t j = 0; j < n; ++j) {
            const auto i = begin + j;
            apart[j] = -(int{b[0][i] >= high[0]} | int{low[0] >= b[3][i]} | int{b[1][i] >= high[1]} |
                         int{low[1] >= b[4][i]} | int{b[2][i] >= high[2]} | int{low[2] >= b[5][i]});
            all &= apart[j];
        }
        for (std::size_t j = 0; !all && j < n; ++j) {
            if (apart[j] || o.dimensions[begin + j] != dimension) {
                continue;
            }
            auto *player = o.players[begin + j];
            const auto *registry = at<const void *>(player, bds::ActorRegistry);
            if (placeOf(registry, bds::RegistrySparse, at<std::uint32_t>(player, bds::ActorEntity)) <
                    at<std::size_t>(registry, bds::RegistryAlive) &&
                !at<bool>(player, bds::ActorRemoved) && !f(player)) {
                return;
            }
        }
    }
}

void askPlayers(int dimension, bool (*f)(void *, void *), void *object)
{
    const auto ask = [=](char *player) { return f(object, player); };
    const auto kind = reinterpret_cast<std::uintptr_t>(f) - g->base;
    if (kind == bds::AddTouching.rva) {
        const auto *box = at<const float *>(object, 0x10);
        std::array<float, 3> low, high;
        for (std::size_t i = 0; i < 3; ++i) {
            low[i] = box[i + 3] < box[i] ? box[i + 3] : box[i];
            high[i] = box[i + 3] > box[i] ? box[i + 3] : box[i];
        }
        const auto touches = [&](const char *player) {
            const auto *mine = at<const float *>(player, bds::ActorBox);
            return !(mine[0] >= high[0] || low[0] >= mine[3] || mine[1] >= high[1] || low[1] >= mine[4] ||
                     mine[2] >= high[2] || low[2] >= mine[5]);
        };
        if (g->pushing) {
            pushedPlayers(dimension, low, high, ask);
        }
        else if (PART(65536)) {
            walkPlayers<bds::ActorBox>(dimension, ask, touches);
        }
        else {
            walkPlayers(dimension, ask, touches);
        }
    }
    else if (kind == bds::AnyoneNear.rva || kind == bds::AnyoneNearChunk.rva) {
        const auto *chunk = at<const std::uint32_t *>(object, 0);
        const auto distance = *at<const std::uint32_t *>(object, kind == bds::AnyoneNear.rva ? 0x10 : 0x08);
        const auto near = [&](const char *player) {
            const auto where = chunkOf(player);
            if (!where) {
                return true;
            }
            const auto x = chunk[0] - static_cast<std::uint32_t>((*where)[0]);
            const auto z = chunk[1] - static_cast<std::uint32_t>((*where)[1]);
            return x * x + z * z <= distance;
        };
        if (PART(65536)) {
            walkPlayers<bds::ActorPosition>(dimension, ask, near);
        }
        else {
            walkPlayers(dimension, ask, near);
        }
    }
    else if (kind != bds::AddMoveRecipient.rva || !PART(512) || !listMoveRecipients(dimension, f, object)) {
        walkPlayers(dimension, ask, [](const char *) { return true; });
    }
}

#ifdef BEDROCK_THREADS_VERIFY
// Asks the same with Endstone's own function and compares: who is asked about, and the answer
void compareAsked(const void *dimension, int id, bool (*f)(void *, void *), void *object)
{
    const auto usual = g->each_player.original<EachPlayerFn>();
    const auto add = [](void *list, void *player) {
        static_cast<std::vector<void *> *>(list)->push_back(player);
        return true;
    };
    std::vector<void *> expected, got;
    usual(dimension, add, &expected);
    askPlayers(id, add, &got);
    ++verify.kinds[got == expected ? "ok each player" : "WRONG each player"];

    const auto kind = reinterpret_cast<std::uintptr_t>(f) - g->base;
    if (kind == bds::AddMoveRecipient.rva) {
        // Whom it adds, how often they are told and when they were told last; then as if that had not been
        auto &list = *at<Range<char> *>(object, bds::MoveList);
        const auto &told = at<SeenMap>(at<void *>(object, bds::MoveTracker), bds::TrackerTold);
        const auto times = [&] {
            std::map<std::int64_t, std::uint64_t> all;
            for (auto *n = told.first; n; n = n->next) {
                all[n->id] = at<std::uint64_t>(n, sizeof(SeenMap::Node));
            }
            return all;
        };
        const auto take = [&] {
            std::vector<std::string> all;
            for (const auto *r = list.first; r != list.last; r += bds::MoveRecipientSize) {
                all.push_back(std::string(r, 0xac) + r[0xb0] + std::string(r + bds::MoveRecipientInterval, 8));
            }
            return all;
        };
        if (list.first != list.last) {
            ++verify.kinds["WRONG movement, not empty"];
        }
        const auto before = times();
        usual(dimension, f, object);
        const auto right = take();
        const auto right_times = times();
        list.last = list.first;
        for (auto *n = told.first; n; n = n->next) {
            const auto it = before.find(n->id);
            at<std::uint64_t>(n, sizeof(SeenMap::Node)) = it != before.end() ? it->second : 0;
        }
        askPlayers(id, f, object);
        verify.kinds[take() == right && times() == right_times ? "ok movement told" : "WRONG movement told"] += 1;
        verify.kinds["ok movement, players told"] += right.size();
        return;
    }
    if (kind == bds::AddTouching.rva) {
        auto &list = at<Range<void *>>(at<void *>(object, 0), bds::BlocksTouching);
        const auto before = list.last - list.first;
        const auto take = [&] {
            std::vector<void *> found(list.first + before, list.last);
            list.last = list.first + before;
            return found;
        };
        usual(dimension, f, object);
        expected = take();
        askPlayers(id, f, object);
        got = take();
        ++verify.kinds[got != expected ? "WRONG touching" : got.empty() ? "ok touching, nobody" : "ok touching"];
    }
    else if (kind == bds::AnyoneNear.rva || kind == bds::AnyoneNearChunk.rva) {
        auto &answer = *at<char *>(object, kind == bds::AnyoneNear.rva ? 0x08 : 0x10);
        const auto before = answer;
        usual(dimension, f, object);
        const auto right = answer;
        answer = before;
        askPlayers(id, f, object);
        ++verify.kinds[answer != right ? "WRONG near a chunk" : right ? "ok near a chunk" : "ok near a chunk, nobody"];
        answer = before;
    }
}
#endif

// Endstone's own loop over the players in a dimension, which the server uses thousands of times per tick. It notices in
// the same way when somebody has joined or left, and is then left to do it.
void eachPlayer(const void *dimension, bool (*f)(void *, void *), void *object)
{
    auto &s = *g;
    const auto usual = [&] { s.each_player.original<EachPlayerFn>()(dimension, f, object); };
    if (!onServerThread()) {
        return usual();
    }
    TIMED(each_player);
#ifdef BEDROCK_THREADS_COUNT
    auto &asked = askers[{parts, reinterpret_cast<std::uintptr_t>(f) - s.base < 0x20000000 ? reinterpret_cast<std::uintptr_t>(f) - s.base : 0}];
    ++asked.first;
    const Timer timer{asked.second};
#endif
    if (!PART(256)) {
        return usual();
    }
    if (!onlineIsKnown(dimension)) {
        usual();
        listOnline();
        return;
    }
    if (s.touching && PART(32768) && reinterpret_cast<std::uintptr_t>(f) - s.base == bds::AddTouching.rva) {
#ifdef BEDROCK_THREADS_VERIFY
        if (++verify.kinds["ok touching players left out"] % 2 != 0)  // compared the other times
#endif
        return;
    }
    const auto id = bds::vcall<int>(const_cast<void *>(dimension), bds::DimensionGetId);
#ifdef BEDROCK_THREADS_VERIFY
    compareAsked(dimension, id, f, object);
    if (reinterpret_cast<std::uintptr_t>(f) - s.base == bds::AddMoveRecipient.rva) {
        return;  // done already
    }
#endif
    askPlayers(id, f, object);
}

// Lets everyone push whom they touch
std::uintptr_t pushEveryone(void *system, void *context)
{
    auto &s = *g;
    const auto original = s.push_everyone.original<std::uintptr_t (*)(void *, void *)>();
    if (!onServerThread() || !PART(4194304)) {
        return original(system, context);
    }
    TIMED(push_everyone);
    s.online.boxes[0].clear();
    s.pushing = true;
    const auto result = original(system, context);
    s.pushing = false;
    return result;
}

// A player looks for entities that it touches, such as items to pick up. The server also lists all players there and then
// asks for each whether it is seen, only to tell it something that players do nothing about.
void touchOthers(void *player)
{
    auto &s = *g;
    const bool before = std::exchange(s.touching, s.may_skip_touched && onServerThread());
    s.touch_others.original<DestroyFn>()(player);
    s.touching = before;
}

// Works out what every player sees, and tells them about entities that are new or gone. With many players online this is
// done every second tick.
void lookAround(void *level, const void *tick)
{
    auto &s = *g;
    if (PART(131072) && onServerThread() && ++s.looked % 2 != 0 && manyPlayers()) {
        return;
    }
    TIMED(look_around);
    s.look_around.original<LookAroundFn>()(level, tick);
}

bool installEachPlayer(const std::string &runtime)
{
    auto &n = *g;
    for (const auto &fn : bds::EachPlayerAll) {
        if (!patch::matches(patch::symbol(runtime, fn.name), fn)) {
            return false;
        }
    }
    n.active_players = static_cast<const Range<ActivePlayer> *>(patch::symbol(runtime, bds::ActivePlayers));
    n.player_of_entity = reinterpret_cast<PlayerOfEntityFn>(patch::symbol(runtime, bds::PlayerOfEntity.name));
    n.dimension_of = reinterpret_cast<DimensionOfFn>(patch::symbol(runtime, bds::DimensionOf.name));
    return n.active_players && n.each_player.install(patch::symbol(runtime, bds::EachPlayer.name),
                                                     reinterpret_cast<void *>(&eachPlayer), bds::EachPlayerPrologue);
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

// With many players online, each gets news on its bar every few ticks
[[nodiscard]] bool slowLocator()
{
    return PART(262144) && manyPlayers();
}

void locatorTick(void *manager, void *player, bool enabled)
{
    if (slowLocator() && (at<std::uint32_t>(player, bds::ActorEntity) + g->server_ticks) % kLocatorTicks != 0) {
        return;
    }
    TIMED(locator_bar);
    g->locator_tick.original<LocatorTickFn>()(manager, player, enabled);
}

// Goes through all players once a tick, and calls updateWaypoint for those that moved, as the last thing it does.
// Between these calls it only does pairs of which the other one did not move.
void tickPlayers(void *manager)
{
    auto &s = *g;
    auto &l = s.locator;
    // Whoever came or left is dealt with at once
    if (slowLocator() && s.online.users == l.users && ++l.waited < kLocatorTicks) {
        return;
    }
    l.waited = 0;
    l.users = s.online.users;
    TIMED(tick_players);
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
           n.locator_tick.install(address(bds::LocatorTick), reinterpret_cast<void *>(&locatorTick)) &&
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
        n.may_skip_touched = player_vtable[bds::PlayerTouched] == address(bds::TouchedNothing);
        n.original_send_packet = reinterpret_cast<SendPacketFn>(n.peer_vtable[bds::PeerSendPacket]);
        ok = n.send_packet.install(&n.peer_vtable[bds::PeerSendPacket], reinterpret_cast<void *>(&sendPacket)) &&
             n.flush.install(&n.peer_vtable[bds::PeerFlush], reinterpret_cast<void *>(&flush)) &&
             n.get_status.install(&n.peer_vtable[bds::PeerGetStatus], reinterpret_cast<void *>(&getStatus)) &&
             n.receive.install(&n.peer_vtable[bds::PeerReceive], reinterpret_cast<void *>(&receive)) &&
#ifdef BEDROCK_THREADS_VERIFY
             n.player_can_see.install(&player_vtable[bds::PlayerCanSee / sizeof(void *)],
                                      reinterpret_cast<void *>(&playerCanSee)) &&
#endif
             n.destroy_player.install(&player_vtable[bds::PlayerDestroy],
                                      reinterpret_cast<void *>(&destroyPlayer<&State::destroy_player>)) &&
             n.delete_player.install(&player_vtable[bds::PlayerDelete],
                                     reinterpret_cast<void *>(&destroyPlayer<&State::delete_player>)) &&
             n.update_connections.install(address(bds::UpdateConnections), reinterpret_cast<void *>(&updateConnections),
                                          bds::UpdateConnectionsPrologue) &&
             n.send_internal.install(address(bds::SendInternal), reinterpret_cast<void *>(&sendInternal)) &&
             n.send_to_multiple.install(address(bds::SendToMultiple), reinterpret_cast<void *>(&sendToMultiple)) &&
             n.update_visible.install(address(bds::UpdateVisible),
                                      reinterpret_cast<void *>(&updateVisible),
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
             n.touch_others.install(address(bds::TouchOthers), reinterpret_cast<void *>(&touchOthers),
                                    bds::TouchOthersPrologue) &&
             n.push_everyone.install(reinterpret_cast<void **>(n.base + bds::PushEveryoneSlot),
                                     reinterpret_cast<void *>(&pushEveryone)) &&
             sockets::start(n.base) &&
             n.look_around.install(address(bds::LookAround), reinterpret_cast<void *>(&lookAround),
                                   bds::LookAroundPrologue) &&
             n.for_each_user.install(address(bds::ForEachUser), reinterpret_cast<void *>(&forEachUser)) &&
             n.seen_entry.install(address(bds::SeenEntry), reinterpret_cast<void *>(&seenEntry));
        if (ok && settings.threads > 0) {
            n.workers = std::make_unique<Workers>(settings.threads);
            n.use_workers = true;
        }
        if (ok) {
            installLocator(runtime);
            installEachPlayer(runtime);
            if (settings.compress) {
                compress::start(runtime, settings.threads);
            }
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
    lowerPriority();
    compress::stop();
    sockets::stop();
    g->look_around.remove();
    g->touch_others.remove();
    g->push_everyone.remove();
    g->each_player.remove();
    g->tick_players.remove();
    g->update_waypoint.remove();
    g->update_place.remove();
    g->locator_tick.remove();
    g->create_connection.remove();
    g->send_player_location.remove();
#ifdef BEDROCK_THREADS_VERIFY
    g->update_pair.remove();
#endif
    g->update_connections.remove();
#ifdef BEDROCK_THREADS_VERIFY
    g->player_can_see.remove();
#endif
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
    sockets::report();
    compress::report();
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
    for (const auto &[who, c] : askers) {
        const auto n = static_cast<double>(rounds[who.first]);
        std::printf("ASKED %d %lx: %.0f calls, %.3f ms per round, %.0f ns each\n", who.first, who.second, static_cast<double>(c.first) / n,
                    static_cast<double>(c.second) / 1e6 / n, static_cast<double>(c.second) / static_cast<double>(c.first));
    }
    for (const auto &[what, ns] : times) {
        std::printf("TIME %s %.3f ms per round\n", what.c_str(), static_cast<double>(ns) / 1e6 / static_cast<double>(rounds[std::stoi(what)]));
    }
#endif
    if (!g) {
        return {};
    }
    const auto c = compress::totals();
    g->totals.compressed = c.ready + c.late;
    g->totals.compressed_late = c.late;
    return g->totals;
}

}  // namespace network
