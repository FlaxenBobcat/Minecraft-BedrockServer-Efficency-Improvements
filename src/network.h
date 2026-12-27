// Replaces how the server sends packets to players:
//  - who a packet goes to is looked up in a table instead of by walking every player and every connection
//  - packets are collected during the tick; then several threads at once work out which players see the entity a packet is
//    about, and write the packets into the players' batches, while the server thread goes on. It waits only where it needs
//    a connection, or changes what a player sees, before that is done.
//  - players are compared with each other for the locator bar by several threads, once a tick
#pragma once

#include <cstdint>
#include <string>

namespace endstone {
class PluginManager;
}

namespace network {

struct Settings {
    unsigned threads = 0;    // worker threads besides the server's own
    bool fast_lookup = true;
    bool batching = true;
    bool compress = true;       // on several threads, instead of one for all players
    bool priority = true;       // for the thread that runs the game, over all others on the machine
    bool many_players = true;   // do some things less often from 100 players on
};

struct Totals {
    std::uint64_t ticks = 0;     // times collected packets were delivered to everyone
    std::uint64_t parallel = 0;  // … of which with worker threads
    std::uint64_t checks = 0;    // times it was worked out who sees the entities that packets are about
    std::uint64_t parallel_checks = 0;  // … of which with worker threads
    std::uint64_t packets = 0;   // packets collected
    std::uint64_t sends = 0;     // packet × player
    std::uint64_t direct = 0;    // sends that had to go the usual way
    std::uint64_t compressed = 0, compressed_late = 0;  // batches, and those the server's own thread had to do
    bool priority = false;       // that thread has it now
    bool terrain_wrong = false;  // terrain written here differed from the server's, so the server writes it now
    bool listened = false;       // another plugin looks at every packet, so all go the usual way now
};

// Returns an empty string, or why the plugin cannot run here; then nothing is changed.
std::string enable(const Settings &settings, const endstone::PluginManager &plugins);
void disable();
Totals totals();
// Lets the worker threads rest, or work again. Call it on the server thread.
void useWorkers(bool use);
#ifdef BEDROCK_THREADS_SWITCH
void useParts(int which);  // test build: 1 bit for each part that can be turned off
#endif

}  // namespace network
