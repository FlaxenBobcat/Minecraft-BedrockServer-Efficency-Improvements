// Compresses what players are sent on several threads. The server does that for all players on a single one, right before
// sending; with many players online that thread cannot keep up, and players are told of everything later and later.
#pragma once

#include <cstdint>
#include <string>

namespace compress {

// Takes over in the library at `runtime`. False if that is not the one expected; then nothing is changed.
bool start(const std::string &runtime, unsigned threads);
void stop();

// The server will send this soon, exactly like this. Any thread.
void offer(const std::string &batch);

// 1 is quickest, 6 is what the server uses
void setLevel(int level);

struct Totals {
    std::uint64_t ready = 0;   // compressed before the server came for it
    std::uint64_t late = 0;    // not begun by then, so done on the server's thread
    std::uint64_t other = 0;   // not offered, or not for us
};
Totals totals();
#ifdef BEDROCK_THREADS_VERIFY
void report();
#endif

}  // namespace compress
