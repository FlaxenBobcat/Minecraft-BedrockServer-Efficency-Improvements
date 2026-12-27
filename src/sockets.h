// All connections share one UDP socket. For every packet that it sends or receives, the server goes through all of them. That
// is spared here, which leaves the network thread more time for the packets themselves.
#pragma once

#include <cstdint>

namespace sockets {

// The server's code has been checked against bds::All before
bool start(std::uintptr_t server_base);
void stop();
// To be called twice a second: what is known about who has which address is looked up again after that. Also what to spare.
void update(bool sending, bool receiving);
#ifdef BEDROCK_THREADS_VERIFY
void report();
#endif

}  // namespace sockets
