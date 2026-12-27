// What the plugin knows about the one server build it supports: Bedrock Dedicated Server 1.26.71.1 for Linux.
// Every function is identified by a hash of all its code, so another build is refused instead of being patched blindly.
#pragma once

#include <cstddef>
#include <cstdint>

namespace bds {

struct Fn {
    std::uintptr_t rva;
    std::size_t size;
    std::uint64_t hash;
};

// Functions that are replaced
inline constexpr Fn GetServerPlayer{0x87f0e30, 865, 0x9e36d2ed2468f026ULL};  // ServerNetworkHandler::_getServerPlayer
inline constexpr Fn SendToMultiple{0x871c030, 551, 0x7b3d48bc1c1a4371ULL};   // sends one packet to a list of players
inline constexpr Fn SendInternal{0x8736670, 843, 0xea76673e54a92a4cULL};     // NetworkSystem::_sendInternal
inline constexpr Fn SendForEntity{0xcc79d20, 125, 0xfb447b4503ee39c2ULL};    // sends to all who see an entity
inline constexpr Fn UpdateVisible{0x9be91e0, 6531, 0xaa04830aa2f594d2ULL};   // the five that change what a player sees
inline constexpr Fn ShowEntities{0xcc6b8d0, 3806, 0xfc9574f4f8d67451ULL};
inline constexpr Fn ShowEntity{0x9beacb0, 289, 0x94136f38ffc4c54cULL};
inline constexpr Fn ClearVisible{0x9be85d0, 248, 0x2418546a6180ff31ULL};
inline constexpr Fn ResetVisible{0x9be82e0, 751, 0x343c3806a31c5aedULL};

inline constexpr Fn SendForPosition{0xcc79ca0, 83, 0x7876e650dde4b372ULL};   // sends to all who are near a block
inline constexpr Fn Send{0x871bc20, 962, 0xda38c36fda007e0eULL};             // NetworkSystem::send, to one player
inline constexpr Fn ForEachUser{0xcb77500, 512, 0x289c87a20b6627d4ULL};      // UpdateVisible for everyone goes through it
inline constexpr Fn SeenEntry{0x9c114c0, 1557, 0xe9c170d5ad654b1aULL};       // finds or adds an entity in what a player sees
inline constexpr Fn UpdateConnections{0x872be90, 3866, 0x5d230be349120b2cULL}; // NetworkSystem: once a tick, all of them

// Functions that are called, recognised or done over
inline constexpr Fn CanSeePositionThunk{0xcc79b00, 20, 0x4b155b8fc4eecfd5ULL}; // Dimension: is a player near a block
inline constexpr Fn CanSeePosition{0xc127270, 298, 0x4b234f2144fe8de7ULL};   // the same, for a player
inline constexpr Fn CollectNear{0xcc79b20, 54, 0xae7a7d96ad745d14ULL};       // Dimension: list of players near a block
inline constexpr Fn AddNear{0xcc87120, 438, 0xe5fc957334a8cea3ULL};          // the same, for one player
inline constexpr Fn MoveDelta{0x87119a0, 1699, 0x42119c97b6373c44ULL};       // sends how an entity moved
inline constexpr Fn ShowInChunks{0xcc85720, 2194, 0x92b6b2d4bb54b4e9ULL};    // ShowEntities, for one player's chunks
inline constexpr Fn AddRecipient{0xcc874d0, 437, 0x85abe3739c5f211dULL};     // SendForEntity, for one player
inline constexpr Fn CanSeeThunk{0xcc79d00, 18, 0x36637a73c2ed989fULL};       // Dimension: does a player see an entity
inline constexpr Fn CanSee{0x9be8160, 354, 0xecbfea040d5ef96bULL};           // Player: the same
inline constexpr Fn UniqueId{0xb722fe0, 262, 0xd1bccd7c150fb4ffULL};         // Actor::getOrCreateUniqueID
inline constexpr Fn GlobalPacketSent{0x87045f0, 140, 0x1b3f75c20c1118a2ULL}; // process-wide statistics, one packet sent
inline constexpr Fn AllowOutgoing{0x87cfcf0, 9, 0x486a222320473a16ULL};      // allowOutgoingPacket, thunk
inline constexpr Fn AllowOutgoingImpl{0x87cf800, 1153, 0xbc3f09b29afdf0e5ULL};
inline constexpr Fn PacketSentStat{0x872f0a0, 207, 0x5b3b5e3268b7148fULL};   // NetworkStatistics, one packet sent
inline constexpr Fn StatEntry{0x875c4f0, 1053, 0xc3e23ce35f4b0297ULL};       // its map insert, by packet id
inline constexpr Fn SendEvent{0xc689990, 576, 0x3cc173f40060d8d6ULL};        // raises the "packet is sent" event
inline constexpr Fn EventHandler{0x93a7dd0, 113, 0x851c49e0fe674e1aULL};     // its script handler
inline constexpr Fn ListenerGeneric{0x907c500, 67, 0xbf1ef847c2c0e2ecULL};   // its listeners that do nothing
inline constexpr Fn ListenerPass{0x93a8fe0, 6, 0x31b5d0af35a4361fULL};
inline constexpr Fn ListenerPassSend{0x907c590, 6, 0x31b5d0af35a4361fULL};

inline constexpr Fn All[] = {GetServerPlayer, SendToMultiple,  SendInternal,    AllowOutgoing,
                             AllowOutgoingImpl, PacketSentStat, StatEntry,      SendEvent,
                             EventHandler,    ListenerGeneric, ListenerPass,    ListenerPassSend,
                             SendForEntity,   UpdateVisible,   ClearVisible,    ResetVisible,
                             AddRecipient,    CanSeeThunk,     CanSee,          UniqueId,
                             GlobalPacketSent, ShowEntities,   ShowEntity,      SendForPosition,
                             Send,            ForEachUser,     SeenEntry,       CanSeePositionThunk,
                             CanSeePosition,  CollectNear,     AddNear,         MoveDelta,
                             ShowInChunks,    UpdateConnections};

// Endstone's own functions for the locator bar, by name. What they do is only known for the version these hashes are of.
struct NamedFn {
    const char *name;
    std::size_t size;
    std::uint64_t hash;
};
inline constexpr NamedFn TickPlayers{"_ZN8endstone4core21ServerWaypointManager11tickPlayersEv", 3730, 0x747415d9f9a5e6bULL};
inline constexpr NamedFn UpdateWaypoint{
    "_ZN8endstone4core21ServerWaypointManager14updateWaypointEPNS0_19WaypointTransmitterE", 1687, 0x4b9078ccf6f9d4e8ULL};
inline constexpr NamedFn CreateConnection{
    "_ZN8endstone4core21ServerWaypointManager16createConnectionEPNS0_19WaypointTransmitterES3_", 642,
    0x43ac9b8bb6bd608aULL};
inline constexpr NamedFn SendPlayerLocation{
    "_ZN8endstone4core21ServerWaypointManager18sendPlayerLocationERKNS0_19WaypointTransmitterES4_RKNSt3__18optionalI4Vec"
    "3EE",
    273, 0xec20698f5bb51f72ULL};
inline constexpr NamedFn UpdatePlace{"_ZN8endstone4core19WaypointTransmitter6updateERK6Player", 539, 0x301b835be70d1274ULL};
inline constexpr NamedFn LocatorTick{"_ZN8endstone4core21ServerWaypointManager4tickER6Playerb", 3565, 0x7a9145be51f710e9ULL};
inline constexpr NamedFn UpdatePair{"_ZN8endstone4core19WaypointTransmitter10Connection6updateEv", 63, 0xe798a2af685e2e0dULL};
inline constexpr NamedFn UpdateBar{"_ZN8endstone4core19WaypointTransmitter20LocatorBarConnection6updateEv", 661,
                                   0xdb6fbc77495fdf8dULL};
inline constexpr NamedFn UpdateLocation{"_ZN8endstone4core19WaypointTransmitter10Connection14updateLocationEv", 45,
                                        0xb96cc5da415086a4ULL};
inline constexpr NamedFn Locator[] = {
    TickPlayers, UpdateWaypoint, CreateConnection, SendPlayerLocation, UpdatePlace, LocatorTick, UpdatePair, UpdateBar,
    UpdateLocation,
    {"_ZN8endstone4core19WaypointTransmitter24PlayerLocationConnection6updateEv", 184, 0x363e46aba854dfe0ULL},
    {"_ZNK8endstone4core19WaypointTransmitter24PlayerLocationConnection24shouldSendPositionPacketEv", 263,
     0x17f36c3da5e2ef7aULL},
};
inline constexpr std::size_t PairSize = 0xd0, PairBar = 0x18, PairHasBar = 0xa0;  // WaypointTransmitter::Connection: one player on another one's bar

// Virtual function tables of packets
inline constexpr std::uintptr_t MoveDeltaPacket = 0xfa72b68, AddItemPacket = 0xfa8ca98;
// ServerPlayer's virtual function table, and the places of its two destructors there
inline constexpr std::uintptr_t ServerPlayerTable = 0xfb11338;
inline constexpr std::size_t PlayerDestroy = 8, PlayerDelete = 9;
// What ForEachUser calls to have UpdateVisible done
inline constexpr std::uintptr_t UpdateVisibleForUser = 0xcb34ff0;
inline constexpr std::uintptr_t EventHandlerDispatch = 0x93a9d20;
inline constexpr std::uintptr_t GlobalPacketObserver = 0xfe76878;
inline constexpr std::uintptr_t GlobalCountersReady = 0xff952d0, GlobalPacketsSent = 0xff95264, GlobalBytesSent = 0xff95268;

// Bytes that a replaced function's first whole instructions take, where that is not exactly 14
inline constexpr std::size_t SendForEntityPrologue = 15, SendForPositionPrologue = 18, UpdateVisiblePrologue = 17,
                             ShowEntitiesPrologue = 17, ShowEntityPrologue = 16, UpdateConnectionsPrologue = 17,
                             TickPlayersPrologue = 17, CreateConnectionPrologue = 17, SendPlayerLocationPrologue = 16;

template <typename T>
T &at(const void *base, std::size_t offset)
{
    return *reinterpret_cast<T *>(const_cast<char *>(static_cast<const char *>(base)) + offset);
}
template <typename Ret, typename... Args>
Ret vcall(void *self, std::size_t offset, Args... args)
{
    return at<Ret (*)(void *, Args...)>(at<void *>(self, 0), offset)(self, args...);
}

// NetworkIdentifier
inline constexpr std::size_t IdNetherNetValue = 0x00, IdNetherNetIndex = 0x10, IdRakNetGuid = 0x18, IdType = 0xa8;
inline constexpr int TypeRakNet = 0, TypeNetherNet = 3;
// NetworkIdentifierWithSubId
inline constexpr std::size_t RecipientSubId = 0xb0, RecipientSize = 0xb8;
// The sender: PacketSender with its NetworkSystem
inline constexpr std::size_t SenderNetwork = 0x20, SenderKind = 0x28;
// NetworkSystem
inline constexpr std::size_t NetworkObservers = 0x1c8, NetworkSendBuffer = 0x1c0, NetworkBase = 0x20;
// NetworkSystem + NetworkBase, as _sendInternal gets it
inline constexpr std::size_t Connections = 0xa0, StatsControl = 0x110, Stats = 0x120;
// NetworkConnection
inline constexpr std::size_t ConnectionPeer = 0x118, ConnectionClosing = 0x1a1, ConnectionLastSend = 0x128;
// Packet
inline constexpr std::size_t PacketReliability = 0x0c, PacketCompressibility = 0x28, PacketGetId = 0x10;
inline constexpr std::size_t MoveDeltaPacketSize = 0x88;
// AddItemActorPacket: from its entity to its item, and what else is not behind a pointer
inline constexpr std::size_t AddItemEntity = 0x48, AddItemStack = 0x60, AddItemRest = 0x68, AddItemEnd = 0xc0;
// NetworkStatistics
inline constexpr std::size_t StatsPackets = 0xe0, StatsBytesSent = 0x23d8, StatEntryCount = 0x18, StatEntryBytes = 0x1c;
// ServerNetworkHandler; its NetEventCallback base is 0x10 in
inline constexpr std::size_t HandlerLevelControl = 0x88, HandlerLevel = 0x98, HandlerCallbackBase = 0x10;
inline constexpr std::size_t LevelGetUsers = 0x740, LevelGetServerNetworkEvents = 0x640, UserSize = 0x20;
// BatchedNetworkPeer
inline constexpr std::size_t PeerBatchOwned = 0x20, PeerBatchView = 0x38, PeerBatchBuffer = 0x58,
                             PeerCompressibleBytes = 0x60, PeerAsyncEnabled = 0x140, PeerAsync = 0x1f8;
// Its virtual functions, as places in the table
inline constexpr std::size_t PeerSendPacket = 2, PeerGetStatus = 3, PeerUpdate = 4, PeerFlush = 5, PeerReceive = 9;
// Statistics object of the whole process
inline constexpr std::size_t GlobalSent = 0x1c, GlobalBytes = 0x20, GlobalSentToo = 0x2c;
// Dimension
inline constexpr std::size_t DimensionLevel = 0xa0, DimensionForEachPlayer = 0x60, DimensionCanSee = 0x138,
                             DimensionCollectNear = 0x78, DimensionCanSeePosition = 0x130, DimensionReceivers = 0x3e8;
inline constexpr std::size_t LevelGetPacketSender = 0xa48, SenderSendToMultiple = 0x40;
// Actor
inline constexpr std::size_t ActorEntity = 0x18;
// Player: the area whose chunks it has
inline constexpr std::size_t PlayerView = 0x7c8, ViewX = 0xd4, ViewZ = 0xdc, ViewRadius = 0xe0;
inline constexpr int ViewMargin = 46;
// Player: a hash map of what it sees, by entity id
inline constexpr std::size_t PlayerCanSee = 0x6f0, PlayerSeen = 0xd98, PlayerSeenBuckets = 0xda0, PlayerSeenCount = 0xdb0;
// Its entries
inline constexpr std::size_t SeenFlag = 0x18, SeenState = 0x1c, SeenActor = 0x20;

}  // namespace bds
