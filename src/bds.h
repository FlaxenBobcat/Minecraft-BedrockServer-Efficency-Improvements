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
// A player looks for entities it touches, and tells each of those that it sees. ServerPlayer's own answer to that is only a
// return, so players need not be looked for. And once a tick: which entities players see now, and telling them.
// The system that lets players and mobs push each other
inline constexpr Fn PushEveryone{0x70709d0, 69, 0xe35f1e3005ccb461ULL};
inline constexpr std::uintptr_t PushEveryoneSlot = 0xfa33cc8;
inline constexpr Fn TouchOthers{0xc1327d0, 288, 0x41323678e3a6555aULL};
inline constexpr Fn TouchedNothing{0xb736850, 1, 0xaf647e4c8602ffd2ULL};
inline constexpr Fn LookAround{0xcb0fa40, 732, 0xba1f29f2088e2b60ULL};
// WebRTC: all connections share one UDP socket. Whenever it has sent a packet, it tells every connection's port, that tells
// its ICE transport, that the DTLS one, and that the RTP one, which has a list of callbacks: only connections with sound or
// pictures have some there.
inline constexpr std::uintptr_t SocketSendToSlot = 0xf874180;
inline constexpr Fn SocketSendTo{0x3ae39b0, 254, 0xae59bf5b1b8107deULL};
inline constexpr Fn PortSentPacket{0x38e9570, 87, 0xc26d344f29fa28b4ULL};
inline constexpr Fn IceSentPacket{0x38f54f0, 90, 0x77b041938ef08e56ULL};
inline constexpr Fn DtlsSentPacket{0x395ce70, 90, 0x27a00c125c0c7bb6ULL};
inline constexpr Fn RtpSentPacket{0x3a44350, 596, 0x3d667bf7267f80ccULL};
inline constexpr std::size_t SocketSentList = 0x48, PortSentList = 0xc0, IceSentList = 0xf0, DtlsSentList = 0xf0,
                             RtpSentCallbacks = 0xe0;
// A list's entry: who is told, and with which member function
inline constexpr std::size_t SentNext = 8, SentObject = 0x18, SentMethod = 0x20, SentAdjust = 0x28;
// … and for every packet received, it asks each port for its connection with the sender
inline constexpr Fn PortGetConnection{0x38b1540, 157, 0xc21c2e6b37ee2abeULL};
inline constexpr std::uintptr_t PortGetConnectionSlots[] = {0xf866fa0, 0xf867148};  // UDPPort, StunPort
inline constexpr std::size_t AddressFamily = 0x20, AddressIp = 0x24, AddressPort = 0x38;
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

// What the server asks about each player: does it touch a box (then it is added to a list), is it near a chunk?
inline constexpr Fn AddTouching{0xcbebe80, 351, 0xacc71a72e5e0b62cULL};
inline constexpr Fn AnyoneNear{0xcbf14c0, 101, 0x27e41aa146b104f1ULL};
inline constexpr Fn AnyoneNearChunk{0xcbf1530, 102, 0xbe16b57270630792ULL};
// Who is told that an entity moved: adds a player to the list, asks whether it is time to tell it, and the rule for that
inline constexpr Fn AddMoveRecipient{0x8718e90, 1917, 0x0dfea5e40d4ddf80ULL};
inline constexpr Fn MayTellOfMove{0x8712a80, 1977, 0xcaea8fc3e3de98c8ULL};
inline constexpr Fn MoveSettings{0x6c30900, 516, 0xccbcd5707c7ba9a7ULL};
inline constexpr std::uintptr_t MoveSwitches = 0xfec5600;  // two; both are normally off
inline constexpr std::uintptr_t MovesTold = 0xfec55e8, MovesAsked = 0xfec55f0, MovesHeldBack = 0xfec55f8;  // counted
inline constexpr float MoveShare = 0.75F;
// What AddMoveRecipient is given, and the entity's tracker
inline constexpr std::size_t MoveList = 0x00, MoveDimension = 0x08, MoveToAll = 0x10, MoveTracker = 0x18,
                             MoveRecipientSize = 0xc0, MoveRecipientInterval = 0xb8, TrackerFlags = 0x18,
                             TrackerRide = 0x60, TrackerTold = 0x68;
// Kinds of components, and the parts of one: the rule of how often to tell, as last worked out
inline constexpr std::uint32_t DimensionKind = 0xaf993816, OnGroundKind = 0xc29078a0, MoveRuleKind = 0x62a584c8,
                               RideKind = 0x2fce669;
inline constexpr std::size_t MoveRuleSize = 0xd0, MoveRuleTick = 0x70, MoveRuleDistance = 0x78, MoveRuleInterval = 0x80,
                             MoveRuleCounted = 0x88;
inline constexpr Fn All[] = {GetServerPlayer, SendToMultiple,  SendInternal,    AllowOutgoing,
                             AllowOutgoingImpl, PacketSentStat, StatEntry,      SendEvent,
                             EventHandler,    ListenerGeneric, ListenerPass,    ListenerPassSend,
                             SendForEntity,   UpdateVisible,   ClearVisible,    ResetVisible,
                             AddRecipient,    CanSeeThunk,     CanSee,          UniqueId,
                             GlobalPacketSent, ShowEntities,   ShowEntity,      SendForPosition,
                             Send,            ForEachUser,     SeenEntry,       CanSeePositionThunk,
                             CanSeePosition,  CollectNear,     AddNear,         MoveDelta,
                             ShowInChunks,    UpdateConnections, AddTouching,  AnyoneNear,
                             AnyoneNearChunk, AddMoveRecipient, MayTellOfMove, MoveSettings,
                             TouchOthers,     TouchedNothing,  LookAround,      PushEveryone,
                             SocketSendTo,    PortSentPacket,  IceSentPacket,
                             DtlsSentPacket,  RtpSentPacket,   PortGetConnection};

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
// Endstone's Dimension::forEachPlayer, what it keeps between calls, and the functions it uses
inline constexpr NamedFn EachPlayer{"_ZNK9Dimension13forEachPlayerEN5brstd12function_refIFbR6PlayerES4_EE", 1426,
                                    0xe8406d22cc1a0b5eULL};
inline constexpr const char *ActivePlayers = "_ZN12_GLOBAL__N_114active_playersE";
// Compression of what a player is sent, by Endstone and its libdeflate
inline constexpr const char *CompressedPeerTable = "_ZTVN8endstone4core29EndstoneCompressedNetworkPeerE";
inline constexpr NamedFn CompressedSendPacket{
    "_ZN8endstone4core29EndstoneCompressedNetworkPeer10sendPacketERKNSt3__112basic_stringIcNS2_11char_traitsIcEENS2_"
    "9allocatorIcEEEEN11NetworkPeer11ReliabilityE15Compressibility",
    934, 0x119f3596a26723a4ULL};
inline constexpr NamedFn DeflateAlloc{"libdeflate_alloc_compressor", 12, 0x8042c4f4656579ebULL};
inline constexpr NamedFn DeflateCompress{"libdeflate_deflate_compress", 128, 0x70fe2e421ead6a0aULL};
inline constexpr NamedFn DeflateBound{"libdeflate_deflate_compress_bound", 49, 0x93c2a9bafcde2996ULL};
inline constexpr NamedFn DeflateFree{"libdeflate_free_compressor", 18, 0xf52277879b846bddULL};
inline constexpr std::size_t CompressedNext = 0x08, CompressedEnabled = 0x48, CompressedHybrid = 0x49,
                             CompressedThreshold = 0x58, CompressedAlgorithm = 0x5a;
inline constexpr int Incompressible = 1;
inline constexpr NamedFn PlayerOfEntity{"_ZN6Player16tryGetFromEntityER13EntityContextb", 168, 0xfa224af5f7aa8e98ULL};
inline constexpr NamedFn DimensionOf{"_ZNK5Actor22getPersistentComponentI22DimensionTypeComponentEEN3gsl8not_nullIPKT_EEv",
                                     203, 0x840fd2ec4ce4a499ULL};
inline constexpr NamedFn EachPlayerAll[] = {
    EachPlayer,
    PlayerOfEntity,
    DimensionOf,
    {"_ZNK17WeakStorageEntityeqERKS_", 90, 0xbc3c63b7cc4d70aeULL},
    {"_ZNK13EntityContext7isValidEv", 107, 0xe1027e23c4e92c55ULL},
    {"_ZNK5Actor9isRemovedEv", 8, 0x4fc5c7f40cd4b70bULL},
    {"_ZNK5Actor14getDimensionIdEv", 10, 0x509c963d5be2ed44ULL},
    {"_ZNK9Dimension8getLevelEv", 8, 0x64781d4f77c2e5aeULL},
};
inline constexpr std::size_t PairSize = 0xd0, PairBar = 0x18, PairHasBar = 0xa0;  // WaypointTransmitter::Connection: one player on another one's bar

// Virtual function tables of packets
inline constexpr std::uintptr_t MoveDeltaPacket = 0xfa72b68, AddItemPacket = 0xfa8ca98, AddActorPacket = 0xfa8c958,
                                AddPlayerPacket = 0xfa8cbd8, RemoveActorPacket = 0xfa652f8,
                                PlayerLocationPacket = 0xfa6c798, SubChunkPacket = 0xfa51de8;
// ServerPlayer's virtual function table, and the places of its two destructors there
inline constexpr std::uintptr_t ServerPlayerTable = 0xfb11338;
inline constexpr std::size_t PlayerTouched = 0x138 / 8, PlayerDestroy = 8, PlayerDelete = 9;
// What ForEachUser calls to have UpdateVisible done
inline constexpr std::uintptr_t UpdateVisibleForUser = 0xcb34ff0;
inline constexpr std::uintptr_t EventHandlerDispatch = 0x93a9d20;
inline constexpr std::uintptr_t GlobalPacketObserver = 0xfe76878;
inline constexpr std::uintptr_t GlobalCountersReady = 0xff952d0, GlobalPacketsSent = 0xff95264, GlobalBytesSent = 0xff95268;

// Bytes that a replaced function's first whole instructions take, where that is not exactly 14
inline constexpr std::size_t SendForEntityPrologue = 15, SendForPositionPrologue = 18, UpdateVisiblePrologue = 17,
                             ShowEntitiesPrologue = 17, ShowEntityPrologue = 16, UpdateConnectionsPrologue = 17,
                             TickPlayersPrologue = 17, CreateConnectionPrologue = 17, SendPlayerLocationPrologue = 16,
                             EachPlayerPrologue = 17, TouchOthersPrologue = 16, LookAroundPrologue = 15;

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
// The others: what says which entity it is, and for PlayerLocationPacket everything that is sent
inline constexpr std::size_t AddActorEntity = 0x30, AddPlayerEntity = 0x30, AddPlayerRuntimeId = 0x58,
                             RemoveActorEntity = 0x30, PlayerLocationContent = 0x30;
// SubChunkPacket, and one of its sub-chunks. Block data is a string, and may be missing; so may each height map, which
// has a kind and 16 rows of 16, and the number of the block data in the player's cache.
inline constexpr std::size_t PacketSubId = 0x10, SubChunkCached = 0x30, SubChunkDimension = 0x34, SubChunkList = 0x38,
                             SubChunkCentre = 0x50;
inline constexpr std::size_t SubChunkSize = 0x240, SubChunkOffset = 0, SubChunkResult = 3, SubChunkData = 0x08,
                             SubChunkHasData = 0x20, SubChunkHeights = 0x28, SubChunkRendered = 0x12a,
                             HeightsRows = 1, HeightsHasRows = 0x101, SubChunkBlob = 0x230, SubChunkHasBlob = 0x238;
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
// Where the server lists players who touch a box
inline constexpr std::size_t BlocksTouching = 0x100;
inline constexpr std::size_t DimensionGetId = 0x20, LevelGetActiveUsers = 0xa28, LevelGetTick = 0x288,
                             ActorLevel = 0x1f0;
// Actor
inline constexpr std::size_t ActorRegistry = 0x10, ActorEntity = 0x18, ActorPosition = 0x230, ActorBox = 0x238,
                             ActorRemoved = 0x279;
// The entity registry: which entities are valid; and its storage of one kind of component
inline constexpr std::size_t RegistrySparse = 0xb0, RegistryAlive = 0xf0, StorageSparse = 0x08, StorageValues = 0x50;
// Player: the area whose chunks it has
inline constexpr std::size_t PlayerView = 0x7c8, ViewX = 0xd4, ViewZ = 0xdc, ViewRadius = 0xe0;
inline constexpr int ViewMargin = 46;
// Player: a hash map of what it sees, by entity id
inline constexpr std::size_t PlayerCanSee = 0x6f0, PlayerSeen = 0xd98, PlayerSeenBuckets = 0xda0, PlayerSeenCount = 0xdb0;
// Its entries
inline constexpr std::size_t SeenFlag = 0x18, SeenState = 0x1c, SeenActor = 0x20;
inline constexpr std::uint32_t SeenNew = 1, SeenStill = 2, SeenGone = 3;

}  // namespace bds
