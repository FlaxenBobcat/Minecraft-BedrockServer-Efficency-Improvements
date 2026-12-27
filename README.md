# Bedrock Threads

An [Endstone](https://github.com/EndstoneMC/endstone) plugin for Bedrock Dedicated Server (BDS). With many players
online, BDS spends most of each tick on one thread working out who gets which packet. This plugin replaces that part:

- **Lookups:** a player or connection is found in a table instead of by walking the whole list for every send.
- **Batching:** packets are collected during the tick and written to each player in one go.
- **Threads:** when there is enough to do, worker threads work out which players see an entity and write the packets,
  while the server's own thread carries on with the game.
- **Locator bar:** Endstone compares every player with every other one, twice per tick. Worker threads now do it, once.
  Positions on the bar can be up to one tick (50 ms) older than before.
- **Who sees what:** worker threads go through everything each player sees before the server does. It then only looks at
  the players for whom something has to appear or disappear.
- **Questions about players:** "who is near this block?", "who has to know that this mob moved?" and the like are asked
  hundreds of times per tick. The server needs the answer at once, so they stay on its thread, but are answered faster.
- **Building packets:** a mob, player or position that several players are told about is written once instead of once for
  each of them, and terrain is written directly instead of through the server's slow general way. As a precaution the server
  writes some of the terrain packets too; should one ever differ, it writes all of them from then on.
- **Compression:** the server compresses what it sends to all players on one thread. Now several do that ahead of it.
- **Network:** for every packet it sends or receives, the server's network thread goes through the connections of all
  players. It is spared that wherever it leads to nothing.
- **Priority:** the thread that runs the game goes before everything else on the machine, so it does not wait for a free
  core. This needs 4 cores or more and a server that runs as root (or with `CAP_SYS_NICE`); `/threads` says whether it works.
  If other programs on the machine matter as much as the server, set `priority = false`.
- **From 100 players on,** some things are done less often: what players see is worked out 10 times a second instead of 20
  (an entity can show up 50 ms later), the locator bar is updated 5 times a second, and compression is quicker but weaker
  (roughly 10 % more data to send). `many_players = false` turns this off.

## What it does not do

It does **not** make the game itself multi-threaded. Mobs, blocks, redstone and commands still run on one thread, as BDS
is closed source and not built for anything else. It helps when *players near each other* are the load. It will not help
a server that is slow because of mob farms or redstone.

## Requirements

- BDS **1.26.71.1 for Linux** with Endstone **0.11.18**, and no other version: the plugin replaces functions inside the
  server. It checks them first, and on any other build it logs `Not active` and changes nothing. **Each BDS update needs
  a new version of the plugin.**
- glibc 2.38 or later for the ready-made file (Ubuntu 24.04, Debian 13 or newer). On older systems, build it yourself.
- If another plugin listens to `PacketSendEvent`, packets go the usual way and most of the gain is lost. `/threads` says so.

## Install

Install Endstone if you do not have it yet:

    pip install endstone==0.11.18

Copy [`endstone_bedrock_threads.so`](endstone_bedrock_threads.so) into the server's `plugins` folder and
restart. The log should say `Active with N worker thread(s)`. Back up your world and try it on a copy of your server first.

`plugins/bedrock_threads/config.toml` is made on the first start:

| Setting | Default | |
|---|---|---|
| `threads` | `"auto"` | Worker threads. `"auto"` is one less than the cores, up to 8; `0` turns them off. |
| `fast_lookup` | `true` | The lookup table |
| `batching` | `true` | Collecting packets; the threads need this |
| `compress` | `true` | Compressing on several threads |
| `priority` | `true` | The game thread goes before everything else on the machine |
| `many_players` | `true` | Doing some things less often from 100 players on |

Coming from an older version, replace the `.so` and restart. A `config.toml` that is there already stays as it is, and the new
settings are on unless you add them.

`/threads` (operators) shows what it has done; `/threads on` and `/threads off` switch the worker threads.

## Measurements

Server and bots shared one 4-core machine, so these numbers vary between runs. Bots were mining and walking near spawn,
except where noted. A tick has to take under 50 ms for 20 ticks per second (TPS).

Version 0.6.0 and 0.5.0, 200 bots mining and walking near spawn, two runs of 25 s each, in turn. "Tick" is what the server
reports as its tick time (MSPT):

| | TPS | Tick, average | Tick, 95 % are below |
|---|---|---|---|
| 0.5.0 | 20.0, 19.0 | 35, 44 ms | 61, 81 ms |
| 0.6.0 | 20.0, 19.8 | 29, 32 ms | 44, 53 ms |

Most of that comes from priority. The bots run on the same 4 cores (2.1 GHz); where nothing else needs the cores, expect less.
Another server with 200 bots reached 16 TPS and 64 ms with 0.5.0, so measure on your own.

Everyone standing still at spawn is much easier: with 0.6.0, 283 bots ran at 20.0 TPS with ticks of 20 ms on average (95 %
below 33 ms). 300 were asked for; the others did not get in within 7 minutes.

Version 0.5.0, everyone standing at spawn, one run each. "Tick" is what the server reports as its tick time (MSPT):

| Bots | TPS | Tick, average | Tick, 95 % are below | CPU time of the server thread per tick |
|---|---|---|---|---|
| 200 | 20.0 | 12 ms | 18 ms | 24 ms |
| 250 | 20.0 | 15 ms | 23 ms | 28 ms |
| 375 | 19.5 | 44 ms | 80 ms | 40 ms |

The CPU time is higher because the server also reads what players send between ticks. **375 is more than this machine can
hold:** the server's memory grew to 8 GB, which means that data piled up faster than it went out. That began at about 200
to 250 players while others kept joining; with 250 online and nobody joining, memory stayed at 1.2 GB. 500 bots were asked
for, and did not get in. Players who move apart cost much more (see "Players spread out").

At 200 bots, switched back and forth in the same session, 0.5.0 took 7.0 ± 0.5 ms off the tick (13.9 instead of 20.9 ms)
compared with 0.4.0, before the changes to the network were in.

Version 0.4.0: average time to send one packet, with and without what is new since 0.3.0, switched every few seconds in the
same session:

| Packet | 120 bots | 200 bots |
|---|---|---|
| New mob | 42.4 → 4.7 µs | 54.8 → 10.6 µs |
| New player | 70.5 → 36.9 µs | 84.5 → 45.6 µs |
| Terrain | 19.8 → 5.9 µs | 33.4 → 10.4 µs |
| Mob gone | 1.9 → 0.6 µs | 2.5 → 0.5 µs |
| Position of a player | 3.3 → 2.1 µs | 3.9 → 1.4 µs |

That comes to about 0.7 ms per tick at 120 bots and 5 ms at 200. The CPU time of whole ticks varies more than that: measured
that way it saves 1.1 ± 0.7, 0.4 ± 0.8 and 1.4 ± 0.7 ms of 35 to 39 ms at 120 bots, and nothing could be shown at 200
(-3.7 ± 5.8 of about 100 ms).

Version 0.3.0 with and without what is new since 0.2.0, switched every 4 s in the same session (120 bots, 6 pairs each,
± standard error): it saves **3.8 ± 1.2 and 4.4 ± 1.1 ms** of the server thread's CPU time per tick, about a tenth (35.8 instead
of 39.5 ms and 32.3 instead of 36.8 ms).

200 bots, three runs of 25 s each, in turn:

| | TPS | CPU time of the server thread per tick |
|---|---|---|
| 0.2.0 | 8.6, 4.8, 5.9 | 75, 130, 104 ms |
| 0.3.0 | 8.2, 7.0, 6.3 | 72, 83, 95 ms |

Runs differ too much to say that 0.3.0 is faster there. **200 busy players are too many for this machine:** its four cores are
full, and in an earlier test the server's main thread spent over a third of the time waiting for a free one. Give the server
fast cores that nothing else uses.

Where the server thread's time goes at 200 bots with 0.3.0 (one profile, 78 ms per tick, rounded):

| | Share |
|---|---|
| The game: blocks, mobs, movement of players, and what could not be told apart | 39% |
| New entities and who sees them | 11% |
| Sending terrain | 8% |
| Sending the recipe list to players who join | 2% |
| Player input | 6% |
| Operating system | 6% |
| Questions about players | 5% |
| Movement of mobs | 5% |
| Block events | 4% |
| Other packets | 4% |
| Locator bar | 5% |

### Players spread out

Version 0.4.0, one run each, with priority for the server over the bots on the same 4 cores. This is the load that the plugin
can do least about: every player keeps their own piece of the world running (blocks, mobs, light), and that is the game itself.

| Bots | TPS | CPU time of the server thread per tick |
|---|---|---|
| 25, walking, far from each other | 20.0 | 40 ms |
| 40, the same | 16.4 | 58 ms |
| 40, view distance 10 instead of 32 | 18.1 | 53 ms |
| 40, without the plugin | 15.0 | 64 ms |
| 200 told to walk out from spawn in all directions (27 of them never got the order) | 11.3 | 73 ms |

Everyone standing still at spawn, while more and more join: about 20 TPS up to 200 players, 19 at 256, 10 to 14 at 306 to
363. **500 bots did not get in:** from about 310 on, others left or failed to log in as fast as new ones came. By then two
threads of the server are full: the one with the game and the one with the network. The latter goes through the connections
of all players for every packet it sends.

### Earlier versions

| Bots | Measured for | Without the plugin | With version 0.2.0 |
|---|---|---|---|
| 120 | 25–30 s | 1.5 and 2.6 TPS, 659 and 383 ms | 20.0 TPS, 31 ms |
| 160 | 30 s | not measured | 16.1 TPS, 62 ms |

With version 0.1.0 (not measured again): 80 bots 20.0 TPS, 20 ms (7.1 TPS, 129 ms without the plugin); 120 bots for 80 s
16.7 TPS, 55 ms; 160 bots 16.1 and 14.8 TPS, 59 and 67 ms; 200 bots 5.3 TPS, with the machine full; 257 standing still
16.8 TPS, 58 ms.

On this machine 0.2.0 reached about the same tick rate as 0.1.0: it moves more work off the server's thread, but the
bots need the same four cores. Whether it gets further on a server with cores to spare has not been tested.

What single parts save of the server thread's CPU time, switched on and off every 3 s in the same session (120 bots,
7 pairs, ± standard error; a tick took 30 to 37 ms of it):

| Part | Saved per tick |
|---|---|
| Locator bar, all bots walking | 2.3 ± 0.4 ms |
| Waiting for one connection instead of all, all bots walking | 1.3 ± 0.6 ms |

Not tested: real players, and runs of more than a few minutes.

If you do not need the locator bar, `/gamerule playerwaypoints off` saves its cost. It also stops the server from showing
players where others are, which you may want on a factions or anarchy server anyway.

## Build

Needs clang 18 or later with libc++, CMake 3.25 and Ninja.

    CC=clang CXX=clang++ cmake -B build -G Ninja
    ninja -C build

`-DBEDROCK_THREADS_VERIFY=ON` makes a slow test build that asks the server's own code who should get each entity packet
and compares. `bench/` has the load test. It expects the bot's repository, a prepared server
folder and Endstone at paths you can change with its options (`--repo`, `--base`, `--endstone`, `--out`).

## Licence

[MIT](LICENSE)
