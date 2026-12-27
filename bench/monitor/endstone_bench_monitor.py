# Endstone plugin: writes the time of every server tick to a CSV, with players and (every 100 ticks) entities.
import os, time
from endstone.event import PacketSendEvent, event_handler
from endstone.plugin import Plugin

class Listener:
    """BENCH_LISTEN=1: a plugin that looks at every packet sent, and drops one kind (TextPacket)."""
    seen = dropped = 0
    @event_handler
    def on_send(self, event: PacketSendEvent):
        self.seen += 1
        if event.packet_id == 9:
            self.dropped += 1
            event.is_cancelled = True

class BenchMonitor(Plugin):
    api_version = "0.11"
    def on_enable(self):
        self.out = open(os.environ.get("BENCH_CSV", "bench.csv"), "w", buffering=1)
        self.out.write("t,ticks,mspt,players,actors,cpu\n")
        self.n = 0
        self.listener = Listener()
        if os.environ.get("BENCH_LISTEN"):
            self.register_events(self.listener)
        self.server.scheduler.run_task(self, self.tick, delay=1, period=1)
    def tick(self):
        self.n += 1
        s = self.server
        actors = len(s.level.actors) if self.n % 100 == 0 else ""
        self.out.write(f"{time.time():.3f},{self.n},{s.current_mspt:.3f},{len(s.online_players)},{actors},{time.thread_time() * 1000:.3f}\n")
    def on_disable(self):
        if self.listener.seen:
            self.logger.info(f"LISTENER saw {self.listener.seen} packets, dropped {self.listener.dropped}")
