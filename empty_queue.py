"""Real asyncio scheduling, explicit logical milliseconds, no sleep-based timing."""
import asyncio
from dataclasses import dataclass
from math import ceil


@dataclass
class Clock:
    now: int = 0

    def advance(self, millis):
        if millis < 0:
            raise ValueError("time cannot go backward")
        self.now += millis


class Line:
    def __init__(self, clock):
        self.clock = clock
        self.ready = asyncio.Queue()
        self.outstanding = {}
        self.active = set()
        self.next_id = 0
        self.finished_ms = []
        self.failed = 0
        self.cancelled = 0

    def put(self):
        self.next_id += 1
        self.outstanding[self.next_id] = self.clock.now
        self.ready.put_nowait(self.next_id)
        return self.next_id

    async def handle_one(self, work):
        job = await self.ready.get()
        self.active.add(job)
        try:
            await work(job)
        except asyncio.CancelledError:
            self.cancelled += 1
            raise
        except Exception:
            self.failed += 1
            raise
        else:
            self.finished_ms.append(self.clock.now - self.outstanding[job])
        finally:
            self.active.remove(job)
            del self.outstanding[job]
            self.ready.task_done()

    def snapshot(self):
        n = len(self.finished_ms)
        p95 = sorted(self.finished_ms)[ceil(0.95*n)-1] if n else None
        oldest = min(self.outstanding.values(), default=self.clock.now)
        return {"waiting": self.ready.qsize(), "active": len(self.active),
                "oldest_ms": self.clock.now - oldest, "completed": n,
                "p95_ms": p95, "failed": self.failed, "cancelled": self.cancelled}


async def experiment():
    clock = Clock()
    line = Line(clock)

    async def quick(job):
        clock.advance(50)

    for _ in range(100):
        line.put()
        await line.handle_one(quick)
    phases = {"idle": line.snapshot()}

    gate = asyncio.Event()
    both_started = asyncio.Event()

    async def blocked(job):
        if len(line.active) == 2:
            both_started.set()
        await gate.wait()

    line.put()
    line.put()
    phases["queued"] = line.snapshot()
    workers = [asyncio.create_task(line.handle_one(blocked)) for _ in range(2)]
    await asyncio.wait_for(both_started.wait(), timeout=5)
    clock.advance(30_000)
    phases["blocked"] = line.snapshot()
    gate.set()
    await asyncio.gather(*workers)
    await asyncio.wait_for(line.ready.join(), timeout=5)
    phases["drained"] = line.snapshot()
    return phases


if __name__ == "__main__":
    print("phase      waiting  active  oldest_ms  completed  p95_ms")
    for phase, stats in asyncio.run(experiment()).items():
        print(f"{phase:<10} {stats['waiting']:7} {stats['active']:7} "
              f"{stats['oldest_ms']:10} {stats['completed']:10} {stats['p95_ms']:7}")
