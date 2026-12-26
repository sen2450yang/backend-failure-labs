import asyncio
import http.client as http
import unittest
import empty_queue as queue
import lost_reply as reply


class LostReply(unittest.TestCase):
    def test_mixed_faults(self):
        expected = {"stop": (100,90,10,95,5,0,0), "retry": (110,100,0,105,0,5,0),
                    "stable-key": (110,100,0,100,0,0,5)}
        for name, values in expected.items():
            with self.subTest(name=name):
                self.assertEqual(reply.run(name), values)

    def test_two_indistinguishable_exceptions(self):
        for fault, expected in (("before",0), ("after",1)):
            with self.subTest(fault=fault):
                with reply.local_service({"a":fault}) as (address, rows):
                    with self.assertRaises(http.RemoteDisconnected):
                        reply.send(address, "a")
                self.assertEqual(rows["a"], expected)

    def test_identity_and_conflict(self):
        with reply.local_service({}) as (addr, rows):
            one, first = reply.send(addr, "same", "p")
            two, again = reply.send(addr, "same", "p")
            conflict, _ = reply.send(addr, "different", "p")
            fresh, last = reply.send(addr, "same", "q")
            self.assertEqual((one,two,conflict,fresh), (201,200,409,201))
            self.assertEqual(first, again)
            self.assertNotEqual(first, last)
        self.assertEqual(rows, {"same":2})

    def test_malformed_key(self):
        with reply.local_service({}) as (addr, rows):
            self.assertEqual(reply.send(addr, "bad", "")[0], 400)
        self.assertFalse(rows)


class Backlog(unittest.IsolatedAsyncioTestCase):
    async def test_interleaving(self):
        samples = await queue.experiment()
        for stage, target in {"idle":(0,0,0,100), "queued":(2,0,0,100),
                              "blocked":(0,2,30000,100), "drained":(0,0,0,102)}.items():
            row = samples[stage]
            self.assertEqual(tuple(row[k] for k in ("waiting","active","oldest_ms","completed")),target)
            self.assertEqual(row["p95_ms"],50)
            self.assertEqual(row["failed"]+row["cancelled"],0)

    async def test_waiting_age_and_error(self):
        c = queue.Clock()
        line = queue.Line(c)
        self.assertIsNone(line.snapshot()["p95_ms"])
        line.put()
        c.advance(20)
        line.put()
        c.advance(10)
        self.assertEqual(line.snapshot()["oldest_ms"],30)
        async def fail(job):
            raise ValueError("fail")
        with self.assertRaises(ValueError):
            await line.handle_one(fail)
        self.assertEqual(line.snapshot()["failed"],1)
        self.assertEqual(line.snapshot()["oldest_ms"],10)
        self.assertEqual(line.snapshot()["waiting"],1)
        self.assertIsNone(line.snapshot()["p95_ms"])

    async def test_cancellation(self):
        line = queue.Line(queue.Clock())
        gate = asyncio.Event()
        active = asyncio.Event()
        async def work(job):
            active.set()
            await gate.wait()
        line.put()
        task = asyncio.create_task(line.handle_one(work))
        await asyncio.wait_for(active.wait(),timeout=5)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        await asyncio.wait_for(line.ready.join(),timeout=5)
        row = line.snapshot()
        self.assertEqual((row["cancelled"],row["completed"],row["active"],row["waiting"]),(1,0,0,0))

    async def test_no_data_is_not_zero(self):
        q = queue.Line(queue.Clock())
        self.assertIsNone(q.snapshot()["p95_ms"])
        async def instant(job):
            pass
        q.put()
        await q.handle_one(instant)
        self.assertEqual(q.snapshot()["p95_ms"],0)

    async def test_pending_after_last_worker(self):
        c = queue.Clock()
        q = queue.Line(c)
        q.put()
        q.put()
        blocked = asyncio.Event()
        release = asyncio.Event()

        async def wait(job):
            if len(q.active) == 2:
                blocked.set()
            await release.wait()

        work = [asyncio.create_task(q.handle_one(wait)) for _ in range(2)]
        await asyncio.wait_for(blocked.wait(), timeout=5)
        c.advance(30_000)
        q.put()
        c.advance(250)
        release.set()
        await asyncio.gather(*work)
        row = q.snapshot()
        self.assertEqual((row["active"], row["waiting"], row["oldest_ms"]), (0, 1, 250))
        await q.handle_one(wait)
        await asyncio.wait_for(q.ready.join(), timeout=5)
        self.assertEqual(q.snapshot()["oldest_ms"], 0)


if __name__ == "__main__":
    unittest.main()
