# The queue is empty. Two jobs have been waiting 30 seconds.

**LedgerLensLab** · [Runnable experiment](empty_queue.py) · [Regression tests](test_labs.py) · [First lab](lost-reply.md)

The same line appears twice on the dashboard.

```text
waiting jobs   0        successful job latency p95   50 ms
```

The first time the workers are idle. The second time every worker is stuck. Which measurement would let you tell the difference?

This lab stops two Python workers at the point where they have taken their jobs but cannot finish them. There's no race to grab a screenshot. An `asyncio.Event` holds the workers until the program has recorded the measurements.

## Run the experiment

From a checkout of [the repository](https://github.com/sen2450yang/backend-failure-labs), run these commands with Python 3.11 or newer.

```sh
python -B empty_queue.py
python -B -m unittest -v test_labs.Backlog
```

The event loop, queue, workers and suspension points are real. Time is an explicit input. The program advances a logical clock by 30,000 milliseconds while the two workers sit behind a gate. You don't need to wait half a minute. This is a test of measurement semantics, so the output makes no throughput claim.

```text
phase      waiting  active  oldest_ms  completed  p95_ms
idle             0       0          0        100      50
queued           2       0          0        100      50
blocked          0       2      30000        100      50
drained          0       0          0        102      50
```

Read the first and third rows across. Queue depth, completion count and p95 are all identical. The active count and the age of the oldest unfinished job tell the two rows apart.

## A worker can make a metric look better by getting stuck

The first hundred jobs each take 50 logical milliseconds. Then two jobs arrive together. There are three relevant timestamps for each job.

| Point | Change in state | Measurement that changes here |
|---|---|---|
| A producer enqueues a job | Waiting starts | Queue depth rises, age starts |
| A worker takes it | Waiting ends, processing starts | Queue depth falls, active count rises |
| Work reaches a terminal outcome | Processing ends | Active count falls, outcome count rises |

Python's [`asyncio.Queue.qsize()`](https://docs.python.org/3/library/asyncio-queue.html#asyncio.Queue.qsize) answers how many items remain in the queue. Once a worker takes an item, the queue no longer includes it in that count. The worker can spend the next hour waiting on a slow dependency.

This is why the experiment uses a second event in addition to the gate. It ensures both workers have reached the blocking point before the clock moves.

```python
async def blocked(job):
    if len(line.active) == 2:
        both_started.set()
    await gate.wait()

workers = [asyncio.create_task(line.handle_one(blocked)) for _ in range(2)]
await asyncio.wait_for(both_started.wait(), timeout=5)
clock.advance(30_000)
phases["blocked"] = line.snapshot()
```

The five-second timeout is a wall-clock guard against a broken test. The 30 seconds are part of the simulated workload. Replacing the event with a short sleep makes a slower machine capable of changing the meaning of your sample.

## Why p95 misses this twice

During the stall there are only 100 completed observations. Both slow jobs are absent because neither has finished. Even p100 of the completed set would report 50 ms at that point.

After the gate opens, the two slow completions finally enter the sample. The lab uses a nearest-rank percentile. For 102 values, the 95th percentile is observation 97 when sorted in ascending order. Values 1 through 100 are 50 ms. Only values 101 and 102 are 30,000 ms. An exact calculation still gives 50 ms.

That distinction affects the remedy. A higher percentile might catch the two jobs after completion. To find the stall while somebody can still intervene, include unfinished work in the measurements.

## Keep the clock running across the handoff

The program remembers the arrival time for each outstanding job. Dequeuing moves a job into `active` and leaves the arrival time in place. This gives a simple invariant at every sampling point in the lab.

```python
assert len(line.outstanding) == line.ready.qsize() + len(line.active)
```

The oldest age is the current clock minus the earliest outstanding arrival. When the set is empty we report zero. A brand-new job can also have age zero, so the count gives that number context. The success percentile has a different convention. Before the first success, its value is absent. That keeps “no observations” distinct from a genuine zero-duration sample.

The worker calls `task_done()` in a `finally` block and records success, failure and cancellation separately. In this experiment, failure and cancellation are terminal. If your queue redelivers a failed job, keep the original enqueue time across attempts and account for the handoff. Otherwise a job can look permanently young by repeatedly failing.

## What to put on a dashboard

For a single worker pool I would start with four measurements. Use the queue name as a bounded dimension and keep individual job IDs in diagnostic records.

| Measurement | Type | Question |
|---|---|---|
| `jobs_waiting` | Gauge | Is work accumulating before pickup? |
| `jobs_active` | Gauge | Are workers holding anything? |
| `oldest_unfinished_seconds` | Gauge | Is any job past the time we promised? |
| `jobs_finished_total` by outcome | Counter | Is work finishing, and how? |

Take the maximum age across disjoint workers when looking for a single straggler. Keep a completion-duration histogram too. It describes a different population. For the two stuck jobs above, a rule that requires a nonempty waiting queue will never fire. A rule that checks unfinished work and its age can fire while the workers are still blocked.

The sample calculates a minimum over an in-memory dictionary and sorts every completed duration. That keeps the calculation visible in a short program. For long-running services, bound the observation window, use a histogram, and maintain an ordered index of outstanding arrival times or read an equivalent broker metric. The [Prometheus instrumentation guidance](https://prometheus.io/docs/practices/instrumentation/) is a useful starting point.

One last check takes a minute. Add a third job just before opening the gate and advance the clock another 250 ms. After the two workers finish, sample before calling `join()`. Active should be zero, waiting should be one, and the oldest unfinished age should be 250 ms. Handle the third job before calling `join()` so the queue can drain. A version of this check is in `test_pending_after_last_worker`.

---

This original lab uses synthetic data and was written and tested with OpenAI Codex. [Reproduction notes and usage](README.md).
