# I got 100 successful responses. Why are there 105 print jobs?

**LedgerLensLab** · [Runnable experiment](lost_reply.py) · [Regression tests](test_labs.py) · [Second lab](empty-queue.md)

Suppose your client submits a hundred posters to a print queue. Ten connections close before the client gets an HTTP status line. You retry each of those ten requests once. Every poster now has a ticket. The operator finds five extra jobs on the server.

You can reproduce this on a laptop without a printer. The experiment opens a real HTTP connection to a local Python server and records the jobs in SQLite. A job in this article means a committed queue entry. We never send anything to physical hardware.

## Make the client see the same exception twice

From a checkout of [this repository](https://github.com/sen2450yang/backend-failure-labs), run the following with Python 3.11 or later.

```sh
python -B lost_reply.py
python -B -m unittest -v test_labs.LostReply
```

Here's the output from the first command on CPython 3.11.15 with SQLite 3.40.1. CPython 3.14.3 with SQLite 3.50.4 produced the same counts.

```text
policy      attempts  confirmed  unknown  rows  missing  extra  replays
stop             100         90       10    95        5      0        0
retry            110        100        0   105        0      5        0
stable-key       110        100        0   100        0      0        5
```

The most useful row is the first one. Ninety responses reached the client. Ninety-five inserts reached the database. The gap tells you where a retry can hurt.

The server has a fault schedule that the client doesn't see. For the first five documents it consumes the request and closes the connection before inserting. For the next five it inserts, commits, and closes the connection before replying. The fault is consumed on the first attempt for each document. All later requests take the normal path.

| First attempt | What the server did | What the client saw | Rows after an unkeyed retry |
|---|---|---|---:|
| Posters 000–004 | Closed before insert | `RemoteDisconnected` | 1 each |
| Posters 005–009 | Committed, then closed | `RemoteDisconnected` | 2 each |
| Posters 010–099 | Committed and replied | 201 and a ticket | 1 each, no retry |

Python raises [`RemoteDisconnected`](https://docs.python.org/3/library/http.client.html#http.client.RemoteDisconnected) here when `getresponse()` reads no data from the connection. A trace ending at that exception fits both stories. No amount of client-side exception matching can tell you which of these two inserts happened.

## Put an identity on the intention

Imagine the user wants two copies of one poster. Deduplicating by the document would discard a legitimate order. The unit that needs an identifier is one press of the print button. Two presses can refer to the same document. A retry carries the identifier from the original press.

The experiment generates a predictable key per document because its test workload requests each poster exactly once. In an application, generate and persist an operation identifier before the first attempt. If a queue restarts the worker, reload the same identifier. A fresh ID inside the retry loop defeats the guarantee.

The server places the request identifier on the actual job row. A unique constraint makes the database arbitrate the insert. Here is the decision point in [`PrintStore.enqueue`](lost_reply.py).

```python
with self.db:
    cursor = self.db.execute(
        "INSERT INTO jobs(request_key, document) VALUES (?, ?) "
        "ON CONFLICT(request_key) DO NOTHING", (key, document)
    )
    if cursor.rowcount == 1:
        return 201, {"ticket": cursor.lastrowid}
    ticket, original = self.db.execute(
        "SELECT ticket, document FROM jobs WHERE request_key = ?", (key,)
    ).fetchone()
    if original != document:
        return 409, {"error": "key already bound to another document"}
    return 200, {"ticket": ticket}
```

Three details matter.

* The [conflict target](https://www.sqlite.org/lang_upsert.html) is specifically `request_key`. A different constraint failure should surface as a failure.
* On a conflict, the reply contains the original ticket. Returning the previous successful result lets a client recover a response it never received. Reusing the key with a different document returns 409.
* Python exits the connection context before the caller gets the returned tuple. With the transaction settings used here, the insert has committed by the time the handler can inject the second fault. An in-memory database is enough for a lost TCP reply. It cannot demonstrate recovery after a process crash.

In the two unkeyed policies the key is SQL `NULL`. SQLite permits [multiple nulls in a UNIQUE column](https://www.sqlite.org/lang_createtable.html#uniqueconst). That gives both control groups the same schema.

## Count what was actually created

A total row count can lie even when it looks right. One missing job and one duplicate cancel out. After the server stops, the harness groups rows by document. It counts a missing document once and every extra copy separately.

```python
missing = sum(copies[d] == 0 for d in docs)
extra = sum(max(copies[d] - 1, 0) for d in docs)
```

That grouping works for this fixture because each document represents one requested job. For a production reconciliation, group by the original operation ID. Keep separate counters for physical attempts, business operations, replayed results and unresolved outcomes. One stable-key run made 110 attempts, got 100 confirmations and returned 5 stored results. The other 5 failed attempts had left nothing to replay.

Try changing the split in `faults` from 5 to 8. Predict the unkeyed total before you run it. Eight attempts now fail before a write and two fail after a write, so retrying all ten leaves 102 rows.

## Where the experiment stops

The HTTP server deliberately processes one request at a time. A multi-tenant service would scope keys by account and operation, compare all effect-bearing inputs, define how long replay records survive, and test concurrent contenders with the actual database and isolation mode.

There is also a second failure boundary after this one. If a downstream printer accepts a job and its acknowledgement gets lost, the queue row cannot tell you whether paper came out. That boundary needs its own receipt or reconciliation path. For a system you operate, a useful question to ask during review is simple. When the connection closes right after the effect, which durable record can the next attempt read?

---

This original lab uses synthetic data and was written and tested with OpenAI Codex. [Reproduction notes and usage](README.md).
