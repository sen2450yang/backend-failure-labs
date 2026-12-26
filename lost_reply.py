"""Lose the connection before or after COMMIT. Everything stays on loopback."""
from collections import Counter
from contextlib import closing, contextmanager
import http.client as http
from http.server import BaseHTTPRequestHandler, HTTPServer
import json
import sqlite3
import threading


class PrintStore:
    """One local table is both the effect and the replay record."""

    def __init__(self, db):
        self.db = db
        db.execute("""CREATE TABLE jobs (
            ticket INTEGER PRIMARY KEY,
            request_key TEXT UNIQUE,
            document TEXT NOT NULL
        )""")

    def enqueue(self, key, document):
        if not document or (key is not None and not key.strip()):
            return 400, {}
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


class Endpoint(BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_POST(self):
        if self.path != "/print":
            return self.send_error(404)
        try:
            length = int(self.headers.get("Content-Length", "-1"))
            if not 0 < length <= 1024:
                return self.send_error(400)
            item = json.loads(self.rfile.read(length))["document"]
            if not isinstance(item, str):
                return self.send_error(400)
        except (TypeError, ValueError, KeyError):
            return self.send_error(400)

        # The schedule belongs to the test harness, not the client.
        fault = self.server.faults.pop(item, None)
        if fault == "before":
            self.close_connection = True
            return
        status, result = self.server.store.enqueue(self.headers.get("Idempotency-Key"), item)
        if fault == "after":
            self.close_connection = True
            return
        payload = json.dumps(result).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)


@contextmanager
def local_service(faults):
    # HTTPServer handles requests serially. Main reads only after the worker stops.
    with closing(sqlite3.connect(":memory:", check_same_thread=False)) as db:
        with HTTPServer(("127.0.0.1", 0), Endpoint) as server:
            server.store = PrintStore(db)
            server.faults = dict(faults)
            worker = threading.Thread(target=server.serve_forever, args=(0.01,))
            worker.start()
            summary = Counter()
            try:
                yield server.server_address, summary
            finally:
                server.shutdown()
                worker.join()
                summary.update(row[0] for row in db.execute("SELECT document FROM jobs"))


def send(address, document, key=None):
    headers = {"Content-Type": "application/json"}
    if key is not None:
        headers["Idempotency-Key"] = key
    with closing(http.HTTPConnection(*address, timeout=5)) as connection:
        connection.request("POST", "/print", json.dumps({"document": document}), headers)
        response = connection.getresponse()
        return response.status, json.loads(response.read())


def run(mode):
    if mode not in ("stop", "retry", "stable-key"):
        raise ValueError(mode)
    docs = [f"poster-{n:03d}" for n in range(100)]
    faults = {d: "before" if i < 5 else "after" for i, d in enumerate(docs[:10])}
    attempts = confirmed = unknown = replays = 0
    with local_service(faults) as (address, copies):
        for document in docs:
            key = "intent-" + document if mode == "stable-key" else None
            attempts += 1
            try:
                status, data = send(address, document, key)
            except http.RemoteDisconnected:
                if mode == "stop":
                    unknown += 1
                    continue
                attempts += 1
                status, data = send(address, document, key)
            if status not in (200, 201) or "ticket" not in data:
                raise RuntimeError((document, status, data))
            confirmed += 1
            replays += int(status == 200)
    return (attempts, confirmed, unknown, sum(copies.values()),
            sum(copies[d] == 0 for d in docs),
            sum(max(copies[d] - 1, 0) for d in docs), replays)


if __name__ == "__main__":
    print("policy      attempts  confirmed  unknown  rows  missing  extra  replays")
    for mode in ("stop", "retry", "stable-key"):
        a, c, u, r, m, e, p = run(mode)
        print(f"{mode:<11} {a:8} {c:10} {u:8} {r:5} {m:8} {e:6} {p:8}")
