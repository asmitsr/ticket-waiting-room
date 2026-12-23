"""Ticket sale waiting room: FIFO admission into a limited active pool.

Buyers queue by arrival time. When an active slot opens (buyer leaves or
their admitted session expires), the longest-waiting buyer is admitted.

Run:  python3 app.py            # PORT env var, default 8003
Test: python3 -m unittest
"""
import json
import os
import threading
import time
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote, urlparse


class WaitingRoom:
    def __init__(self, capacity=100, session_ttl=300.0, clock=time.monotonic):
        if capacity <= 0 or session_ttl <= 0:
            raise ValueError("capacity and session_ttl must be positive")
        self.capacity = capacity
        self.session_ttl = session_ttl
        self.clock = clock
        self._lock = threading.Lock()
        self._queue = deque()   # user_ids waiting, oldest first
        self._entries = {}      # user_id -> entry dict
        self._seq = 0           # arrival counter: the fairness order

    # -- internals (call with lock held) ---------------------------------
    def _sweep_locked(self, now):
        """Expire admitted sessions, then admit from the front of the queue
        while slots are free. Admission order is strictly arrival order."""
        expired = [uid for uid, e in self._entries.items()
                   if e["status"] == "admitted" and e["expires_at"] <= now]
        for uid in expired:
            del self._entries[uid]
        active = sum(1 for e in self._entries.values()
                     if e["status"] == "admitted")
        while active < self.capacity and self._queue:
            entry = self._entries[self._queue.popleft()]
            entry["status"] = "admitted"
            entry["expires_at"] = now + self.session_ttl
            active += 1

    def _snapshot_locked(self, user_id):
        entry = self._entries[user_id]
        position = 0
        if entry["status"] == "waiting":
            position = list(self._queue).index(user_id) + 1
        return {"user_id": user_id, "status": entry["status"],
                "position": position,
                "expires_in_seconds": (
                    max(0.0, entry["expires_at"] - self.clock())
                    if entry["status"] == "admitted" else None)}

    @staticmethod
    def _validate(user_id):
        if not isinstance(user_id, str) or not user_id or len(user_id) > 128:
            raise ValueError("user_id must be a non-empty string (max 128)")

    # -- public API --------------------------------------------------------
    def join(self, user_id):
        """Join the queue (idempotent: re-joining keeps your place)."""
        self._validate(user_id)
        with self._lock:
            now = self.clock()
            self._sweep_locked(now)
            if user_id not in self._entries:
                self._seq += 1
                self._entries[user_id] = {
                    "status": "waiting", "seq": self._seq,
                    "expires_at": None}
                self._queue.append(user_id)
                self._sweep_locked(now)  # admit at once if a slot is free
            return self._snapshot_locked(user_id)

    def status(self, user_id):
        self._validate(user_id)
        with self._lock:
            self._sweep_locked(self.clock())
            if user_id not in self._entries:
                return None
            return self._snapshot_locked(user_id)

    def leave(self, user_id):
        """Leave the queue or give up an active slot; promotes the next."""
        self._validate(user_id)
        with self._lock:
            self._sweep_locked(self.clock())
            entry = self._entries.pop(user_id, None)
            if entry is None:
                return False
            if entry["status"] == "waiting":
                self._queue.remove(user_id)
            self._sweep_locked(self.clock())
            return True

    def heartbeat(self, user_id):
        """Extend an admitted session. Returns the snapshot, or None."""
        self._validate(user_id)
        with self._lock:
            now = self.clock()
            self._sweep_locked(now)
            entry = self._entries.get(user_id)
            if entry is None or entry["status"] != "admitted":
                return None
            entry["expires_at"] = now + self.session_ttl
            return self._snapshot_locked(user_id)

    def stats(self):
        with self._lock:
            self._sweep_locked(self.clock())
            admitted = sum(1 for e in self._entries.values()
                           if e["status"] == "admitted")
            return {"capacity": self.capacity, "admitted": admitted,
                    "waiting": len(self._queue)}


def make_handler(room):
    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def _send(self, status, body):
            data = json.dumps(body).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def _body(self):
            length = int(self.headers.get("Content-Length", 0))
            if length <= 0 or length > 8192:
                raise ValueError("body must be JSON, at most 8192 bytes")
            payload = json.loads(self.rfile.read(length))
            if not isinstance(payload, dict):
                raise ValueError("body must be a JSON object")
            return payload

        def do_GET(self):
            path = urlparse(self.path).path
            if path == "/health":
                return self._send(200, {"status": "ok"})
            if path == "/stats":
                return self._send(200, room.stats())
            if path.startswith("/status/"):
                try:
                    snap = room.status(unquote(path[len("/status/"):]))
                except ValueError as exc:
                    return self._send(400, {"error": str(exc)})
                if snap is None:
                    return self._send(404, {"error": "not in waiting room"})
                return self._send(200, snap)
            return self._send(404, {"error": "not found"})

        def do_POST(self):
            path = urlparse(self.path).path
            if path not in ("/join", "/leave", "/heartbeat"):
                return self._send(404, {"error": "not found"})
            try:
                user_id = self._body().get("user_id")
                if path == "/join":
                    return self._send(200, room.join(user_id))
                if path == "/leave":
                    if not room.leave(user_id):
                        return self._send(404,
                                          {"error": "not in waiting room"})
                    return self._send(200, {"left": True})
                snap = room.heartbeat(user_id)
                if snap is None:
                    return self._send(409, {"error": "not admitted"})
                return self._send(200, snap)
            except (ValueError, json.JSONDecodeError) as exc:
                return self._send(400, {"error": str(exc)})

    return Handler


def make_server(port, room=None):
    if room is None:
        room = WaitingRoom(
            capacity=int(os.environ.get("ROOM_CAPACITY", "100")),
            session_ttl=float(os.environ.get("ROOM_SESSION_TTL", "300")))
    return ThreadingHTTPServer(("127.0.0.1", port), make_handler(room))


if __name__ == "__main__":
    port = int(os.environ.get("PORT", "8003"))
    print(f"ticket-waiting-room listening on http://127.0.0.1:{port}")
    make_server(port).serve_forever()
