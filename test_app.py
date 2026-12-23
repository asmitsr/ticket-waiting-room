import json
import threading
import unittest
import urllib.error
import urllib.request

from app import WaitingRoom, make_server


class FakeClock:
    def __init__(self):
        self.now = 0.0

    def __call__(self):
        return self.now


class WaitingRoomTests(unittest.TestCase):
    def setUp(self):
        self.clock = FakeClock()
        self.room = WaitingRoom(capacity=2, session_ttl=60, clock=self.clock)

    def test_first_buyers_admitted_rest_queue_in_order(self):
        self.assertEqual(self.room.join("a")["status"], "admitted")
        self.assertEqual(self.room.join("b")["status"], "admitted")
        c, d = self.room.join("c"), self.room.join("d")
        self.assertEqual((c["status"], c["position"]), ("waiting", 1))
        self.assertEqual((d["status"], d["position"]), ("waiting", 2))

    def test_leave_admits_longest_waiting_first(self):
        for uid in "abcd":
            self.room.join(uid)
        self.room.leave("a")
        self.assertEqual(self.room.status("c")["status"], "admitted")
        self.assertEqual(self.room.status("d")["position"], 1)
        self.room.leave("b")
        self.assertEqual(self.room.status("d")["status"], "admitted")

    def test_expired_session_frees_slot_for_next_in_line(self):
        for uid in "abc":
            self.room.join(uid)
        self.clock.now += 61  # a and b expire
        self.assertEqual(self.room.status("c")["status"], "admitted")
        self.assertIsNone(self.room.status("a"))

    def test_heartbeat_extends_admitted_session(self):
        self.room.join("a")
        self.room.join("b")
        self.room.join("c")
        self.clock.now += 50
        self.room.heartbeat("a")  # a now expires at t=110, b at t=60
        self.clock.now += 20      # t=70: only b expired, c takes b's slot
        self.assertEqual(self.room.status("a")["status"], "admitted")
        self.assertEqual(self.room.status("c")["status"], "admitted")
        self.assertIsNone(self.room.heartbeat("ghost"))

    def test_rejoin_is_idempotent_and_keeps_place(self):
        for uid in "abc":
            self.room.join(uid)
        again = self.room.join("c")
        self.assertEqual((again["status"], again["position"]), ("waiting", 1))
        self.assertEqual(self.room.stats(), {"capacity": 2, "admitted": 2,
                                             "waiting": 1})

    def test_waiting_buyer_leaving_closes_the_gap(self):
        for uid in "abcd":
            self.room.join(uid)
        self.assertTrue(self.room.leave("c"))
        self.assertEqual(self.room.status("d")["position"], 1)
        self.assertFalse(self.room.leave("ghost"))
        self.assertIsNone(self.room.status("ghost"))

    def test_invalid_input_rejected(self):
        for bad in ["", None, 42, "x" * 129]:
            with self.assertRaises(ValueError):
                self.room.join(bad)

    def test_concurrent_joins_never_exceed_capacity(self):
        room = WaitingRoom(capacity=10, session_ttl=60)
        barrier = threading.Barrier(100)

        def worker(i):
            barrier.wait()
            room.join(f"user-{i}")

        threads = [threading.Thread(target=worker, args=(i,))
                   for i in range(100)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        stats = room.stats()
        self.assertEqual(stats["admitted"], 10)
        self.assertEqual(stats["waiting"], 90)
        positions = sorted(room.status(f"user-{i}")["position"]
                           for i in range(100)
                           if room.status(f"user-{i}")["status"] == "waiting")
        self.assertEqual(positions, list(range(1, 91)))  # no dup positions

    def test_http_api(self):
        server = make_server(0, WaitingRoom(capacity=1, session_ttl=60))
        threading.Thread(target=server.serve_forever, daemon=True).start()
        base = f"http://127.0.0.1:{server.server_address[1]}"

        def post(path, payload):
            req = urllib.request.Request(
                base + path, method="POST",
                data=json.dumps(payload).encode(),
                headers={"Content-Type": "application/json"})
            with urllib.request.urlopen(req) as resp:
                return resp.status, json.load(resp)

        try:
            self.assertEqual(post("/join", {"user_id": "a"})[1]["status"],
                             "admitted")
            snap = post("/join", {"user_id": "b"})[1]
            self.assertEqual((snap["status"], snap["position"]),
                             ("waiting", 1))
            post("/leave", {"user_id": "a"})
            with urllib.request.urlopen(base + "/status/b") as resp:
                self.assertEqual(json.load(resp)["status"], "admitted")
            with urllib.request.urlopen(base + "/health") as resp:
                self.assertEqual(json.load(resp), {"status": "ok"})
            with self.assertRaises(urllib.error.HTTPError) as ctx:
                urllib.request.urlopen(base + "/status/ghost")
            self.assertEqual(ctx.exception.code, 404)
        finally:
            server.shutdown(); server.server_close()


if __name__ == "__main__":
    unittest.main()
