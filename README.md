# 03 — Ticket Sale Waiting Room (fair FIFO admission)

When ticket sales open, letting everyone hit checkout at once crashes the
checkout. A waiting room admits only `capacity` buyers at a time and queues
the rest **strictly by arrival order**. When an admitted buyer finishes,
leaves, or lets their session expire, the longest-waiting buyer takes the
slot. Nobody can jump the queue by refreshing: re-joining keeps your place.

Python 3 standard library only; room state lives in process memory.

## Architecture

```
buyers ──► POST /join ──► arrival sequence number
                              │
                  ┌───────────┴────────────┐
                  ▼                        ▼
           active pool               FIFO queue
           (≤ capacity,              (position 1, 2, 3…)
            session TTL)                   │
                  │                        │
        leave / expiry ──► slot opens ──► admit queue front
```

A single lock guards queue + pool, and every operation first *sweeps*:
expired sessions are removed and free slots are filled from the front of
the queue. Expiry is lazy (checked on each request) — no timer thread.

## The system-design lesson

- **Fairness is an ordering guarantee.** Admission order equals arrival
  order, even under concurrency: 100 simultaneous joins against capacity 10
  admit exactly 10 and assign unique queue positions 1–90 (proven in tests).
- **Bounded concurrency protects the downstream.** Checkout only ever sees
  `capacity` buyers; the queue absorbs the spike instead of the database.
- **Sessions must expire.** An admitted buyer who walks away would otherwise
  hold a slot forever. TTL + heartbeat gives active buyers more time while
  abandoned slots return to the queue automatically.

## API

| Method | Path | Description |
|---|---|---|
| `POST` | `/join` | Join (idempotent). Body: `{"user_id": "..."}` → `{"user_id", "status": "admitted"\|"waiting", "position", "expires_in_seconds"}` |
| `GET` | `/status/{user_id}` | Current status/position; `404` if not in the room (or expired) |
| `POST` | `/leave` | Give up queue place or active slot; promotes the next buyer |
| `POST` | `/heartbeat` | Extend an admitted session; `409` if not admitted |
| `GET` | `/stats` | `{"capacity", "admitted", "waiting"}` |
| `GET` | `/health` | `{"status": "ok"}` |

```bash
curl -s -X POST localhost:8003/join \
  -H 'Content-Type: application/json' -d '{"user_id": "buyer-1"}'
curl -s localhost:8003/status/buyer-1
curl -s localhost:8003/stats
```

Defaults: capacity 100, session TTL 300 s. Override with `ROOM_CAPACITY` /
`ROOM_SESSION_TTL` environment variables.

## Run and test

```bash
python3 app.py                 # PORT env var overrides 8003
python3 -m unittest -v         # 9 tests, no installs needed
```

## Scaling to production (not used here)

One process holds the whole room, so a restart empties it and multiple app
instances would each run their own queue. In production the queue moves to
**Redis** (sorted set scored by arrival time, or a list + Lua scripts for
atomic admit/expire), sessions become signed tokens the checkout verifies,
and position updates are pushed over WebSockets/SSE instead of polling.
Anti-bot checks and per-account limits sit in front of `/join`. None of
that is used here — in-memory queue behind one lock only.
