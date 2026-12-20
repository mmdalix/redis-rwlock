# Compatibility

## Protocol versions

`PROTOCOL_VERSION` is a single integer embedded in the shared Lua and written to
`rwlock:__module__` on install. **Compatibility is exact-integer equality** — clients
with the same `PROTOCOL_VERSION` are guaranteed identical semantics and are safe to
contend on the same Redis; clients with a different version MUST NOT share a resource
namespace, and a client raises `IncompatibleServerLogic` (Node: `IncompatibleServerLogicError`,
Go: `ErrIncompatibleServerLogic`) when it detects a different version installed
(unless `allowIncompatibleProtocol` is set).

| PROTOCOL_VERSION | Status | Notes |
|---|---|---|
| **3** | current | `seq` and `fence` take `max(previous + 1, server ms)` and expire an hour after the clock passes their value (SPEC §4.7): strictly increasing forever, yet an idle resource leaves no keys behind — protocol 2 kept both counters forever, so per-entity or per-request resource names accreted two keys each. Fencing tokens are now epoch-ms-sized integers (13 digits). Key schema, script return contracts and grant semantics are otherwise unchanged. |
| **2** | superseded (shipped with Node 0.3.x, Go v0.3.x) | Indexed queue: mode-split `rqueue`/`wqueue` (seq order merged across both) + a `deadlines` ZSET, so pruning is O(expired) — never O(queue) — and `queued_writers` is a `ZCARD`. **Every mutating script ends with a grant pass** (acquire both paths; release even on `NOT_HELD`; cancel_wait every path) — no stranded-but-eligible waiters. `acquire` returns `TIMEOUT` for an ungrantable `wait_ms = 0` try-lock (nothing enqueued). ARGV validated before any write. `next_wake` covers the soonest deadline anywhere in the queue. `MAX_READER_BATCH` clamp 10000. |
| **1** | superseded (shipped with Node ≤ 0.2.x, Go v0.1.x) | Single `queue` ZSET; prune scanned the whole queue per op; grant pass ran only on release/cancel-head/maintenance. Semantics preserved by v2; the differences are the wire `TIMEOUT` status, the key schema, and the liveness/performance fixes above. |

Any change to `protocol/lua`, the key schema, a script return contract, or grant
semantics bumps `PROTOCOL_VERSION`.

## Upgrading a live namespace from protocol 2 to 3

Protocol 3 changes only how the two counters advance and expire; the key schema is
the same and protocol-2 scripts keep working on protocol-3 counters (an `INCR` on a
13-digit value, keeping its TTL). So the upgrade needs no quiesce for locking
itself:

1. **`DEL rwlock:__module__`** as the protocol-3 clients start rolling out, so the
   first one to connect writes the v3 marker. (A protocol-2 client that connects for
   the first time after the delete writes the v2 marker back and blocks v3 clients
   with `IncompatibleServerLogic` — delete it again; v3 clients retry the handshake.)
2. **Roll out** protocol-3 clients everywhere. Existing persistent counters move onto
   the clock (and gain a TTL) the next time their resource is locked.
3. **Optionally clean up** counters of resources that will never be locked again:
   delete `rwlock:{*}:fence` / `rwlock:{*}:seq` keys that have no TTL, only for
   resources with no `:writer`, no live reader and an empty queue.

If an external system enforces fencing tokens, quiesce protocol-2 clients first (as
for 1 → 2): until a counter has moved onto the clock, a v2 client can be issued a
small token after a v3 client got an epoch-ms-sized one.

## Upgrading a live namespace from protocol 1 to 2

Versions must not contend on the same resource namespace, and the module marker
(`rwlock:__module__`) written by v1 will make v2 clients refuse to start against that
Redis. The marker cannot distinguish "old clients still active" from "stale marker",
so the migration is operational:

1. **Quiesce**: stop (or drain) every client that speaks protocol 1. In-flight leases
   simply expire.
2. **Clean the namespace**: `DEL rwlock:__module__`, and optionally delete stale
   per-resource keys (`rwlock:{*}` — at minimum any leftover `:queue` keys, which v2
   never reads). Keep `:fence` keys if any external system still enforces those
   fencing tokens; the counter's monotonicity is preserved either way since v2 uses
   the same key.
3. **Deploy** v2 clients everywhere. The first client to connect re-installs the
   module and writes the v2 marker.

`allowIncompatibleProtocol` is an escape hatch for reading/debugging — it is **not** a
migration tool; mixed-version contention has undefined fairness and liveness.

## Client ⇄ protocol

| Client | Package | Speaks |
|---|---|---|
| Node.js | [`redis-rwlock`](https://www.npmjs.com/package/redis-rwlock) ≥ 0.4.0 (`clients/node`) | PROTOCOL_VERSION 3 |
| Node.js | `redis-rwlock` 0.3.x | PROTOCOL_VERSION 2 |
| Node.js | `redis-rwlock` 0.1.x – 0.2.x | PROTOCOL_VERSION 1 |
| Go | `github.com/mmdalix/redis-rwlock/clients/go` ≥ v0.4.0 | PROTOCOL_VERSION 3 |
| Go | `github.com/mmdalix/redis-rwlock/clients/go` v0.3.x | PROTOCOL_VERSION 2 |
| Go | `github.com/mmdalix/redis-rwlock/clients/go` v0.1.x | PROTOCOL_VERSION 1 |

Each client publishes on its own SemVer; a **client-only** change (language bug fix /
ergonomics) bumps just that client, while a **protocol** change bumps `PROTOCOL_VERSION`
and requires a coordinated release of every client.

## Redis

Works against standalone, Sentinel, and Cluster Redis (the `{resource}` hash tag keeps a
resource's keys on one slot). Redis Functions are used when `FUNCTION LOAD` is available,
falling back transparently to `EVALSHA`. Requires Redis ≥ 7 for the FUNCTION path; the
`EVALSHA` path works on older servers (≥ 5, which replicate script effects). Live
multi-node Cluster *client* integration (per-node FUNCTION LOAD, per-node blocking
pools) is in progress.

**Eviction:** the Redis holding rwlock keys must run `maxmemory-policy noeviction`
(SPEC §19.1) — evicting the `writer`/`readers` keys breaks mutual exclusion and
evicting `fence` can repeat a fencing token.
