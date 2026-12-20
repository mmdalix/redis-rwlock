-- lib.lua — shared helpers for all redis-rwlock scripts (PROTOCOL_VERSION 3).
--
-- This file is prepended to each script for the EVALSHA path and wrapped into the
-- Redis FUNCTION library; either way it is the single source of truth.
--
-- DESIGN: state is DERIVED from source-of-truth structures, never cached — and the
-- structures are INDEXED for the questions the scripts ask, so no script ever scans
-- the whole queue.
--   * readers   : ZSET  member=reader token, score=expire_at_ms
--   * writer    : HASH  { token, expire_at_ms }  (the single writer; PEXPIRE'd to the
--                 lease so a crashed writer fires a native keyspace `expired` event)
--   * rqueue    : ZSET  member=request_id, score=seq  (queued READ requests, FIFO)
--   * wqueue    : ZSET  member=request_id, score=seq  (queued WRITE requests, FIFO)
--   * deadlines : ZSET  member=request_id, score=wait_deadline_ms  (every queued
--                 request; pruning timed-out waiters is O(expired), not O(queue),
--                 and `queued_writers` is just ZCARD wqueue after pruning)
--   * req:{id}  : HASH  one per waiting request (see SPEC §4.5)            (+ TTL)
--   * notify:{id}: LIST  the waiter's private BLPOP mailbox               (+ TTL)
--   * seq, fence : STRING counters, never below server ms and expiring once idle
--                  (next_counter below) — an idle resource leaves no keys behind
-- Overall FIFO order is the seq order merged across rqueue/wqueue (the head is the
-- lower head seq of the two). Every path that enqueues writes both the queue entry
-- and the deadlines entry in the same atomic script, so the index cannot drift.
--
-- INVARIANT: every mutating script ends with a grant pass (grant_pass /
-- grant_from_queue) — any state change that can free capacity or add an eligible
-- waiter is followed, atomically, by the hand-off decision. This is what makes
-- "capacity free + eligible waiter parked" an unrepresentable end state.
--
-- Conventions:
--   * KEYS[1] is the per-resource prefix "rwlock:{<resource>}" (carries the cluster
--     hash tag); every key is derived from it, so a call touches one slot only.
--   * Time is always read from the Redis server via TIME (never passed by clients).
--   * ARGV is validated up front, before any write — a malformed call errors out
--     cleanly instead of enqueueing garbage or dying mid-script with partial effects.

-- Protocol-enforced limits (the brain owns policy, not the client) — SPEC §19.
local MAX_LEASE_MS = 300000
local MAX_WAIT_MS = 60000
local MAX_READER_BATCH = 10000

-- How long a resource's seq/fence counters outlive its last use once the server clock
-- has passed their value (SPEC §4.7). Guards only against the clock stepping back
-- while a resource is idle; ordering never depends on the key itself surviving.
local COUNTER_IDLE_TTL_MS = 3600000

local function now_ms()
  local t = redis.call('TIME')                       -- { seconds, microseconds }
  return tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
end

local function keys_for(prefix)
  return {
    readers   = prefix .. ':readers',
    writer    = prefix .. ':writer',
    rqueue    = prefix .. ':rqueue',
    wqueue    = prefix .. ':wqueue',
    deadlines = prefix .. ':deadlines',
    seq       = prefix .. ':seq',
    fence     = prefix .. ':fence',
  }
end

-- Next value of a per-resource counter (fence, seq): max(previous + 1, now). While the
-- key lives it counts on from its last value, so a clock that steps back cannot
-- reorder it; it expires COUNTER_IDLE_TTL_MS after the clock has passed its value, and
-- from then on the clock alone is above every value it ever issued. Strictly
-- increasing forever, yet a resource that goes idle leaves no counter keys behind
-- (SPEC §4.7). Values are epoch ms (13 digits), exact in Lua numbers and in the
-- %.14g formatting Lua uses for tokens and cjson payloads.
local function next_counter(key, now)
  local v = redis.call('INCR', key)
  if v < now then
    v = now
    redis.call('SET', key, v)
  end
  redis.call('PEXPIRE', key, v - now + COUNTER_IDLE_TTL_MS)
  return v
end

local function req_key(prefix, id)    return prefix .. ':req:' .. id end
local function notify_key(prefix, id) return prefix .. ':notify:' .. id end

local function is_blank(v)
  return v == nil or v == false or v == ''
end

local function clamp(v, lo, hi)
  if v < lo then return lo end
  if v > hi then return hi end
  return v
end

-- Evict expired readers, and clear the writer if its lease has lapsed. After sweep,
-- ZCARD readers and EXISTS writer are exact. (The writer key is also PEXPIRE'd, so an
-- idle crashed writer self-deletes and fires a keyspace event; this is the backstop.)
local function sweep(k, now)
  redis.call('ZREMRANGEBYSCORE', k.readers, 0, now)
  if redis.call('EXISTS', k.writer) == 1 then
    local exp = tonumber(redis.call('HGET', k.writer, 'expire_at_ms'))
    if exp == nil or exp <= now then redis.call('DEL', k.writer) end
  end
end

-- True iff a live writer currently holds. Call after sweep.
local function writer_held(k)
  return redis.call('EXISTS', k.writer) == 1
end

-- Number of live readers. Call after sweep.
local function reader_count(k)
  return redis.call('ZCARD', k.readers)
end

-- Remove every trace of a queued request (both mode queues + the deadline index).
local function drop_request(k, id)
  redis.call('ZREM', k.rqueue, id)
  redis.call('ZREM', k.wqueue, id)
  redis.call('ZREM', k.deadlines, id)
end

-- Drop timed-out-but-ungranted requests, driven by the deadlines index — cost is
-- O(expired), never O(queue). (Granted requests leave the index at grant time; a
-- request whose req hash is gone is dropped here too once its deadline passes, and
-- is otherwise caught lazily by queue_head the moment it surfaces as a head.)
local function prune_queue(k, prefix, now)
  local due = redis.call('ZRANGEBYSCORE', k.deadlines, 0, now)
  for _, id in ipairs(due) do
    local rk = req_key(prefix, id)
    if is_blank(redis.call('HGET', rk, 'granted_token')) then
      drop_request(k, id)
      redis.call('DEL', rk)                        -- timed out, not granted (or orphan)
    else
      redis.call('ZREM', k.deadlines, id)          -- granted; deadline is moot
    end
  end
end

-- Head (id, seq) of one mode queue, dropping orphans on sight: an entry whose req
-- hash has vanished (external deletion / eviction) can never be granted and must not
-- wedge the queue, so it is removed and the next entry considered.
local function queue_head(k, prefix, qkey)
  while true do
    local h = redis.call('ZRANGE', qkey, 0, 0, 'WITHSCORES')
    if #h == 0 then return nil, nil end
    if redis.call('EXISTS', req_key(prefix, h[1])) == 1 then
      return h[1], tonumber(h[2])
    end
    drop_request(k, h[1])
  end
end

-- The soonest absolute ms time at which something interesting could happen for a
-- waiter: a reader/writer lease boundary, or the soonest wait deadline anywhere in
-- the queue (the deadlines index makes "anywhere" as cheap as "head").
-- Returned to waiters as their self-wake target (-1 if nothing).
local function next_wake(k, now)
  local best = -1
  local r = redis.call('ZRANGE', k.readers, 0, 0, 'WITHSCORES')
  if #r >= 2 then best = tonumber(r[2]) end
  if redis.call('EXISTS', k.writer) == 1 then
    local we = tonumber(redis.call('HGET', k.writer, 'expire_at_ms'))
    if we and (best == -1 or we < best) then best = we end
  end
  local d = redis.call('ZRANGE', k.deadlines, 0, 0, 'WITHSCORES')
  if #d >= 2 then
    local wd = tonumber(d[2])
    if wd and (best == -1 or wd < best) then best = wd end
  end
  return best
end

-- Push a grant into a waiter's mailbox. The mailbox TTL is at least the grant's lease,
-- so a granted-but-undrained mailbox never expires before the holder it created.
local function push_grant(prefix, req_id, token, fencing, expire_at, mode, notify_ttl, now)
  local payload = cjson.encode({
    status = 'GRANTED', token = token, fencing = fencing,
    lease_until_ms = expire_at, mode = mode,
  })
  local nk = notify_key(prefix, req_id)
  redis.call('LPUSH', nk, payload)
  local ttl = expire_at - now
  if ttl < notify_ttl then ttl = notify_ttl end
  redis.call('PEXPIRE', nk, ttl)
end

local function new_token(owner_id, req_id, fencing)
  return owner_id .. ':' .. req_id .. ':' .. fencing
end

-- Grant the writer at request `req_id` (its req hash exists). Sets the writer key
-- (PEXPIRE'd to the lease), records granted_token, pushes the grant, dequeues.
local function grant_writer(k, prefix, req_id, now, notify_ttl)
  local rk = req_key(prefix, req_id)
  local owner_id = redis.call('HGET', rk, 'owner_id')
  if is_blank(owner_id) then owner_id = '' end
  local lease_ms = tonumber(redis.call('HGET', rk, 'lease_ms')) or 1
  local fencing = next_counter(k.fence, now)
  local token = new_token(owner_id, req_id, fencing)
  local expire_at = now + lease_ms
  redis.call('HSET', k.writer, 'token', token, 'expire_at_ms', expire_at)
  redis.call('PEXPIRE', k.writer, lease_ms)
  redis.call('HSET', rk, 'granted_token', token)
  push_grant(prefix, req_id, token, fencing, expire_at, 'write', notify_ttl, now)
  drop_request(k, req_id)
  return token
end

-- Grant a single queued reader (its req hash exists).
local function grant_reader(k, prefix, id, now, notify_ttl)
  local rk = req_key(prefix, id)
  local owner_id = redis.call('HGET', rk, 'owner_id')
  if is_blank(owner_id) then owner_id = '' end
  local lease_ms = tonumber(redis.call('HGET', rk, 'lease_ms')) or 1
  local fencing = next_counter(k.fence, now)
  local token = new_token(owner_id, id, fencing)
  local expire_at = now + lease_ms
  redis.call('ZADD', k.readers, expire_at, token)
  redis.call('HSET', rk, 'granted_token', token)
  push_grant(prefix, id, token, fencing, expire_at, 'read', notify_ttl, now)
  drop_request(k, id)
end

-- Grant queued readers that sit ahead of the first queued writer (all of rqueue if
-- none), stopping after the current head reader's max_reader_batch grants
-- (write_preferring / fifo). Cost is proportional to grants made, not queue length.
local function grant_contiguous_readers(k, prefix, now, notify_ttl)
  local _, wseq = queue_head(k, prefix, k.wqueue)
  local count = 0
  while true do
    local id, seq = queue_head(k, prefix, k.rqueue)
    if id == nil then break end
    if wseq and seq > wseq then break end
    local mrb = tonumber(redis.call('HGET', req_key(prefix, id), 'max_reader_batch')) or 1000
    if count >= mrb then break end
    grant_reader(k, prefix, id, now, notify_ttl)
    count = count + 1
  end
  return count
end

-- Grant every queued reader in FIFO order regardless of queued writers, up to the
-- batch cap (read_preferring). Writers live in their own queue, so "skipping" them
-- costs nothing.
local function grant_readers_anywhere(k, prefix, now, notify_ttl)
  local count = 0
  while true do
    local id = queue_head(k, prefix, k.rqueue)
    if id == nil then break end
    local mrb = tonumber(redis.call('HGET', req_key(prefix, id), 'max_reader_batch')) or 1000
    if count >= mrb then break end
    grant_reader(k, prefix, id, now, notify_ttl)
    count = count + 1
  end
  return count
end

-- The heart of the system: decide who, if anyone, is woken next. Governing policy is
-- the head request's `fairness` (expected uniform per resource). Callers must have
-- swept and pruned already (grant_from_queue below does both).
local function grant_pass(k, prefix, now, notify_ttl)
  if writer_held(k) then return 0 end

  local rid, rseq = queue_head(k, prefix, k.rqueue)
  local wid, wseq = queue_head(k, prefix, k.wqueue)
  if rid == nil and wid == nil then return 0 end
  local head_id = rid
  if wid and (rid == nil or wseq < rseq) then head_id = wid end
  local fairness = redis.call('HGET', req_key(prefix, head_id), 'fairness')
  if is_blank(fairness) then fairness = 'write_preferring' end

  if reader_count(k) > 0 then
    if fairness == 'read_preferring' then
      return grant_readers_anywhere(k, prefix, now, notify_ttl)
    end
    return grant_contiguous_readers(k, prefix, now, notify_ttl)
  end

  if fairness == 'read_preferring' then
    local g = grant_readers_anywhere(k, prefix, now, notify_ttl)
    if g > 0 then return g end
    if wid then grant_writer(k, prefix, wid, now, notify_ttl); return 1 end
    return 0
  end

  if wid and head_id == wid then
    grant_writer(k, prefix, wid, now, notify_ttl); return 1
  end
  return grant_contiguous_readers(k, prefix, now, notify_ttl)
end

local function grant_from_queue(k, prefix, now, notify_ttl)
  sweep(k, now)
  prune_queue(k, prefix, now)
  return grant_pass(k, prefix, now, notify_ttl)
end
