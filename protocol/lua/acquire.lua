-- acquire.lua — try an immediate grant; otherwise enqueue and return a mailbox.
--
-- KEYS[1] = prefix
-- ARGV    = mode, lease_ms, wait_ms, request_id, owner_id, fairness,
--           max_reader_batch, notify_key_ttl_ms, request_key_ttl_grace_ms
--
-- Returns:
--   { "GRANTED", token, fencing, lease_until_ms, mode }
--   { "QUEUED",  request_id, notify_key, wait_deadline_ms, next_wake_ms }
--   { "TIMEOUT" }   -- not grantable and wait_ms == 0 (try-lock): nothing enqueued
-- next_wake_ms is the soonest absolute time the waiter should self-wake (-1 if none).
--
-- Ends with a grant pass (lib.lua invariant): a new arrival may make previously
-- queued waiters grantable (e.g. batch-cap leftovers once readers hold, or a queue
-- head unblocked by this call's prune), and they are handed off here, atomically,
-- rather than parking until an unrelated event.

local prefix     = KEYS[1]
local k          = keys_for(prefix)
local mode       = ARGV[1]
local lease_ms   = tonumber(ARGV[2])
local wait_ms    = tonumber(ARGV[3])
local request_id = ARGV[4]
local owner_id   = ARGV[5]
local fairness   = ARGV[6]
local max_rb     = tonumber(ARGV[7])
local notify_ttl = tonumber(ARGV[8])
local req_grace  = tonumber(ARGV[9])

-- Validate before any write: a non-conforming client must not be able to enqueue an
-- ungrantable request (which would wedge the queue head) or abort mid-script.
if mode ~= 'read' and mode ~= 'write' then
  return redis.error_reply('rwlock: mode must be "read" or "write"')
end
if fairness ~= 'write_preferring' and fairness ~= 'fifo' and fairness ~= 'read_preferring' then
  return redis.error_reply('rwlock: fairness must be write_preferring | fifo | read_preferring')
end
if is_blank(request_id) then
  return redis.error_reply('rwlock: request_id is required')
end
if lease_ms == nil or wait_ms == nil or max_rb == nil or notify_ttl == nil or req_grace == nil then
  return redis.error_reply('rwlock: lease_ms, wait_ms, max_reader_batch, notify_key_ttl_ms and request_key_ttl_grace_ms must be numbers')
end
lease_ms = clamp(lease_ms, 1, MAX_LEASE_MS)
wait_ms  = clamp(wait_ms, 0, MAX_WAIT_MS)
max_rb   = clamp(max_rb, 1, MAX_READER_BATCH)

local now = now_ms()
sweep(k, now)
prune_queue(k, prefix, now)
local has_writer = writer_held(k)
local readers = reader_count(k)
local queued_writers = redis.call('ZCARD', k.wqueue)
local queue_len = queued_writers + redis.call('ZCARD', k.rqueue)

local grantable = false
if mode == 'read' then
  -- read_preferring: proceed whenever no writer holds.
  -- write_preferring: proceed only if no writer is queued.
  -- fifo: proceed only if nothing is queued ahead.
  if fairness == 'read_preferring' then
    grantable = not has_writer
  elseif fairness == 'fifo' then
    grantable = (not has_writer) and queue_len == 0
  else
    grantable = (not has_writer) and queued_writers == 0
  end
else
  grantable = (not has_writer) and readers == 0 and queue_len == 0
end

if grantable then
  local fencing = redis.call('INCR', k.fence)
  local token = new_token(owner_id, request_id, fencing)
  local expire_at = now + lease_ms
  if mode == 'write' then
    redis.call('HSET', k.writer, 'token', token, 'expire_at_ms', expire_at)
    redis.call('PEXPIRE', k.writer, lease_ms)
  else
    redis.call('ZADD', k.readers, expire_at, token)
  end
  grant_pass(k, prefix, now, notify_ttl)
  return { 'GRANTED', token, fencing, expire_at, mode }
end

if wait_ms <= 0 then
  return { 'TIMEOUT' }                 -- try-lock fast path: no enqueue, no cleanup round
end

-- enqueue
local seq = redis.call('INCR', k.seq)
local rk = req_key(prefix, request_id)
local wait_deadline = now + wait_ms
redis.call('HSET', rk,
  'mode', mode,
  'owner_id', owner_id,
  'lease_ms', lease_ms,
  'wait_deadline_ms', wait_deadline,
  'notify_key', notify_key(prefix, request_id),
  'granted_token', '',
  'created_at_ms', now,
  'fairness', fairness,
  'max_reader_batch', max_rb)
redis.call('PEXPIRE', rk, wait_ms + req_grace)
redis.call('ZADD', mode == 'write' and k.wqueue or k.rqueue, seq, request_id)
redis.call('ZADD', k.deadlines, wait_deadline, request_id)

-- The pass may grant earlier stranded waiters — or this very request (the grant then
-- sits in our mailbox and the client's first BLPOP returns immediately).
grant_pass(k, prefix, now, notify_ttl)

return { 'QUEUED', request_id, notify_key(prefix, request_id), wait_deadline, next_wake(k, now) }
