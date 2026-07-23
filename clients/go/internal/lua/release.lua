-- release.lua — free a holder, then immediately grant the next eligible waiter(s).
--
-- KEYS[1] = prefix
-- ARGV    = token, notify_key_ttl_ms
-- Returns: { "OK" } | { "NOT_HELD" }
--
-- The grant pass runs UNCONDITIONALLY (lib.lua invariant) — even on NOT_HELD: the
-- sweep above may itself have freed capacity (e.g. the caller's lease lapsed just
-- before this call evicted it), and expired readers fire no keyspace event, so this
-- is a hand-off moment that must not be skipped.

local prefix = KEYS[1]
local k = keys_for(prefix)
local token = ARGV[1]
local notify_ttl = tonumber(ARGV[2])
if notify_ttl == nil then
  return redis.error_reply('rwlock: notify_key_ttl_ms must be a number')
end

local now = now_ms()
sweep(k, now)

local freed = false
if redis.call('EXISTS', k.writer) == 1 and redis.call('HGET', k.writer, 'token') == token then
  redis.call('DEL', k.writer)
  freed = true
elseif redis.call('ZSCORE', k.readers, token) then
  redis.call('ZREM', k.readers, token)
  freed = true
end

prune_queue(k, prefix, now)
grant_pass(k, prefix, now, notify_ttl)

if not freed then
  return { 'NOT_HELD' }
end
return { 'OK' }
