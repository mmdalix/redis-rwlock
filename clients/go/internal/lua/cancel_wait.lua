-- cancel_wait.lua — remove a timed-out/cancelled waiter; reconcile a last-instant grant.
--
-- KEYS[1] = prefix
-- ARGV    = request_id, notify_key_ttl_ms
-- Returns:
--   { "CANCELLED" }          still queued; removed; grant pass re-run
--   { "RECLAIMED", token }   already granted at the buzzer; that holder released and handed on
--   { "GONE" }               request not found (already cleaned)
--
-- Every path ends with a full grant pass (lib.lua invariant): removing a queued
-- writer can unblock readers behind it wherever it sat, not only at the head.

local prefix = KEYS[1]
local k = keys_for(prefix)
local request_id = ARGV[1]
local notify_ttl = tonumber(ARGV[2])
if notify_ttl == nil then
  return redis.error_reply('rwlock: notify_key_ttl_ms must be a number')
end

local now = now_ms()
local rk = req_key(prefix, request_id)
if redis.call('EXISTS', rk) == 0 then
  drop_request(k, request_id)               -- drop any orphan queue entries left behind
  grant_from_queue(k, prefix, now, notify_ttl)
  return { 'GONE' }
end

local granted = redis.call('HGET', rk, 'granted_token')
if is_blank(granted) then
  drop_request(k, request_id)
  redis.call('DEL', rk)
  grant_from_queue(k, prefix, now, notify_ttl)
  return { 'CANCELLED' }
end

-- already granted at the last instant -> release that holder (writer or reader) and hand on
if redis.call('EXISTS', k.writer) == 1 and redis.call('HGET', k.writer, 'token') == granted then
  redis.call('DEL', k.writer)
elseif redis.call('ZSCORE', k.readers, granted) then
  redis.call('ZREM', k.readers, granted)
end
redis.call('DEL', rk)
grant_from_queue(k, prefix, now, notify_ttl)
return { 'RECLAIMED', granted }
