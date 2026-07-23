-- inspect.lua — read-only debug snapshot (SPEC §18). Registered as a no-writes
-- function; performs NO writes, computing liveness directly so the report is accurate
-- even with a pending sweep. O(queued_writers), never O(queue): queue stats come from
-- the deadlines index and the mode-split queues.
--
-- KEYS[1] = prefix
-- Returns (positional): mode("none"|"read"|"write"), readerCount, writerActive(0|1),
--   queueLength, queuedWriters, oldestWaitMs(-1 if none), nextExpiryMs(-1 if none)

local prefix = KEYS[1]
local k = keys_for(prefix)

local now = now_ms()

-- live writer?
local writer_active = 0
local next_expiry = -1
if redis.call('EXISTS', k.writer) == 1 then
  local we = tonumber(redis.call('HGET', k.writer, 'expire_at_ms'))
  if we and we > now then
    writer_active = 1
    next_expiry = we
  end
end

-- live readers (score > now), without evicting
local readers = tonumber(redis.call('ZCOUNT', k.readers, '(' .. now, '+inf')) or 0
if readers > 0 then
  local r = redis.call('ZRANGEBYSCORE', k.readers, '(' .. now, '+inf', 'WITHSCORES', 'LIMIT', 0, 1)
  if #r >= 2 then
    local rs = tonumber(r[2])
    if next_expiry == -1 or rs < next_expiry then next_expiry = rs end
  end
end

-- queue stats, from the indexes (no req-hash scan)
local queue_length = tonumber(redis.call('ZCOUNT', k.deadlines, '(' .. now, '+inf')) or 0
local queued_writers = 0
for _, id in ipairs(redis.call('ZRANGE', k.wqueue, 0, -1)) do
  local wd = tonumber(redis.call('ZSCORE', k.deadlines, id))
  if wd and wd > now then queued_writers = queued_writers + 1 end
end

-- oldest waiter = the overall head (lowest seq across both mode queues)
local oldest_wait = -1
local rh = redis.call('ZRANGE', k.rqueue, 0, 0, 'WITHSCORES')
local wh = redis.call('ZRANGE', k.wqueue, 0, 0, 'WITHSCORES')
local head_id = nil
local head_seq = nil
if #rh >= 2 then head_id = rh[1]; head_seq = tonumber(rh[2]) end
if #wh >= 2 and (head_seq == nil or tonumber(wh[2]) < head_seq) then head_id = wh[1] end
if head_id then
  local ca = tonumber(redis.call('HGET', req_key(prefix, head_id), 'created_at_ms'))
  if ca then oldest_wait = now - ca end
end

local mode = 'none'
if writer_active == 1 then mode = 'write' elseif readers > 0 then mode = 'read' end

local next_expiry_ms = -1
if next_expiry ~= -1 then next_expiry_ms = next_expiry - now end

return { mode, readers, writer_active, queue_length, queued_writers, oldest_wait, next_expiry_ms }
