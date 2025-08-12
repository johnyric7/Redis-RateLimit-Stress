-- Sliding Window Rate Limiter (ZSET)
-- KEYS[1]=key  ARGV[1]=now_ms  ARGV[2]=window_ms  ARGV[3]=limit
-- Returns: {allowed(1/0), remaining, reset_ms}

local key     = KEYS[1]
local now     = tonumber(ARGV[1])
local window  = tonumber(ARGV[2])
local limit   = tonumber(ARGV[3])
local start   = now - window

-- Trim old
redis.call('ZREMRANGEBYSCORE', key, 0, start)

-- Current count
local count = redis.call('ZCARD', key)

if count < limit then
  redis.call('ZADD', key, now, now)   -- member=score=timestamp
  redis.call('PEXPIRE', key, window)  -- cleanup idle keys
  local remaining = limit - (count + 1)
  return {1, remaining, 0}
else
  -- Oldest request's expiry is the reset
  local oldest = redis.call('ZRANGE', key, 0, 0, 'WITHSCORES')
  local oldestScore = tonumber(oldest[2]) or now
  local reset_ms = math.max(0, window - (now - oldestScore))
  return {0, 0, reset_ms}
end
