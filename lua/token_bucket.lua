-- Token Bucket Rate Limiter
-- KEYS[1]=key
-- ARGV[1]=now_ms
-- ARGV[2]=window_ms      -- window duration for 'limit' tokens (i.e., refill rate = limit/window_ms tokens per ms)
-- ARGV[3]=limit          -- tokens per window
-- ARGV[4]=burst          -- bucket capacity (max tokens)
-- Stores: HSET key tokens, last

local key      = KEYS[1]
local now      = tonumber(ARGV[1])
local window   = tonumber(ARGV[2])
local limit    = tonumber(ARGV[3])
local burst    = tonumber(ARGV[4])

local rate_per_ms = limit / window

local state = redis.call('HMGET', key, 'tokens', 'last')
local tokens = tonumber(state[1])
local last   = tonumber(state[2])

if tokens == nil then
  tokens = burst
  last   = now
else
  if now > last then
    local delta = now - last
    local refill = delta * rate_per_ms
    tokens = math.min(burst, tokens + refill)
    last = now
  end
end

local allowed = 0
local remaining = math.floor(tokens)

if tokens >= 1 then
  tokens = tokens - 1
  allowed = 1
end

redis.call('HMSET', key, 'tokens', tokens, 'last', last)
-- Expire after ~burst/limit windows of inactivity (or just one window)
redis.call('PEXPIRE', key, math.max(window, 2 * window))

if allowed == 1 then
  remaining = math.floor(tokens)
  return {1, remaining, 0}
else
  -- time until we have 1 full token
  local need = 1 - tokens
  local reset_ms = math.ceil(need / rate_per_ms)
  return {0, 0, reset_ms}
end
