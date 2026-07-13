"""
Redis-backed token bucket rate limiter.
"""

import time
import redis

r = redis.Redis(host="localhost", port=6379, db=0, decode_responses=True)

_TOKEN_BUCKET_LUA = """
local key = KEYS[1]
local capacity = tonumber(ARGV[1])
local refill_rate = tonumber(ARGV[2])
local now = tonumber(ARGV[3])
local requested = tonumber(ARGV[4])

local bucket = redis.call("HMGET", key, "tokens", "last_refill")
local tokens = tonumber(bucket[1])
local last_refill = tonumber(bucket[2])

if tokens == nil then
    tokens = capacity
    last_refill = now
end

local delta = math.max(0, now - last_refill)
local refilled = math.min(capacity, tokens + (delta * refill_rate))

local allowed = 0
local remaining = refilled

if refilled >= requested then
    allowed = 1
    remaining = refilled - requested
end

redis.call("HMSET", key, "tokens", remaining, "last_refill", now)
redis.call("EXPIRE", key, 3600)

return {allowed, remaining}
"""

_script = r.register_script(_TOKEN_BUCKET_LUA)


def check_rate_limit(key: str, capacity: int, refill_rate_per_sec: float, cost: int = 1):
    now = time.time()
    allowed, remaining = _script(keys=[key], args=[capacity, refill_rate_per_sec, now, cost])
    return bool(int(allowed)), float(remaining)


def reset_bucket(key: str):
    r.delete(key)
