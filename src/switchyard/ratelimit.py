import time

from redis.exceptions import RedisError

from switchyard.errors import RateLimited, RateLimitUnavailable
from switchyard.metrics import REDIS_ERRORS

# One script updates the team bucket and the key bucket together.
# A request that fails the key limit must not consume a team token, and two
# overlapping requests cannot both read a stale balance. Redis runs the script
# alone on the server, so the check and the decrement are one atomic step.
#
# Idle keys expire only after a full refill. A missing key is treated as a full
# bucket, which is the same state a bucket reaches if it sits unused that long.
_LUA = """
local function refill(key, capacity, rate, now)
  local data = redis.call('HMGET', key, 'tokens', 'ts')
  local tokens = tonumber(data[1])
  local ts = tonumber(data[2])
  if tokens == nil or ts == nil then
    return capacity
  end
  local elapsed = math.max(0, now - ts) / 1000.0
  return math.min(capacity, tokens + (elapsed * rate))
end

local function save(key, tokens, now, ttl)
  redis.call('HSET', key, 'tokens', string.format('%.6f', tokens), 'ts', tostring(now))
  redis.call('PEXPIRE', key, ttl)
end

local function ttl_for(capacity, rate)
  if rate <= 0 then
    return 60000
  end
  return math.ceil((capacity / rate) * 1000) + 1000
end

local team_cap = tonumber(ARGV[1])
local team_rate = tonumber(ARGV[2])
local key_cap = tonumber(ARGV[3])
local key_rate = tonumber(ARGV[4])
local now = tonumber(ARGV[5])
local requested = tonumber(ARGV[6])

local team_tokens = refill(KEYS[1], team_cap, team_rate, now)
local key_tokens = refill(KEYS[2], key_cap, key_rate, now)
local ttl = math.max(ttl_for(team_cap, team_rate), ttl_for(key_cap, key_rate))

local function deny(which, have, rate)
  local missing = requested - have
  local wait = 0
  if missing > 0 and rate > 0 then
    wait = math.ceil((missing / rate) * 1000)
  end
  save(KEYS[1], team_tokens, now, ttl)
  save(KEYS[2], key_tokens, now, ttl)
  return {0, which, wait}
end

if team_tokens < requested then
  return deny('team', team_tokens, team_rate)
end
if key_tokens < requested then
  return deny('key', key_tokens, key_rate)
end

save(KEYS[1], team_tokens - requested, now, ttl)
save(KEYS[2], key_tokens - requested, now, ttl)
return {1, '', 0}
"""


class RateLimiter:
    def __init__(self, client, *, fail_open: bool) -> None:
        self.client = client
        self.fail_open = fail_open

    async def acquire(
        self,
        *,
        team_id: int,
        team_burst: int,
        team_rps: float,
        key_id: int,
        key_burst: int,
        key_rps: float,
        now_ms: int | None = None,
    ) -> None:
        now = int(time.time() * 1000) if now_ms is None else now_ms
        try:
            result = await self.client.eval(
                _LUA,
                2,
                f"rl:team:{team_id}",
                f"rl:key:{key_id}",
                str(team_burst),
                str(team_rps),
                str(key_burst),
                str(key_rps),
                str(now),
                "1",
            )
        except RedisError:
            REDIS_ERRORS.inc()
            if self.fail_open:
                return
            raise RateLimitUnavailable() from None

        allowed = int(result[0])
        if allowed == 1:
            return
        which = result[1]
        if isinstance(which, bytes):
            which = which.decode()
        wait_ms = int(result[2])
        scope = "team" if which == "team" else "key"
        raise RateLimited(
            f"Rate limit exceeded for this {scope}. Retry after {wait_ms} ms.",
            retry_after_ms=wait_ms,
        )
