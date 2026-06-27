-- mark_settled.lua
--
-- Called AFTER Postgres write succeeds. Marks the key as settled in Redis
-- (fast-path cache) and releases the hold key.
--
-- WHY THIS IS CALLED AFTER POSTGRES, NOT BEFORE:
-- See the Go code comment in lease/service.go at the Settle() call site.
-- Short version: if we marked Redis settled first and then Postgres failed,
-- we'd have no durable record but Redis would tell future callers "already done."
-- The reverse — Postgres written, Redis update fails — is safely recoverable:
-- on next GetStatus, we can read from Postgres and repair Redis.
--
-- KEYS[1] = the hold key
-- ARGV[1] = holder identity (safety check: only settle if you still hold it)
-- ARGV[2] = result JSON string (stored in settled key for GetStatus fast path)
-- ARGV[3] = settled key TTL in seconds (how long to cache the settled marker)
--
-- Returns:
--   "settled"       — successfully marked
--   "not_holder"    — hold exists but belongs to someone else
--   "not_held"      — hold has already expired; Postgres is ground truth

local hold_key    = KEYS[1]
local settled_key = KEYS[1] .. ":settled"
local holder_id   = ARGV[1]
local result      = ARGV[2]
local settled_ttl = tonumber(ARGV[3])

local current_holder = redis.call("GET", hold_key)

-- Allow settling even if hold has expired — Postgres already has the record.
-- This handles the case where the operation took longer than the TTL.
-- The Postgres record is the source of truth; we're just priming the cache.
if current_holder ~= false and current_holder ~= holder_id then
    return "not_holder"
end

-- Write the settled marker with a long TTL (cache for read efficiency).
redis.call("SET", settled_key, result, "EX", settled_ttl)

-- Release the hold key — it's no longer needed.
redis.call("DEL", hold_key)

return "settled"
