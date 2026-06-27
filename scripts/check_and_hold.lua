-- check_and_hold.lua
--
-- Atomically checks whether a key is already held or settled, and if not,
-- acquires the hold with a TTL.
--
-- WHY LUA AND NOT MULTI/EXEC:
-- Redis MULTI/EXEC is a transaction in the sense that commands are queued and
-- executed without interleaving, but it does NOT support conditional logic:
-- you cannot check a value inside the transaction and branch on the result,
-- because the WATCH/MULTI/EXEC pattern only tells you whether keys changed
-- since WATCH (optimistic locking), not what their actual values are.
-- More critically: if any command inside EXEC fails (e.g. wrong type), EXEC
-- still returns — it partially commits. A Lua script, by contrast, is
-- executed atomically by Redis's single-threaded interpreter: no other
-- command can interleave between any two lines, and if the script errors,
-- nothing is applied. This gives us both conditional logic AND atomicity.
--
-- KEYS[1] = the hold key      (e.g. "lease:{resource_id}:hold")
-- ARGV[1] = ttl in seconds
-- ARGV[2] = holder identity   (caller ID, for cancel safety)
--
-- Returns:
--   "acquired"  — hold was free, you now own it
--   "held"      — someone else currently holds it (or you, same holder)
--   "settled"   — already completed, do not retry

local hold_key    = KEYS[1]
local settled_key = KEYS[1] .. ":settled"
local ttl         = tonumber(ARGV[1])
local holder_id   = ARGV[2]

-- Check if already settled (durable outcome exists in Redis cache).
-- The Postgres record is ground truth; this is a fast path to skip Redis work.
local settled = redis.call("EXISTS", settled_key)
if settled == 1 then
    return "settled"
end

-- Check if currently held.
local current_holder = redis.call("GET", hold_key)
if current_holder ~= false then
    -- Already held — could be by us (retry) or another caller.
    -- Either way: caller should wait and poll GetStatus.
    return "held"
end

-- Key is free. Acquire the hold atomically.
-- SET NX EX: set only if Not eXists, with EXpiry in seconds.
-- This is safe because we're already inside a Lua script (no other command
-- can run between the GET above and this SET), but we use SET NX anyway
-- as a defensive habit — belt and suspenders.
redis.call("SET", hold_key, holder_id, "EX", ttl, "NX")
return "acquired"
