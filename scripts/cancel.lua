-- cancel.lua
--
-- Atomically cancels a hold, but ONLY if the caller is the current holder.
-- This prevents a race where:
--   - Client A holds, A's TTL expires, B acquires hold, A then sends Cancel
--     and accidentally cancels B's hold.
--
-- KEYS[1] = the hold key
-- ARGV[1] = holder identity (must match what was passed to check_and_hold)
--
-- Returns:
--   "cancelled"     — hold was yours, now released
--   "not_holder"    — hold exists but belongs to someone else; do not cancel
--   "not_held"      — hold key doesn't exist (already expired or never held)
--   "already_settled" — operation already settled; cancel is a no-op

local hold_key    = KEYS[1]
local settled_key = KEYS[1] .. ":settled"
local holder_id   = ARGV[1]

-- If already settled, cancel is meaningless — don't delete the settled marker.
local settled = redis.call("EXISTS", settled_key)
if settled == 1 then
    return "already_settled"
end

local current_holder = redis.call("GET", hold_key)
if current_holder == false then
    return "not_held"
end

if current_holder ~= holder_id then
    -- CRITICAL: do not cancel another holder's lease.
    -- This is the race described in the blueprint §4.4:
    -- "Cancel racing a Settle that's already in flight."
    -- If caller A's cancel arrives after B has acquired the same key,
    -- we must not stomp B's hold.
    return "not_holder"
end

redis.call("DEL", hold_key)
return "cancelled"
