-- Liberação de lease condicionada à identidade do proprietário.
--
-- KEYS:
--   1: lease
--
-- ARGV:
--   1: expected_run_id
--   2: token
--   3: sequence (0 para lease individual)

local INVALID_ARGUMENT = -6
local INCONSISTENT_STATE = -5
local STALE_GENERATION = -4
local LEASE_LOST = -3

local NOT_FOUND = 0
local RELEASED = 1

local MAX_SEQUENCE = 9007199254740990


if #KEYS ~= 1 or #ARGV ~= 3 or KEYS[1] == "" then
    return INVALID_ARGUMENT
end


local expected_run_id = ARGV[1]
local token = ARGV[2]
local sequence_text = ARGV[3]


if #expected_run_id ~= 40
    or not string.match(expected_run_id, "^[0-9a-f]+$")
then
    return INVALID_ARGUMENT
end


if #token ~= 36
    or not string.match(
        token,
        "^%x%x%x%x%x%x%x%x%-%x%x%x%x%-%x%x%x%x%-%x%x%x%x%-%x%x%x%x%x%x%x%x%x%x%x%x$"
    )
then
    return INVALID_ARGUMENT
end


if not string.match(sequence_text, "^%d+$") then
    return INVALID_ARGUMENT
end

if #sequence_text > 1
    and string.sub(sequence_text, 1, 1) == "0"
then
    return INVALID_ARGUMENT
end


local sequence = tonumber(sequence_text)

if not sequence
    or sequence < 0
    or sequence > MAX_SEQUENCE
    or sequence ~= math.floor(sequence)
then
    return INVALID_ARGUMENT
end


local run_id = string.match(
    redis.call("INFO", "server"),
    "run_id:([0-9a-f]+)"
)

if not run_id or run_id ~= expected_run_id then
    return STALE_GENERATION
end


local lease_type = redis.call("TYPE", KEYS[1]).ok

if lease_type == "none" then
    return NOT_FOUND
end

if lease_type ~= "string" then
    return INCONSISTENT_STATE
end


local expected_value = run_id .. ":" .. token

if sequence > 0 then
    expected_value =
        expected_value .. ":" .. sequence_text
end


local stored_value = redis.call("GET", KEYS[1])

if stored_value ~= expected_value then
    return LEASE_LOST
end


redis.call("DEL", KEYS[1])

return RELEASED
