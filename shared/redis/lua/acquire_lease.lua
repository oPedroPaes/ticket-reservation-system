-- Aquisição de lease global ou individual de estoque.
--
-- KEYS:
--   1: lease desejada
--   2: sequence (cycle) ou lease concorrente (event)
--
-- ARGV:
--   1: mode
--   2: token
--   3: expected_run_id
--   4: ttl_seconds
--
-- Retorno:
--   {result_code, sequence}
--   sequence = 0 no modo event.

local INVALID_ARGUMENT = -6
local INCONSISTENT_STATE = -5
local STALE_GENERATION = -4

local BUSY = 0
local ACQUIRED = 1

local MAX_INTEGER = 2147483647
local MAX_SEQUENCE = 9007199254740990


local function parse_integer(value, minimum, maximum)
    if type(value) ~= "string"
        or not string.match(value, "^%d+$")
    then
        return nil
    end

    if #value > 1 and string.sub(value, 1, 1) == "0" then
        return nil
    end

    local number = tonumber(value)

    if not number
        or number < minimum
        or number > maximum
        or number ~= math.floor(number)
    then
        return nil
    end

    return number
end


local function valid_uuid(value)
    return type(value) == "string"
        and #value == 36
        and string.match(
            value,
            "^%x%x%x%x%x%x%x%x%-%x%x%x%x%-%x%x%x%x%-%x%x%x%x%-%x%x%x%x%x%x%x%x%x%x%x%x$"
        ) ~= nil
end


local function valid_run_id(value)
    return type(value) == "string"
        and #value == 40
        and string.match(value, "^[0-9a-f]+$") ~= nil
end


local function key_type(key)
    return redis.call("TYPE", key).ok
end


if #KEYS ~= 2 or #ARGV ~= 4 then
    return {INVALID_ARGUMENT, 0}
end

if KEYS[1] == ""
    or KEYS[2] == ""
    or KEYS[1] == KEYS[2]
then
    return {INVALID_ARGUMENT, 0}
end


local mode = ARGV[1]
local token = ARGV[2]
local expected_run_id = ARGV[3]

local ttl = parse_integer(
    ARGV[4], 1, MAX_INTEGER
)


if (mode ~= "cycle" and mode ~= "event")
    or not valid_uuid(token)
    or not valid_run_id(expected_run_id)
    or not ttl
then
    return {INVALID_ARGUMENT, 0}
end


local run_id = string.match(
    redis.call("INFO", "server"),
    "run_id:([0-9a-f]+)"
)

if not run_id or run_id ~= expected_run_id then
    return {STALE_GENERATION, 0}
end


local lease_type = key_type(KEYS[1])
local other_type = key_type(KEYS[2])

if lease_type ~= "none"
    and lease_type ~= "string"
then
    return {INCONSISTENT_STATE, 0}
end

if other_type ~= "none"
    and other_type ~= "string"
then
    return {INCONSISTENT_STATE, 0}
end


if lease_type ~= "none" then
    return {BUSY, 0}
end


if mode == "event" then

    if other_type ~= "none" then
        return {BUSY, 0}
    end

    local created = redis.call(
        "SET",
        KEYS[1],
        run_id .. ":" .. token,
        "NX",
        "EX",
        ttl
    )

    if not created then
        return {BUSY, 0}
    end

    return {ACQUIRED, 0}
end


-- Modo cycle.

local current_sequence = 0

if other_type == "string" then
    current_sequence = parse_integer(
        redis.call("GET", KEYS[2]),
        0,
        MAX_SEQUENCE - 1
    )

    if not current_sequence then
        return {INCONSISTENT_STATE, 0}
    end
end


local sequence = redis.call("INCR", KEYS[2])

local lease_value = table.concat({
    run_id,
    token,
    string.format("%.0f", sequence)
}, ":")


local created = redis.call(
    "SET",
    KEYS[1],
    lease_value,
    "NX",
    "EX",
    ttl
)

if not created then
    return {BUSY, 0}
end


return {ACQUIRED, sequence}
