-- Inspecao atomica do estado operacional de estoque.
--
-- KEYS:
--   1: available
--   2: metadata
--   3: rebuilding
--   4: reconciling
--
-- ARGV:
--   1: capacity
--
-- Retorno:
--   {result_code}
-- ou:
--   {READY, run_id, generation}

local INVALID_ARGUMENT = -6
local INCONSISTENT_STATE = -5
local STOCK_RECONCILING = -2
local STOCK_NOT_INITIALIZED = -1
local READY = 1

local MAX_CAPACITY = 2147483647
local MAX_REVISION = 9007199254740990


local function parse_integer(value, minimum, maximum)
    if type(value) ~= "string"
        or not string.match(value, "^%d+$")
    then
        return nil
    end

    if #value > 1
        and string.sub(value, 1, 1) == "0"
    then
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
            "^[0-9a-f]+%-[0-9a-f]+%-[0-9a-f]+%-[0-9a-f]+%-[0-9a-f]+$"
        ) ~= nil
        and string.sub(value, 9, 9) == "-"
        and string.sub(value, 14, 14) == "-"
        and string.sub(value, 19, 19) == "-"
        and string.sub(value, 24, 24) == "-"
end


if #KEYS ~= 4 or #ARGV ~= 1 then
    return {INVALID_ARGUMENT}
end

local seen = {}

for _, key in ipairs(KEYS) do
    if key == "" or seen[key] then
        return {INVALID_ARGUMENT}
    end

    seen[key] = true
end

local capacity = parse_integer(
    ARGV[1], 1, MAX_CAPACITY
)

if not capacity then
    return {INVALID_ARGUMENT}
end


if redis.call("EXISTS", KEYS[3]) == 1
    or redis.call("EXISTS", KEYS[4]) == 1
then
    return {STOCK_RECONCILING}
end


local available_type = redis.call(
    "TYPE", KEYS[1]
).ok

if available_type == "none" then
    return {STOCK_NOT_INITIALIZED}
end

if available_type ~= "string" then
    return {INCONSISTENT_STATE}
end


local available = parse_integer(
    redis.call("GET", KEYS[1]),
    0,
    capacity
)

if not available then
    return {INCONSISTENT_STATE}
end


local metadata_type = redis.call(
    "TYPE", KEYS[2]
).ok

if metadata_type ~= "hash" then
    return {STOCK_RECONCILING}
end


local metadata = redis.call(
    "HMGET",
    KEYS[2],
    "run_id",
    "generation",
    "revision",
    "dirty"
)

local run_id = string.match(
    redis.call("INFO", "server"),
    "run_id:([0-9a-f]+)"
)

if not run_id
    or metadata[1] ~= run_id
    or not valid_uuid(metadata[2])
    or not parse_integer(
        metadata[3], 0, MAX_REVISION - 1
    )
    or metadata[4] ~= "0"
then
    return {STOCK_RECONCILING}
end

return {
    READY,
    run_id,
    metadata[2]
}
