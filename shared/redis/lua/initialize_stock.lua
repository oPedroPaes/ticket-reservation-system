-- Inicialização atômica do estoque de um novo evento
--
-- KEYS:
--   1: available
--   2: metadata
--   3: holds
--   4: rebuilding
--   5: reconciling
--
-- ARGV:
--   1: capacity
--   2: generation
--   3: expected_run_id

local INVALID_ARGUMENT = -6
local INCONSISTENT_STATE = -5
local STALE_GENERATION = -4
local STOCK_RECONCILING = -2

local INITIALIZED = 1
local ALREADY_INITIALIZED = 2

local MAX_CAPACITY = 2147483647


local function key_type(key)
    return redis.call("TYPE", key).ok
end


local function parse_integer(value, minimum, maximum)
    if not value or not string.match(value, "^%d+$") then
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
    if not value or #value ~= 36 then
        return false
    end

    return string.match(
        value,
        "^%x%x%x%x%x%x%x%x%-%x%x%x%x%-%x%x%x%x%-%x%x%x%x%-%x%x%x%x%x%x%x%x%x%x%x%x$"
    ) ~= nil
end


local function current_run_id()
    local info = redis.call("INFO", "server")

    return string.match(
        info,
        "run_id:([0-9a-f]+)"
    )
end


if #KEYS ~= 5 or #ARGV ~= 3 then
    return INVALID_ARGUMENT
end


local available_key = KEYS[1]
local metadata_key = KEYS[2]
local holds_key = KEYS[3]
local rebuilding_key = KEYS[4]
local reconciling_key = KEYS[5]

local capacity = parse_integer(
    ARGV[1],
    1,
    MAX_CAPACITY
)

local generation = ARGV[2]
local expected_run_id = ARGV[3]


if not capacity or not valid_uuid(generation) then
    return INVALID_ARGUMENT
end

if #expected_run_id ~= 40
    or not string.match(
        expected_run_id,
        "^[0-9a-f]+$"
    )
then
    return INVALID_ARGUMENT
end


local run_id = current_run_id()

if not run_id or run_id ~= expected_run_id then
    return STALE_GENERATION
end


if redis.call("EXISTS", rebuilding_key) == 1
    or redis.call("EXISTS", reconciling_key) == 1
then
    return STOCK_RECONCILING
end


local available_type = key_type(available_key)
local metadata_type = key_type(metadata_key)
local holds_type = key_type(holds_key)


if available_type ~= "none"
    and available_type ~= "string"
then
    return INCONSISTENT_STATE
end

if metadata_type ~= "none"
    and metadata_type ~= "hash"
then
    return INCONSISTENT_STATE
end

if holds_type ~= "none"
    and holds_type ~= "zset"
then
    return INCONSISTENT_STATE
end


-- Não sobrescrever um estoque existente.

if available_type == "string" then

    if metadata_type ~= "hash" then
        return STOCK_RECONCILING
    end

    local available = parse_integer(
        redis.call("GET", available_key),
        0,
        capacity
    )

    if not available then
        return INCONSISTENT_STATE
    end

    local stored_run_id = redis.call(
        "HGET",
        metadata_key,
        "run_id"
    )

    local stored_generation = redis.call(
        "HGET",
        metadata_key,
        "generation"
    )

    local revision = redis.call(
        "HGET",
        metadata_key,
        "revision"
    )

    local dirty = redis.call(
        "HGET",
        metadata_key,
        "dirty"
    )

    if stored_run_id ~= run_id then
        return STOCK_RECONCILING
    end

    if not valid_uuid(stored_generation)
        or not revision
        or not string.match(revision, "^%d+$")
    then
        return INCONSISTENT_STATE
    end

    if dirty ~= "0" then
        return STOCK_RECONCILING
    end

    return ALREADY_INITIALIZED
end


-- Contador ausente com estado residual exige reconstrução.

if metadata_type ~= "none"
    or holds_type ~= "none"
then
    return STOCK_RECONCILING
end


-- Marcar o estoque como incompleto antes das mutações.

redis.call(
    "HSET",
    metadata_key,
    "run_id", run_id,
    "generation", generation,
    "revision", "0",
    "dirty", "1"
)


local initialized = redis.call(
    "SET",
    available_key,
    tostring(capacity),
    "NX"
)

if not initialized then
    return INCONSISTENT_STATE
end


redis.call(
    "HSET",
    metadata_key,
    "dirty", "0"
)


return INITIALIZED