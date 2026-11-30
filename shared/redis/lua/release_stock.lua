-- Devolucao atomica de estoque Redis.
-- Modos: rollback e compensate.
--
-- KEYS:
--   1: available
--   2: metadata
--   3: holds
--   4: reserved
--   5: rebuilding
--   6: reconciling
--   7: released
--   8: release_pending
--
-- ARGV:
--   1: event_id
--   2: reservation_id
--   3: quantity
--   4: request_hash
--   5: operation_token
--   6: expected_generation
--   7: expected_run_id
--   8: capacity
--   9: mode
--  10: released_ttl (somente compensate)

local INVALID_ARGUMENT = -6
local INCONSISTENT_STATE = -5
local STALE_GENERATION = -4
local MARKER_CONFLICT = -3
local STOCK_RECONCILING = -2
local STOCK_NOT_INITIALIZED = -1

local NOTHING_TO_ROLLBACK = 0
local ROLLED_BACK = 1
local AUTHORIZATION_NOT_FOUND = 0
local COMPENSATED = 1
local ALREADY_COMPENSATED = 2

local MAX_CAPACITY = 2147483647
local MAX_QUANTITY = 100
local MAX_REVISION = 9007199254740990


local function key_type(key)
    return redis.call("TYPE", key).ok
end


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
    if type(value) ~= "string" or #value ~= 36 then
        return false
    end

    return string.match(
        value,
        "^%x%x%x%x%x%x%x%x%-%x%x%x%x%-%x%x%x%x%-%x%x%x%x%-%x%x%x%x%x%x%x%x%x%x%x%x$"
    ) ~= nil
end


local function valid_hex(value, length)
    return type(value) == "string"
        and #value == length
        and string.match(value, "^[0-9a-f]+$") ~= nil
end


local function current_run_id()
    local info = redis.call("INFO", "server")

    return string.match(
        info,
        "run_id:([0-9a-f]+)"
    )
end


if #KEYS ~= 8
    or (#ARGV ~= 9 and #ARGV ~= 10)
then
    return INVALID_ARGUMENT
end


local seen_keys = {}

for _, key in ipairs(KEYS) do
    if key == "" or seen_keys[key] then
        return INVALID_ARGUMENT
    end

    seen_keys[key] = true
end


local available_key = KEYS[1]
local metadata_key = KEYS[2]
local holds_key = KEYS[3]
local reserved_key = KEYS[4]
local rebuilding_key = KEYS[5]
local reconciling_key = KEYS[6]
local released_key = KEYS[7]
local release_pending_key = KEYS[8]

local event_id = ARGV[1]
local reservation_id = ARGV[2]

local quantity = parse_integer(
    ARGV[3],
    1,
    MAX_QUANTITY
)

local request_hash = ARGV[4]
local owner_token = ARGV[5]
local expected_generation = ARGV[6]
local expected_run_id = ARGV[7]

local capacity = parse_integer(
    ARGV[8],
    1,
    MAX_CAPACITY
)

local mode = ARGV[9]

local released_ttl = nil

if mode == "rollback" then
    if #ARGV ~= 9 then
        return INVALID_ARGUMENT
    end

elseif mode == "compensate" then
    if #ARGV ~= 10 then
        return INVALID_ARGUMENT
    end

    released_ttl = parse_integer(
        ARGV[10],
        1,
        MAX_CAPACITY
    )

    if not released_ttl then
        return INVALID_ARGUMENT
    end

else
    return INVALID_ARGUMENT
end


-- Validar argumentos.

if not valid_uuid(event_id)
    or not valid_uuid(reservation_id)
    or not quantity
    or not valid_hex(request_hash, 64)
    or not valid_uuid(owner_token)
    or not valid_uuid(expected_generation)
    or not valid_hex(expected_run_id, 40)
    or not capacity
then
    return INVALID_ARGUMENT
end


-- Validar a execucao atual do Redis.

local run_id = current_run_id()

if not run_id or run_id ~= expected_run_id then
    return STALE_GENERATION
end


-- Impedir devolucao durante recuperacao.

if redis.call("EXISTS", rebuilding_key) == 1
    or redis.call("EXISTS", reconciling_key) == 1
then
    return STOCK_RECONCILING
end


local available_type = key_type(available_key)

if available_type == "none" then
    return STOCK_NOT_INITIALIZED
end

if available_type ~= "string" then
    return INCONSISTENT_STATE
end


local metadata_type = key_type(metadata_key)

if metadata_type == "none" then
    return STOCK_RECONCILING
end

if metadata_type ~= "hash" then
    return INCONSISTENT_STATE
end


local holds_type = key_type(holds_key)

if holds_type ~= "none" and holds_type ~= "zset" then
    return INCONSISTENT_STATE
end


local reserved_type = key_type(reserved_key)

if reserved_type ~= "none"
    and reserved_type ~= "string"
then
    return INCONSISTENT_STATE
end


-- Validar metadados.

local metadata = redis.call(
    "HMGET",
    metadata_key,
    "run_id",
    "generation",
    "revision",
    "dirty"
)

local stored_run_id = metadata[1]
local generation = metadata[2]
local revision = metadata[3]
local dirty = metadata[4]


if not valid_hex(stored_run_id, 40)
    or not valid_uuid(generation)
    or not parse_integer(revision, 0, MAX_REVISION)
then
    return INCONSISTENT_STATE
end


if stored_run_id ~= run_id then
    return STOCK_RECONCILING
end

if generation ~= expected_generation then
    return STALE_GENERATION
end

if dirty ~= "0" then
    return STOCK_RECONCILING
end


-- Validar disponibilidade.

local available = parse_integer(
    redis.call("GET", available_key),
    0,
    capacity
)

if not available then
    return INCONSISTENT_STATE
end

-- Modo compensate.

if mode == "compensate" then

    local released_type = key_type(released_key)
    local pending_type = key_type(release_pending_key)

    if released_type ~= "none"
        and released_type ~= "string"
    then
        return INCONSISTENT_STATE
    end

    if pending_type ~= "none"
        and pending_type ~= "string"
    then
        return INCONSISTENT_STATE
    end


    local expected_released = table.concat({
        event_id,
        tostring(quantity),
        owner_token,
        generation
    }, ":")


    local released = redis.call(
        "GET",
        released_key
    )

    if released then
        if released == expected_released then
            return ALREADY_COMPENSATED
        end

        return MARKER_CONFLICT
    end


    local expected_authorization = table.concat({
        event_id,
        tostring(quantity),
        request_hash,
        owner_token,
        generation
    }, ":")


    local authorization = redis.call(
        "GET",
        release_pending_key
    )

    if not authorization then
        return AUTHORIZATION_NOT_FOUND
    end

    if authorization ~= expected_authorization then
        return MARKER_CONFLICT
    end


    -- Impedir devolucao acima da capacidade.

    if available > capacity - quantity then
        return INCONSISTENT_STATE
    end


    -- Inicio das mutacoes.

    redis.call(
        "HSET",
        metadata_key,
        "dirty",
        "1"
    )


    -- Consumir autorizacao de uso unico.

    local removed = redis.call(
        "DEL",
        release_pending_key
    )

    if removed ~= 1 then
        return INCONSISTENT_STATE
    end


    -- Criar marcador de devolucao conforme o CTC.

    local created = redis.call(
        "SET",
        released_key,
        expected_released,
        "NX",
        "EX",
        released_ttl
    )

    if not created then
        return INCONSISTENT_STATE
    end


    redis.call(
        "INCRBY",
        available_key,
        quantity
    )


    redis.call(
        "HINCRBY",
        metadata_key,
        "revision",
        1
    )


    redis.call(
        "HSET",
        metadata_key,
        "dirty",
        "0"
    )


    return COMPENSATED
end


-- A partir daqui, modo rollback.

-- Rollback e compensacao sao mutuamente exclusivos.

if redis.call("EXISTS", released_key) == 1
    or redis.call("EXISTS", release_pending_key) == 1
then
    return MARKER_CONFLICT
end


-- Reconstruir a identidade da tentativa.

local expected_marker = table.concat({
    event_id,
    tostring(quantity),
    request_hash,
    owner_token,
    generation
}, ":")


local hold_member = table.concat({
    reservation_id,
    tostring(quantity),
    request_hash,
    owner_token,
    generation
}, ":")


local marker = redis.call("GET", reserved_key)

local hold_exists = redis.call(
    "ZSCORE",
    holds_key,
    hold_member
) ~= false


-- Ausencia simultanea: nenhuma devolucao autorizada.

if not marker and not hold_exists then
    return NOTHING_TO_ROLLBACK
end


-- Impedir devolucao de tentativa alheia.

if marker and marker ~= expected_marker then
    return MARKER_CONFLICT
end


-- A devolucao exige marcador e hold correspondentes.

if not marker or not hold_exists then
    return INCONSISTENT_STATE
end


-- Impedir devolucao acima da capacidade.
-- Nao aplicar saturacao silenciosa.

if available > capacity - quantity then
    return INCONSISTENT_STATE
end


-- Inicio das mutacoes.

redis.call(
    "HSET",
    metadata_key,
    "dirty",
    "1"
)


-- Consumir a autorizacao da tentativa.

local marker_removed = redis.call(
    "DEL",
    reserved_key
)

if marker_removed ~= 1 then
    return INCONSISTENT_STATE
end


local hold_removed = redis.call(
    "ZREM",
    holds_key,
    hold_member
)

if hold_removed ~= 1 then
    return INCONSISTENT_STATE
end


redis.call(
    "INCRBY",
    available_key,
    quantity
)


redis.call(
    "HINCRBY",
    metadata_key,
    "revision",
    1
)


redis.call(
    "HSET",
    metadata_key,
    "dirty",
    "0"
)


-- Nao criar marcador released no modo rollback.

return ROLLED_BACK