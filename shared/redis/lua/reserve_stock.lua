-- Arbitragem atomica de disponibilidade e criacao de hold.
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
--   5: owner_token
--   6: expected_generation
--   7: expected_run_id
--   8: capacity
--   9: reserved_ttl

local INVALID_ARGUMENT = -6
local INCONSISTENT_STATE = -5
local STALE_GENERATION = -4
local MARKER_CONFLICT = -3
local STOCK_RECONCILING = -2
local STOCK_NOT_INITIALIZED = -1

local OUT_OF_STOCK = 0
local RESERVED = 1
local ALREADY_RESERVED = 2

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


if #KEYS ~= 8 or #ARGV ~= 9 then
    return INVALID_ARGUMENT
end


-- Impedir que uma mesma chave seja fornecida
-- para responsabilidades diferentes.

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

local reserved_ttl = parse_integer(
    ARGV[9],
    1,
    MAX_CAPACITY
)


-- Validacao dos argumentos.

if not valid_uuid(event_id)
    or not valid_uuid(reservation_id)
    or not quantity
    or not valid_hex(request_hash, 64)
    or not valid_uuid(owner_token)
    or not valid_uuid(expected_generation)
    or not valid_hex(expected_run_id, 40)
    or not capacity
    or not reserved_ttl
then
    return INVALID_ARGUMENT
end


-- Validar a identidade da execucao Redis.

local run_id = current_run_id()

if not run_id or run_id ~= expected_run_id then
    return STALE_GENERATION
end


-- A reconstrucao e a reconciliacao possuem
-- prioridade sobre novas mutacoes.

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


-- Validar os metadados do estoque.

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


-- Validar o contador.

local available = parse_integer(
    redis.call("GET", available_key),
    0,
    capacity
)

if not available then
    return INCONSISTENT_STATE
end


-- Verificar marcador de reserva existente.

local marker = redis.call("GET", reserved_key)
local replace_stale_marker = false

if marker then
    local marker_event,
        marker_quantity,
        marker_hash,
        marker_owner,
        marker_generation = string.match(
            marker,
            "^([^:]+):([^:]+):([^:]+):([^:]+):([^:]+)$"
        )

    if not valid_uuid(marker_event)
        or not parse_integer(
            marker_quantity,
            1,
            MAX_QUANTITY
        )
        or not valid_hex(marker_hash, 64)
        or not valid_uuid(marker_owner)
        or not valid_uuid(marker_generation)
    then
        return INCONSISTENT_STATE
    end

    if marker_event ~= event_id
        or tonumber(marker_quantity) ~= quantity
        or marker_hash ~= request_hash
    then
        return MARKER_CONFLICT
    end

    if marker_generation == generation then
        return ALREADY_RESERVED
    end

    local previous_hold = table.concat({
        reservation_id,
        marker_quantity,
        marker_hash,
        marker_owner,
        marker_generation
    }, ":")

    if redis.call(
        "ZSCORE", holds_key, previous_hold
    ) then
        return STOCK_RECONCILING
    end

    replace_stale_marker = true
end


-- Uma compensacao existente ou pendente impede
-- que esta tentativa seja tratada como reserva nova.

if redis.call("EXISTS", released_key) == 1
    or redis.call("EXISTS", release_pending_key) == 1
then
    return MARKER_CONFLICT
end


local hold_member = table.concat({
    reservation_id,
    tostring(quantity),
    request_hash,
    owner_token,
    generation
}, ":")


local marker_value = table.concat({
    event_id,
    tostring(quantity),
    request_hash,
    owner_token,
    generation
}, ":")


-- Detectar repeticao do mesmo hold quando o
-- marcador correspondente estiver ausente.

if redis.call("ZSCORE", holds_key, hold_member) then
    return INCONSISTENT_STATE
end


if available < quantity then
    return OUT_OF_STOCK
end


-- Obter o timestamp pelo relogio Redis.

local redis_time = redis.call("TIME")

local timestamp_ms =
    tonumber(redis_time[1]) * 1000
    + math.floor(tonumber(redis_time[2]) / 1000)


-- A partir daqui comecam as mutacoes.
-- Em caso de erro parcial, dirty permanece ativo.

redis.call(
    "HSET",
    metadata_key,
    "dirty",
    "1"
)


if replace_stale_marker then
    redis.call("DEL", reserved_key)
end

local marker_created = redis.call(
    "SET",
    reserved_key,
    marker_value,
    "NX",
    "EX",
    reserved_ttl
)

if not marker_created then
    return INCONSISTENT_STATE
end


local hold_created = redis.call(
    "ZADD",
    holds_key,
    "NX",
    timestamp_ms,
    hold_member
)

if hold_created ~= 1 then
    return INCONSISTENT_STATE
end


redis.call(
    "DECRBY",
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


return RESERVED
