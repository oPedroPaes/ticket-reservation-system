-- Leitura consistente do estado operacional de um evento.
--
-- KEYS:
--   1: available
--   2: metadata
--   3: holds
--   4: rebuilding
--   5: reconciling
--   6: observation
--   7: cycle
--   8: sequence
--
-- ARGV:
--   1: expected_run_id
--   2: event_token
--   3: mode (rebuild ou reconcile)
--   4: cycle_token (vazio para reconstrução sob demanda)
--   5: cycle_sequence (0 para reconstrução sob demanda)
--
-- Retorno:
--   {result_code}
-- ou:
--   {READ, timestamp_ms, fingerprint, state}
--
-- state:
--   1: available
--   2: metadata_exists
--   3: stored_run_id
--   4: generation
--   5: revision
--   6: dirty
--   7: holds (member, score, ...)
--   8: observation (field, value, ...)

local INVALID_ARGUMENT = -6
local INCONSISTENT_STATE = -5
local STALE_GENERATION = -4
local LEASE_LOST = -3

local READ = 1

local MAX_SEQUENCE = 9007199254740990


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


local function valid_sequence(value)
    if not string.match(value, "^%d+$") then
        return false
    end

    if #value > 1 and string.sub(value, 1, 1) == "0" then
        return false
    end

    local number = tonumber(value)

    return number
        and number >= 0
        and number <= MAX_SEQUENCE
        and number == math.floor(number)
end


local function key_type(key)
    return redis.call("TYPE", key).ok
end


local function compatible_type(key, expected)
    local actual = key_type(key)

    return actual == "none"
        or actual == expected
end


if #KEYS ~= 8 or #ARGV ~= 5 then
    return {INVALID_ARGUMENT}
end


local seen_keys = {}

for _, key in ipairs(KEYS) do
    if key == "" or seen_keys[key] then
        return {INVALID_ARGUMENT}
    end

    seen_keys[key] = true
end


local expected_run_id = ARGV[1]
local event_token = ARGV[2]
local mode = ARGV[3]
local cycle_token = ARGV[4]
local cycle_sequence = ARGV[5]


if not valid_run_id(expected_run_id)
    or not valid_uuid(event_token)
    or not valid_sequence(cycle_sequence)
    or (mode ~= "rebuild" and mode ~= "reconcile")
then
    return {INVALID_ARGUMENT}
end


if cycle_sequence == "0" then
    if mode ~= "rebuild" or cycle_token ~= "" then
        return {INVALID_ARGUMENT}
    end

elseif not valid_uuid(cycle_token) then
    return {INVALID_ARGUMENT}
end


local run_id = string.match(
    redis.call("INFO", "server"),
    "run_id:([0-9a-f]+)"
)

if not run_id or run_id ~= expected_run_id then
    return {STALE_GENERATION}
end


-- Validar tipos das chaves antes de ler os dados.

if not compatible_type(KEYS[1], "string")
    or not compatible_type(KEYS[2], "hash")
    or not compatible_type(KEYS[3], "zset")
    or not compatible_type(KEYS[4], "string")
    or not compatible_type(KEYS[5], "string")
    or not compatible_type(KEYS[6], "hash")
    or not compatible_type(KEYS[7], "string")
    or not compatible_type(KEYS[8], "string")
then
    return {INCONSISTENT_STATE}
end


-- Verificar a posse exclusiva do evento.

local event_lease_key = KEYS[5]
local competing_lease_key = KEYS[4]

if mode == "rebuild" then
    event_lease_key = KEYS[4]
    competing_lease_key = KEYS[5]
end


local expected_event_lease =
    run_id .. ":" .. event_token


if redis.call("GET", event_lease_key)
    ~= expected_event_lease
then
    return {LEASE_LOST}
end


if redis.call("PTTL", event_lease_key) <= 0
    or redis.call("EXISTS", competing_lease_key) == 1
then
    return {LEASE_LOST}
end


-- A reconstrução sob demanda não exige lease global.

if cycle_sequence ~= "0" then

    local expected_cycle_lease = table.concat({
        run_id,
        cycle_token,
        cycle_sequence
    }, ":")

    if redis.call("GET", KEYS[7])
        ~= expected_cycle_lease
    then
        return {LEASE_LOST}
    end

    if redis.call("PTTL", KEYS[7]) <= 0 then
        return {LEASE_LOST}
    end

    if redis.call("GET", KEYS[8])
        ~= cycle_sequence
    then
        return {LEASE_LOST}
    end
end


-- Ler o estado bruto, inclusive estados incompletos.

local available = redis.call("GET", KEYS[1])

local metadata_exists =
    redis.call("EXISTS", KEYS[2])

local metadata = redis.call(
    "HMGET",
    KEYS[2],
    "run_id",
    "generation",
    "revision",
    "dirty"
)

local holds = redis.call(
    "ZRANGE",
    KEYS[3],
    0,
    -1,
    "WITHSCORES"
)


-- HGETALL não possui ordem garantida.
-- Ordenar campos para obter uma representação estável.

local raw_observation = redis.call(
    "HGETALL",
    KEYS[6]
)

local observation_map = {}
local observation_fields = {}

for i = 1, #raw_observation, 2 do

    local field = raw_observation[i]

    observation_fields[#observation_fields + 1] =
        field

    observation_map[field] =
        raw_observation[i + 1]
end

table.sort(observation_fields)

local observation = {}

for _, field in ipairs(observation_fields) do

    observation[#observation + 1] = field

    observation[#observation + 1] =
        observation_map[field]
end


local state = {
    available,
    metadata_exists,
    metadata[1],
    metadata[2],
    metadata[3],
    metadata[4],
    holds,
    observation
}


-- Timestamp não participa da fingerprint:
-- a passagem do tempo não é uma mutação de estoque.

local redis_time = redis.call("TIME")

local timestamp_ms =
    tonumber(redis_time[1]) * 1000
    + math.floor(tonumber(redis_time[2]) / 1000)


local fingerprint = redis.sha1hex(
    cjson.encode(state)
)


return {
    READ,
    timestamp_ms,
    fingerprint,
    state
}
