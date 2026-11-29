-- Observação e publicação condicionada de recuperação de estoque.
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


if #KEYS < 8 or #ARGV < 6 then
    return {INVALID_ARGUMENT}
end


local seen_keys = {}

for index, key in ipairs(KEYS) do
    if key == "" then
        return {INVALID_ARGUMENT}
    end

    if index <= 8 then
        if seen_keys[key] then
            return {INVALID_ARGUMENT}
        end

        seen_keys[key] = true

    elseif seen_keys[key] then
        return {INVALID_ARGUMENT}
    end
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


-- Operações adicionais:
--
-- ARGV[6]: operation
-- ARGV[7]: expected_fingerprint
--
-- observe e publish:
--   último argumento: recovery_signature (SHA-256)
--
-- reset:
--   Sem argumentos adicionais.
--
-- observe:
--   ARGV[8]: direction
--   ARGV[9]: required_cycles
--
-- publish:
--   ARGV[8]: direction
--   ARGV[9]: required_cycles
--   ARGV[10]: expected_available
--   ARGV[11]: capacity
--   ARGV[12]: new_generation
--   ARGV[13]: hold_count
--
--   Para cada hold:
--     member
--     expected_reserved_marker
--
-- KEYS[9...] correspondem aos marcadores reserved
-- dos holds selecionados para recuperação.


local SNAPSHOT_CHANGED = -2
local MARKER_CONFLICT = -1

local NOT_CONFIRMED = 0
local OBSERVED = 1
local CONFIRMED = 2
local PUBLISHED = 3
local RESET = 4

local MAX_CAPACITY = 2147483647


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


local operation = ARGV[6]
local expected_fingerprint = ARGV[7]


if not expected_fingerprint
    or #expected_fingerprint ~= 40
    or not string.match(
        expected_fingerprint,
        "^[0-9a-f]+$"
    )
then
    return {INVALID_ARGUMENT}
end


if fingerprint ~= expected_fingerprint then
    return {SNAPSHOT_CHANGED}
end


-- Reset da observação anterior.

if operation == "reset" then

    if #KEYS ~= 8 or #ARGV ~= 7 then
        return {INVALID_ARGUMENT}
    end

    redis.call("DEL", KEYS[6])

    return {RESET}
end


if operation ~= "observe"
    and operation ~= "publish"
then
    return {INVALID_ARGUMENT}
end


local direction = ARGV[8]

local plan_signature = ARGV[#ARGV]

if not plan_signature
    or #plan_signature ~= 64
    or not string.match(
        plan_signature,
        "^[0-9a-f]+$"
    )
then
    return {INVALID_ARGUMENT}
end

local required_cycles = parse_integer(
    ARGV[9],
    2,
    MAX_CAPACITY
)

if not required_cycles then
    return {INVALID_ARGUMENT}
end


if direction ~= "increase"
    and direction ~= "decrease"
    and direction ~= "cleanup"
    and direction ~= "recover"
then
    return {INVALID_ARGUMENT}
end


-- Usar fingerprint específica da identidade
-- observada, sem depender do contador.

local generation_identity =
    redis.sha1hex(cjson.encode({
        metadata_exists,
        metadata[1],
        metadata[2]
    }))


local sequence_number = tonumber(cycle_sequence)


local function observation_matches()

    if observation_map["run_id"] ~= run_id then
        return false
    end

    if observation_map["generation"]
        ~= generation_identity
    then
        return false
    end

    if observation_map["direction"] ~= direction then
        return false
    end

    if observation_map["plan_signature"]
        ~= plan_signature
    then
        return false
    end

    return true
end


-- Registrar observação de ciclo periódico.

if operation == "observe" then

    if #KEYS ~= 8 or #ARGV ~= 10 then
        return {INVALID_ARGUMENT}
    end

    if sequence_number == 0 then
        return {INVALID_ARGUMENT}
    end

    local count = 1

    if observation_matches() then

        local previous_sequence = parse_integer(
            observation_map["sequence"],
            1,
            MAX_SEQUENCE
        )

        local previous_count = parse_integer(
            observation_map["count"],
            1,
            MAX_CAPACITY
        )

        if previous_sequence
            and previous_count
        then

            if previous_sequence == sequence_number then

                -- Não contar duas vezes o mesmo ciclo.

                count = previous_count

            elseif previous_sequence + 1
                == sequence_number
            then

                count = math.min(
                    previous_count + 1,
                    required_cycles
                )
            end
        end
    end

    redis.call("DEL", KEYS[6])

    redis.call(
        "HSET",
        KEYS[6],
        "run_id", run_id,
        "generation", generation_identity,
        "direction", direction,
        "plan_signature", plan_signature,
        "sequence", cycle_sequence,
        "count", tostring(count)
    )

    if count >= required_cycles then
        return {CONFIRMED, count}
    end

    return {OBSERVED, count}
end


-- Publicação corretiva.

local expected_available = parse_integer(
    ARGV[10],
    0,
    MAX_CAPACITY
)

local capacity = parse_integer(
    ARGV[11],
    1,
    MAX_CAPACITY
)

local new_generation = ARGV[12]

local hold_count = parse_integer(
    ARGV[13],
    0,
    MAX_CAPACITY
)


if not expected_available
    or not capacity
    or expected_available > capacity
    or not valid_uuid(new_generation)
    or not hold_count
then
    return {INVALID_ARGUMENT}
end


if new_generation == metadata[2] then
    return {INVALID_ARGUMENT}
end


if #KEYS ~= 8 + hold_count
    or #ARGV ~= 14 + 2 * hold_count
then
    return {INVALID_ARGUMENT}
end


-- Reconstrução sob demanda só pode publicar
-- um contador efetivamente ausente.

if sequence_number == 0 then

    if mode ~= "rebuild"
        or available ~= false
        or direction ~= "recover"
    then
        return {NOT_CONFIRMED}
    end

else

    -- Publicação periódica exige confirmação.

    if not observation_matches() then
        return {NOT_CONFIRMED}
    end

    if observation_map["sequence"]
        ~= cycle_sequence
    then
        return {NOT_CONFIRMED}
    end

    local count = parse_integer(
        observation_map["count"],
        1,
        MAX_CAPACITY
    )

    if not count or count < required_cycles then
        return {NOT_CONFIRMED}
    end
end


-- Impedir que uma direção incompatível com o
-- contador observado seja publicada.

local current_available = parse_integer(
    available,
    0,
    MAX_CAPACITY
)

if direction == "increase" then

    if not current_available
        or expected_available <= current_available
    then
        return {INVALID_ARGUMENT}
    end

elseif direction == "decrease" then

    if not current_available
        or expected_available >= current_available
    then
        return {INVALID_ARGUMENT}
    end

elseif direction == "cleanup" then

    if not current_available
        or expected_available ~= current_available
        or hold_count == 0
    then
        return {INVALID_ARGUMENT}
    end
end


-- Uma nova geração não pode conservar holds
-- associados aos contextos anteriores.

if #holds ~= hold_count * 2 then
    return {SNAPSHOT_CHANGED}
end


local observed_members = {}

for index = 1, #holds, 2 do
    observed_members[holds[index]] = true
end


local marker_keys = {}
local marker_candidates = {}
local seen_members = {}

local event_id = string.match(
    KEYS[1],
    "^event:([^:]+):available$"
)

if not valid_uuid(event_id) then
    return {INVALID_ARGUMENT}
end


-- Validar todos os holds e marcadores antes
-- de iniciar qualquer mutação.

for index = 1, hold_count do

    local argument_index = 14 + (index - 1) * 2

    local member = ARGV[argument_index]
    local expected_marker = ARGV[argument_index + 1]

    local marker_key = KEYS[8 + index]

    if not observed_members[member]
        or seen_members[member]
    then
        return {SNAPSHOT_CHANGED}
    end

    seen_members[member] = true

    local reservation_id,
        quantity,
        request_hash,
        owner_token,
        generation = string.match(
            member,
            "^([^:]+):([^:]+):([^:]+):([^:]+):([^:]+)$"
        )

    if not valid_uuid(reservation_id)
        or not parse_integer(quantity, 1, 100)
        or not request_hash
        or #request_hash ~= 64
        or not string.match(
            request_hash,
            "^[0-9a-f]+$"
        )
        or not valid_uuid(owner_token)
        or not valid_uuid(generation)
    then
        return {INCONSISTENT_STATE}
    end

    local canonical_marker = table.concat({
        event_id,
        quantity,
        request_hash,
        owner_token,
        generation
    }, ":")

    if marker_key ~= "reserved:" .. reservation_id
        or expected_marker ~= canonical_marker
    then
        return {INVALID_ARGUMENT}
    end

    if not marker_candidates[marker_key] then
        marker_candidates[marker_key] = {}

        marker_keys[#marker_keys + 1] =
            marker_key
    end

    marker_candidates[marker_key][canonical_marker] =
        true
end


-- Cada marcador pode pertencer a uma das
-- tentativas selecionadas da mesma reserva.

for _, marker_key in ipairs(marker_keys) do

    local marker_type = key_type(marker_key)

    if marker_type ~= "none"
        and marker_type ~= "string"
    then
        return {INCONSISTENT_STATE}
    end

    local stored_marker = redis.call(
        "GET",
        marker_key
    )

    if stored_marker
        and not marker_candidates[marker_key][stored_marker]
    then
        return {MARKER_CONFLICT}
    end
end


-- Início da publicação.
-- dirty deve permanecer ativo se houver erro parcial.

redis.call(
    "HSET",
    KEYS[2],
    "dirty",
    "1"
)


for _, marker_key in ipairs(marker_keys) do
    redis.call("DEL", marker_key)
end


redis.call("DEL", KEYS[3])


if available == false then

    -- Reconstrução de contador ausente.
    -- Nunca sobrescrever um contador existente.

    local created = redis.call(
        "SET",
        KEYS[1],
        tostring(expected_available),
        "NX"
    )

    if not created then
        return {INCONSISTENT_STATE}
    end

else

    -- Correção de contador existente.

    redis.call(
        "SET",
        KEYS[1],
        tostring(expected_available)
    )

end


redis.call(
    "HSET",
    KEYS[2],
    "run_id", run_id,
    "generation", new_generation,
    "revision", "0"
)


redis.call("DEL", KEYS[6])


redis.call(
    "HSET",
    KEYS[2],
    "dirty",
    "0"
)


return {PUBLISHED}
