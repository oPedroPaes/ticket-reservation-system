-- Reivindicação de uma janela periódica de reconciliação.
--
-- KEYS[1]: next_cycle_at
-- ARGV[1]: interval_seconds
--
-- Retorno:
--   1: janela reivindicada
--   0: janela indisponível
--  -5: estado incompatível
--  -6: argumento inválido

if #KEYS ~= 1 or #ARGV ~= 1 then
    return -6
end

if KEYS[1] == "" then
    return -6
end

local raw_interval = ARGV[1]

if not string.match(raw_interval, "^%d+$") then
    return -6
end

local interval = tonumber(raw_interval)

if not interval
    or interval < 1
    or interval > 2147483647
    or interval ~= math.floor(interval)
then
    return -6
end

local key_type = redis.call(
    "TYPE", KEYS[1]
).ok

if key_type ~= "none"
    and key_type ~= "string"
then
    return -5
end

local now = redis.call("TIME")

local now_ms =
    tonumber(now[1]) * 1000
    + math.floor(tonumber(now[2]) / 1000)

local stored = redis.call("GET", KEYS[1])

if stored then
    local next_at = tonumber(stored)

    if not next_at
        or next_at < 0
        or next_at ~= math.floor(next_at)
    then
        return -5
    end

    if now_ms < next_at then
        return 0
    end
end

local next_at = now_ms + interval * 1000

redis.call(
    "SET",
    KEYS[1],
    string.format("%.0f", next_at),
    "EX",
    interval
)

return 1
