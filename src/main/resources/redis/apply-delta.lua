-- Один атомарный Lua-скрипт вместо нескольких команд Redis, чтобы проверка overdraft,
-- списание, увеличение seq и запись результата события не разрывались конкурентными потоками.
-- KEYS: баланс, глобальный seq, опциональный журнал результата CDR.
-- ARGV: delta, initial balance, overdraft, last seq из БД, режим;
--       для CDR также TTL журнала, тариф, тарифицируемые секунды, требуемая сумма.
local max = 9007199254740991
if KEYS[3] then
    local previous = redis.call('LRANGE', KEYS[3], 0, -1)
    if #previous > 0 then
        return previous
    end
end
local reset = ARGV[5] == 'reset'
local stored = redis.call('GET', KEYS[1])
local balance = tonumber(stored or ARGV[2])
local delta = tonumber(ARGV[1])
local newBalance = delta
if not reset then
    newBalance = balance + delta
end
if math.abs(balance) > max or math.abs(delta) > max or math.abs(newBalance) > max then
    return redis.error_reply('Balance arithmetic outside exact integer range')
end

local result
if ARGV[5] == 'delta' and newBalance < -tonumber(ARGV[3]) then
    if not stored then
        redis.call('SET', KEYS[1], ARGV[2])
    end
    result = {stored or ARGV[2], '0', '0'}
else
    local sequence = redis.call('GET', KEYS[2]) or '0'
    local floor = ARGV[4]
    -- Сравнение десятичных строк сохраняет точность BIGINT для seq.
    if #sequence < #floor or (#sequence == #floor and sequence < floor) then
        redis.call('SET', KEYS[2], floor)
    end
    redis.call('INCR', KEYS[2])
    local nextSequence = redis.call('GET', KEYS[2])
    local formatted = string.format('%.0f', newBalance)
    redis.call('SET', KEYS[1], formatted)
    result = {formatted, '1', nextSequence}
end

if KEYS[3] then
    redis.call('RPUSH', KEYS[3], result[1], result[2], result[3], ARGV[7], ARGV[8], ARGV[9])
    redis.call('PEXPIRE', KEYS[3], ARGV[6])
end
return result
