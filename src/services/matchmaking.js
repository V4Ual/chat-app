// Atomic Redis Sorted-Set Matchmaking Engine (V2)
// Preserves all V1 priorities, daily M<->F quota, and same-day pair deduplication.

const QUEUE_TTL_SECONDS = 300; // 5 min auto-expiry for stale queue index entries

const MATCHMAKE_LUA = `
local userId = KEYS[1]
local socketId = ARGV[1]
local gender = ARGV[2]
local targetGender = ARGV[3]
local today = ARGV[4]
local ttl = tonumber(ARGV[5])
local joinedAt = tonumber(ARGV[6])
local userPayload = ARGV[7]
local queueTtl = tonumber(ARGV[8])

-- 1. Check if requesting user already has an active match
if redis.call('EXISTS', 'user:' .. userId .. ':match') == 1 then
  return cjson.encode({ alreadyInMatch = true })
end

-- 2. Check daily M <-> F quota for requesting user
local isMale = (gender == 'male')
local isFemale = (gender == 'female')
local hasUsedDailyQuota = false

if isMale or isFemale then
  local dailyCount = redis.call('GET', 'limit:mf:' .. userId .. ':' .. today)
  if dailyCount and tonumber(dailyCount) >= 1 then
    hasUsedDailyQuota = true
  end
end

if (isMale and targetGender == 'female' and hasUsedDailyQuota) or
   (isFemale and targetGender == 'male' and hasUsedDailyQuota) then
  return cjson.encode({ quotaExceeded = true, resetsInSeconds = ttl })
end

-- 3. Determine target queue priority order
local targetQueues = {}
if isMale then
  if (not hasUsedDailyQuota) and (targetGender == 'female' or targetGender == 'any') then
    targetQueues = { 'female', 'other', 'male' }
  else
    targetQueues = { 'other', 'male' }
  end
elseif isFemale then
  if (not hasUsedDailyQuota) and (targetGender == 'male' or targetGender == 'any') then
    targetQueues = { 'male', 'other', 'female' }
  else
    targetQueues = { 'other', 'female' }
  end
else
  if targetGender == 'any' then
    targetQueues = { 'female', 'male', 'other' }
  else
    targetQueues = { targetGender, 'other' }
  end
end

-- 4. Scan up to 50 oldest (FIFO) candidates per priority queue
for _, qGender in ipairs(targetQueues) do
  local queueKey = 'queue:' .. qGender
  local candidates = redis.call('ZRANGE', queueKey, 0, 49)

  for _, candId in ipairs(candidates) do
    if candId ~= userId then
      local candRaw = redis.call('GET', 'queue:user:' .. candId)
      if not candRaw then
        -- Stale entry in sorted set, clean it up
        redis.call('ZREM', queueKey, candId)
      else
        local cand = cjson.decode(candRaw)

        -- Skip if candidate already in an active match
        if redis.call('EXISTS', 'user:' .. candId .. ':match') == 1 then
          redis.call('ZREM', queueKey, candId)
          redis.call('DEL', 'queue:user:' .. candId)
        else
          -- Check same-day pair deduplication
          local seenToday = redis.call('SISMEMBER', 'history:' .. userId .. ':' .. today, candId)
          if seenToday == 0 then
            -- Check candidate cross-gender quota
            local isCrossGender = (gender == 'male' and qGender == 'female') or (gender == 'female' and qGender == 'male')
            local quotaOk = true
            if isCrossGender then
              local candDaily = redis.call('GET', 'limit:mf:' .. candId .. ':' .. today)
              if candDaily and tonumber(candDaily) >= 1 then
                quotaOk = false
              end
            end

            -- Check candidate's targetGender preference
            local candWantsUser = (cand.targetGender == 'any') or (cand.targetGender == gender)

            if quotaOk and candWantsUser then
              -- ATOMIC MATCH! Remove both users from queues
              redis.call('ZREM', queueKey, candId)
              redis.call('DEL', 'queue:user:' .. candId)

              local selfQueueInfo = redis.call('GET', 'queue:user:' .. userId)
              if selfQueueInfo then
                local selfData = cjson.decode(selfQueueInfo)
                redis.call('ZREM', 'queue:' .. selfData.gender, userId)
                redis.call('DEL', 'queue:user:' .. userId)
              end

              -- Record same-day pair history
              redis.call('SADD', 'history:' .. userId .. ':' .. today, candId)
              redis.call('EXPIRE', 'history:' .. userId .. ':' .. today, ttl)
              redis.call('SADD', 'history:' .. candId .. ':' .. today, userId)
              redis.call('EXPIRE', 'history:' .. candId .. ':' .. today, ttl)

              -- Increment daily cross-gender quota if M <-> F
              if isCrossGender then
                redis.call('INCR', 'limit:mf:' .. userId .. ':' .. today)
                redis.call('EXPIRE', 'limit:mf:' .. userId .. ':' .. today, ttl)
                redis.call('INCR', 'limit:mf:' .. candId .. ':' .. today)
                redis.call('EXPIRE', 'limit:mf:' .. candId .. ':' .. today, ttl)
              end

              return cjson.encode({
                matched = true,
                candidate = cand,
                isCrossGender = isCrossGender
              })
            end
          end
        end
      end
    end
  end
end

-- 5. No match found -> Remove any old queue entry for self & add to Sorted Set
local oldSelf = redis.call('GET', 'queue:user:' .. userId)
if oldSelf then
  local oldData = cjson.decode(oldSelf)
  redis.call('ZREM', 'queue:' .. oldData.gender, userId)
end

redis.call('ZADD', 'queue:' .. gender, joinedAt, userId)
redis.call('SET', 'queue:user:' .. userId, userPayload, 'EX', queueTtl)

return cjson.encode({ matched = false })
`;

const REMOVE_FROM_QUEUE_LUA = `
local userId = KEYS[1]
local raw = redis.call('GET', 'queue:user:' .. userId)
if raw then
  local data = cjson.decode(raw)
  redis.call('ZREM', 'queue:' .. data.gender, userId)
  redis.call('DEL', 'queue:user:' .. userId)
  return 1
end
return 0
`;

/**
 * Remove a user from their Redis matchmaking queue in O(1) without scanning.
 */
async function removeUserFromQueue(redis, userId) {
  if (!userId) return 0;
  try {
    return await redis.eval(REMOVE_FROM_QUEUE_LUA, 1, userId);
  } catch (err) {
    console.error('[Redis] removeUserFromQueue error:', err.message);
    return 0;
  }
}

/**
 * Atomically find a match in Redis Sorted Sets or enqueue the user.
 */
async function findMatchAtomic(redis, currentUser, today, ttl) {
  const joinedAt = Date.now();
  const payload = JSON.stringify({ ...currentUser, joinedAt });

  const rawResult = await redis.eval(
    MATCHMAKE_LUA,
    1,
    currentUser.userId,
    currentUser.socketId,
    currentUser.gender,
    currentUser.targetGender,
    today,
    String(ttl),
    String(joinedAt),
    payload,
    String(QUEUE_TTL_SECONDS)
  );

  return JSON.parse(rawResult);
}

module.exports = {
  findMatchAtomic,
  removeUserFromQueue
};
