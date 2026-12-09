// Distributed Presence & Match State (V2)
// Uses Redis as the shared source of truth across multiple backend instances.

const PRESENCE_TTL_SECONDS = 3600; // 1 hour
const MATCH_TTL_SECONDS = 7200;    // 2 hours

/**
 * Register a user's socket in distributed Redis presence.
 */
async function registerPresence(redis, userId, socketId) {
  if (!userId || !socketId) return;
  try {
    const multi = redis.multi();
    multi.sadd(`presence:user:${userId}`, socketId);
    multi.expire(`presence:user:${userId}`, PRESENCE_TTL_SECONDS);
    multi.sadd('presence:online:users', userId);
    multi.set(`user:${userId}:socket`, socketId, 'EX', PRESENCE_TTL_SECONDS);
    multi.set(`socket:${socketId}:user`, userId, 'EX', PRESENCE_TTL_SECONDS);
    await multi.exec();
  } catch (err) {
    console.error('[Redis] registerPresence error:', err.message);
  }
}

/**
 * Unregister a user's socket; removes user from presence:online:users only when last socket disconnects.
 */
async function unregisterPresence(redis, userId, socketId) {
  if (!userId || !socketId) return;
  try {
    const remaining = await redis.srem(`presence:user:${userId}`, socketId);
    await redis.del(`socket:${socketId}:user`);
    const size = await redis.scard(`presence:user:${userId}`);
    if (size === 0) {
      const multi = redis.multi();
      multi.srem('presence:online:users', userId);
      multi.del(`user:${userId}:socket`);
      await multi.exec();
    }
    return remaining;
  } catch (err) {
    console.error('[Redis] unregisterPresence error:', err.message);
  }
}

/**
 * Get distributed unique online user count.
 */
async function getDistributedOnlineCount(redis, baseOffset = 0) {
  try {
    const count = await redis.scard('presence:online:users');
    return Math.max(1, count + baseOffset);
  } catch (err) {
    return Math.max(1, baseOffset);
  }
}

/**
 * Persist match state in Redis and link both users to it.
 */
async function createDistributedMatch(redis, matchId, matchData) {
  try {
    const multi = redis.multi();
    multi.set(`match:${matchId}`, JSON.stringify(matchData), 'EX', MATCH_TTL_SECONDS);
    multi.set(`user:${matchData.user1.userId}:match`, matchId, 'EX', MATCH_TTL_SECONDS);
    multi.set(`user:${matchData.user2.userId}:match`, matchId, 'EX', MATCH_TTL_SECONDS);
    await multi.exec();
  } catch (err) {
    console.error('[Redis] createDistributedMatch error:', err.message);
  }
}

/**
 * Fetch match state from Redis.
 */
async function getDistributedMatch(redis, matchId) {
  if (!matchId) return null;
  try {
    const raw = await redis.get(`match:${matchId}`);
    return raw ? JSON.parse(raw) : null;
  } catch (err) {
    return null;
  }
}

/**
 * Get active matchId for a user from Redis.
 */
async function getUserActiveMatchId(redis, userId) {
  if (!userId) return null;
  try {
    return await redis.get(`user:${userId}:match`);
  } catch (err) {
    return null;
  }
}

/**
 * Clean up match state and user match pointers in Redis.
 */
async function deleteDistributedMatch(redis, matchId, user1Id, user2Id) {
  try {
    const multi = redis.multi();
    if (matchId) multi.del(`match:${matchId}`);
    if (user1Id) multi.del(`user:${user1Id}:match`);
    if (user2Id) multi.del(`user:${user2Id}:match`);
    await multi.exec();
  } catch (err) {
    console.error('[Redis] deleteDistributedMatch error:', err.message);
  }
}

module.exports = {
  registerPresence,
  unregisterPresence,
  getDistributedOnlineCount,
  createDistributedMatch,
  getDistributedMatch,
  getUserActiveMatchId,
  deleteDistributedMatch
};
