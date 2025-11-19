import { redisManager, PooledRedisClient } from '../config/redis';

/**
 * Pooled Redis connection instance
 * Replaces the singleton Redis instance with proper connection pooling
 */
let pooledRedisInstance: PooledRedisClient | null = null;

/**
 * Gets the pooled Redis connection instance
 * Creates the instance on first call (lazy initialization)
 */
export function getRedisConnection(): PooledRedisClient {
  if (!pooledRedisInstance) {
    pooledRedisInstance = redisManager.getGeneralConnection();
  }
  return pooledRedisInstance;
}

/**
 * Gets the Redis connection for backwards compatibility
 * @deprecated Use getRedisConnection() instead for pooled connections
 */
export function getRedis() {
  console.warn('getRedis() is deprecated. Use getRedisConnection() for pooled connections instead.');
  return getRedisConnection();
}

/**
 * Legacy singleton Redis client export for backward compatibility
 * @deprecated Use getRedisConnection() instead
 */
export const redis = {
  get: (key: string) => getRedisConnection().get(key),
  set: (key: string, value: string, ...args: any[]) => getRedisConnection().set(key, value, ...args),
  setex: (key: string, seconds: number, value: string) => getRedisConnection().setex(key, seconds, value),
  del: (key: string | string[]) => getRedisConnection().del(key),
  exists: (key: string) => getRedisConnection().exists(key),
  expire: (key: string, seconds: number) => getRedisConnection().expire(key, seconds),
  ttl: (key: string) => getRedisConnection().ttl(key),
  hget: (key: string, field: string) => getRedisConnection().hget(key, field),
  hset: (key: string, field: string, value: string) => getRedisConnection().hset(key, field, value),
  hgetall: (key: string) => getRedisConnection().hgetall(key),
  hmset: (key: string, data: Record<string, string>) => getRedisConnection().hmset(key, data),
  hdel: (key: string, field: string) => getRedisConnection().hdel(key, field),
  incr: (key: string) => getRedisConnection().incr(key),
  incrby: (key: string, increment: number) => getRedisConnection().incrby(key, increment),
  decr: (key: string) => getRedisConnection().decr(key),
  decrby: (key: string, increment: number) => getRedisConnection().decrby(key, increment),
  lpush: (key: string, ...elements: string[]) => getRedisConnection().lpush(key, ...elements),
  rpush: (key: string, ...elements: string[]) => getRedisConnection().rpush(key, ...elements),
  lpop: (key: string) => getRedisConnection().lpop(key),
  rpop: (key: string) => getRedisConnection().rpop(key),
  llen: (key: string) => getRedisConnection().llen(key),
  lrange: (key: string, start: number, stop: number) => getRedisConnection().lrange(key, start, stop),
  ping: () => getRedisConnection().ping(),
  keys: (pattern: string) => getRedisConnection().keys(pattern),
  flushdb: () => getRedisConnection().flushdb(),
  eval: (script: string, numKeys: number, ...args: string[]) => getRedisConnection().eval(script, numKeys, ...args),
  // Raw connection access for advanced operations
  getRawConnection: () => getRedisConnection().getRawConnection(),
  // Pool statistics
  getPoolStats: () => getRedisConnection().getPoolStats(),
  // Connection cleanup
  close: () => getRedisConnection().close(),
};

/**
 * Cleanup function to close the Redis connection pool
 */
export async function closeRedisConnection(): Promise<void> {
  if (pooledRedisInstance) {
    await pooledRedisInstance.close();
    pooledRedisInstance = null;
  }
}

/**
 * Force reconnection by creating a new pool instance
 */
export function reconnectRedis(): PooledRedisClient {
  pooledRedisInstance = null;
  return getRedisConnection();
}
