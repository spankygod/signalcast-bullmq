/**
 * Atomic State Manager
 * Provides production-ready atomic operations for state management in Redis
 * Implements optimistic locking, versioning, and conflict resolution
 * Prevents race conditions through Redis transactions and Lua scripts
 */

import { getRedisConnection } from '../redis/connection';
import { createComponentLogger } from '../utils/logger';
import { sleep } from '../utils/sleep';

// =============================================================================
// Types and Interfaces
// =============================================================================

export interface VersionedState<T = any> {
  data: T;
  version: number;
  lastModified: number;
  checksum: string;
}

export interface StateUpdateResult<T = any> {
  success: boolean;
  state?: VersionedState<T>;
  error?: string;
  conflictDetected?: boolean;
  retryRecommended?: boolean;
}

export interface AtomicOperationOptions {
  maxRetries?: number;
  retryDelayMs?: number;
  lockTtlSeconds?: number;
  conflictResolution?: 'retry' | 'force' | 'merge';
  enableValidation?: boolean;
}

export interface StateValidationError {
  field: string;
  message: string;
  currentValue: any;
  expectedValue?: any;
}

export interface CounterUpdateResult {
  success: boolean;
  newValue?: number;
  oldValue?: number;
  error?: string;
}

// =============================================================================
// Lua Scripts for Atomic Operations
// =============================================================================

const LUA_SCRIPTS = {
  /**
   * Atomic state update with version checking
   * KEYS[1]: State key
   * ARGV[1]: New state data (JSON)
   * ARGV[2]: Expected version
   * ARGV[3]: New version
   * ARGV[4]: Timestamp
   * ARGV[5]: Checksum
   */
  UPDATE_STATE_VERSIONED: `
    local current = redis.call('GET', KEYS[1])
    if not current then
      if tonumber(ARGV[2]) ~= 0 then
        return {err = "STATE_NOT_FOUND"}
      end
    else
      local currentData = cjson.decode(current)
      if currentData.version ~= tonumber(ARGV[2]) then
        return {err = "VERSION_MISMATCH", currentData.version}
      end
    end

    local newState = {
      data = cjson.decode(ARGV[1]),
      version = tonumber(ARGV[3]),
      lastModified = tonumber(ARGV[4]),
      checksum = ARGV[5]
    }

    redis.call('SET', KEYS[1], cjson.encode(newState))
    return {"OK"}
  `,

  /**
   * Atomic counter increment with max value
   * KEYS[1]: Counter key
   * ARGV[1]: Increment amount
   * ARGV[2]: Maximum value
   */
  INCREMENT_COUNTER_MAX: `
    local current = redis.call('GET', KEYS[1])
    if not current then
      current = 0
    else
      current = tonumber(current)
    end

    local newValue = math.min(current + tonumber(ARGV[1]), tonumber(ARGV[2]))
    redis.call('SET', KEYS[1], newValue)
    return newValue
  `,

  /**
   * Atomic hash field increment
   * KEYS[1]: Hash key
   * ARGV[1]: Field name
   * ARGV[2]: Increment amount
   */
  INCREMENT_HASH_FIELD: `
    local current = redis.call('HGET', KEYS[1], ARGV[1])
    if not current then
      current = 0
    else
      current = tonumber(current)
    end

    local newValue = current + tonumber(ARGV[2])
    redis.call('HSET', KEYS[1], ARGV[1], newValue)
    return newValue
  `,

  /**
   * Acquire distributed lock with timeout
   * KEYS[1]: Lock key
   * ARGV[1]: Lock value (unique identifier)
   * ARGV[2]: TTL in milliseconds
   */
  ACQUIRE_LOCK: `
    local current = redis.call('GET', KEYS[1])
    if current and current ~= ARGV[1] then
      return {err = "LOCK_HELD"}
    end

    redis.call('SET', KEYS[1], ARGV[1], 'PX', ARGV[2])
    return {"OK"}
  `,

  /**
   * Release distributed lock
   * KEYS[1]: Lock key
   * ARGV[1]: Lock value (must match current value)
   */
  RELEASE_LOCK: `
    local current = redis.call('GET', KEYS[1])
    if current == ARGV[1] then
      redis.call('DEL', KEYS[1])
      return 1
    else
      return 0
    end
  `,
} as const;

// =============================================================================
// Atomic State Manager Implementation
// =============================================================================

export class AtomicStateManager {
  private redis = getRedisConnection();
  private logger = createComponentLogger('atomic-state-manager');
  private activeLocks = new Map<string, { value: string; expiresAt: number }>();

  constructor(private defaultOptions: AtomicOperationOptions = {}) {
    this.defaultOptions = {
      maxRetries: 5,
      retryDelayMs: 100,
      lockTtlSeconds: 30,
      conflictResolution: 'retry',
      enableValidation: true,
      ...defaultOptions,
    };
  }

  /**
   * Reads versioned state from Redis
   */
  async getState<T = any>(key: string): Promise<VersionedState<T> | null> {
    try {
      const stateData = await this.redis.get(key);
      if (!stateData) {
        return null;
      }

      const state = JSON.parse(stateData) as VersionedState<T>;

      // Validate state structure
      if (!this.isValidVersionedState(state)) {
        this.logger.warn('Invalid state structure found', { key });
        await this.redis.del(key); // Clean up invalid state
        return null;
      }

      return state;
    } catch (error) {
      this.logger.error('Failed to read state', error instanceof Error ? error : new Error(String(error)), { key });
      throw error;
    }
  }

  /**
   * Updates state atomically with optimistic locking
   */
  async updateState<T = any>(
    key: string,
    updateFn: (currentState: T | null) => T | Promise<T>,
    options: AtomicOperationOptions = {}
  ): Promise<StateUpdateResult<T>> {
    const opts = { ...this.defaultOptions, ...options };
    let lastError: Error | null = null;

    for (let attempt = 0; attempt < opts.maxRetries!; attempt++) {
      try {
        // Get current state
        const currentState = await this.getState<T>(key);
        const expectedVersion = currentState?.version ?? 0;

        // Compute new state
        const newData = await Promise.resolve(updateFn(currentState?.data ?? null));

        // Validate new state if enabled
        if (opts.enableValidation) {
          const validationErrors = this.validateState(newData);
          if (validationErrors.length > 0) {
            return {
              success: false,
              error: `State validation failed: ${validationErrors.map(e => e.message).join(', ')}`,
            };
          }
        }

        // Create new versioned state
        const newVersion = expectedVersion + 1;
        const timestamp = Date.now();
        const checksum = this.calculateChecksum(newData);

        const newState: VersionedState<T> = {
          data: newData,
          version: newVersion,
          lastModified: timestamp,
          checksum,
        };

        // Attempt atomic update with transaction
        const result = await this.performAtomicUpdate(key, newState, expectedVersion, opts);

        if (result.success) {
          this.logger.debug('State updated successfully', {
            key,
            version: newVersion,
            attempt: attempt + 1,
          });
          return { success: true, state: newState };
        }

        if (!result.conflictDetected) {
          return result; // Non-retryable error
        }

        // Conflict detected - retry with exponential backoff
        lastError = new Error(result.error || 'State update conflict');
        if (attempt < opts.maxRetries! - 1) {
          const delay = opts.retryDelayMs! * Math.pow(2, attempt);
          await sleep(delay);
        }

      } catch (error) {
        lastError = error instanceof Error ? error : new Error(String(error));

        if (attempt < opts.maxRetries! - 1) {
          const delay = opts.retryDelayMs! * Math.pow(2, attempt);
          await sleep(delay);
        }
      }
    }

    return {
      success: false,
      error: `Max retries exceeded. Last error: ${lastError?.message || 'Unknown error'}`,
      conflictDetected: true,
      retryRecommended: true,
    };
  }

  /**
   * Performs atomic update using Redis transaction or Lua script
   */
  private async performAtomicUpdate<T = any>(
    key: string,
    newState: VersionedState<T>,
    expectedVersion: number,
    options: AtomicOperationOptions
  ): Promise<StateUpdateResult<T>> {
    try {
      if (options.conflictResolution === 'force') {
        // Force update without version checking
        await this.redis.set(key, JSON.stringify(newState));
        return { success: true, state: newState };
      }

      // Use Lua script for atomic update with version checking
      const result = await this.redis.eval(
        LUA_SCRIPTS.UPDATE_STATE_VERSIONED,
        1,
        key,
        JSON.stringify(newState.data),
        expectedVersion.toString(),
        newState.version.toString(),
        newState.lastModified.toString(),
        newState.checksum
      );

      // Handle both string 'OK' and array ['OK'] return values from Redis eval
      if (result === 'OK' || (Array.isArray(result) && result[0] === 'OK')) {
        return { success: true, state: newState };
      }

      if (Array.isArray(result) && result[0] === 'VERSION_MISMATCH') {
        return {
          success: false,
          error: `Version mismatch: expected ${expectedVersion}, got ${result[1]}`,
          conflictDetected: true,
        };
      }

      if (Array.isArray(result) && result[0] === 'STATE_NOT_FOUND') {
        return {
          success: false,
          error: 'State not found and version is not 0',
          conflictDetected: true,
        };
      }

      return {
        success: false,
        error: `Unexpected update result: ${JSON.stringify(result)}`,
      };

    } catch (error) {
      this.logger.error('Failed to perform atomic update', error instanceof Error ? error : new Error(String(error)), {
        key,
        expectedVersion,
      });
      return {
        success: false,
        error: error instanceof Error ? error.message : 'Unknown error',
      };
    }
  }

  /**
   * Acquires distributed lock for critical operations
   */
  async acquireLock(
    lockKey: string,
    ttlSeconds: number = this.defaultOptions.lockTtlSeconds
  ): Promise<string | null> {
    const lockValue = `${Date.now()}-${Math.random()}-${process.pid}`;
    const ttlMs = ttlSeconds * 1000;

    try {
      const result = await this.redis.eval(
        LUA_SCRIPTS.ACQUIRE_LOCK,
        1,
        lockKey,
        lockValue,
        ttlMs.toString()
      );

      if (result === 'OK') {
        this.activeLocks.set(lockKey, {
          value: lockValue,
          expiresAt: Date.now() + ttlMs,
        });
        this.logger.debug('Lock acquired', { lockKey, ttlSeconds });
        return lockValue;
      }

      return null;

    } catch (error) {
      this.logger.error('Failed to acquire lock', error instanceof Error ? error : new Error(String(error)), { lockKey });
      return null;
    }
  }

  /**
   * Releases distributed lock
   */
  async releaseLock(lockKey: string, lockValue: string): Promise<boolean> {
    try {
      const result = await this.redis.eval(
        LUA_SCRIPTS.RELEASE_LOCK,
        1,
        lockKey,
        lockValue
      );

      const released = result === 1;
      if (released) {
        this.activeLocks.delete(lockKey);
        this.logger.debug('Lock released', { lockKey });
      }

      return released;

    } catch (error) {
      this.logger.error('Failed to release lock', error instanceof Error ? error : new Error(String(error)), { lockKey });
      return false;
    }
  }

  /**
   * Executes operation with distributed lock
   */
  async withLock<T>(
    lockKey: string,
    operation: () => Promise<T>,
    lockTtlSeconds: number = this.defaultOptions.lockTtlSeconds
  ): Promise<T> {
    const lockValue = await this.acquireLock(lockKey, lockTtlSeconds);

    if (!lockValue) {
      throw new Error(`Failed to acquire lock: ${lockKey}`);
    }

    try {
      return await operation();
    } finally {
      await this.releaseLock(lockKey, lockValue);
    }
  }

  /**
   * Atomically increments a counter with maximum value
   */
  async incrementCounter(
    key: string,
    increment: number = 1,
    maxValue?: number
  ): Promise<CounterUpdateResult> {
    try {
      if (maxValue !== undefined) {
        const newValue = await this.redis.eval(
          LUA_SCRIPTS.INCREMENT_COUNTER_MAX,
          1,
          key,
          increment.toString(),
          maxValue.toString()
        ) as number;

        return {
          success: true,
          newValue,
          oldValue: Math.max(0, newValue - increment),
        };
      } else {
        const oldValue = await this.redis.incrby(key, increment);
        return {
          success: true,
          newValue: oldValue,
          oldValue: oldValue - increment,
        };
      }
    } catch (error) {
      this.logger.error('Failed to increment counter', error instanceof Error ? error : new Error(String(error)), { key });
      return {
        success: false,
        error: error instanceof Error ? error.message : 'Unknown error',
      };
    }
  }

  /**
   * Atomically increments a hash field
   */
  async incrementHashField(
    hashKey: string,
    field: string,
    increment: number = 1
  ): Promise<CounterUpdateResult> {
    try {
      const newValue = await this.redis.eval(
        LUA_SCRIPTS.INCREMENT_HASH_FIELD,
        1,
        hashKey,
        field,
        increment.toString()
      ) as number;

      return {
        success: true,
        newValue,
        oldValue: Math.max(0, newValue - increment),
      };
    } catch (error) {
      this.logger.error('Failed to increment hash field', error instanceof Error ? error : new Error(String(error)), {
        hashKey,
        field
      });
      return {
        success: false,
        error: error instanceof Error ? error.message : 'Unknown error',
      };
    }
  }

  /**
   * Batch atomic operations using Redis transaction
   */
  async batchUpdate(operations: Array<() => Promise<any>>): Promise<any[]> {
    const connection = await this.redis.getRawConnection();
    const multi = connection.multi();

    try {
      // Add all operations to transaction
      for (const operation of operations) {
        // Note: This is a simplified implementation
        // In practice, you'd need to adapt operations to work with Redis multi()
        await operation();
      }

      // Execute transaction
      const results = await multi.exec();

      if (results === null) {
        throw new Error('Transaction failed (watched key modified)');
      }

      return results.map((result, index) => {
        if (result[0]) {
          throw new Error(`Operation ${index} failed: ${result[0]}`);
        }
        return result[1];
      });

    } catch (error) {
      this.logger.error('Batch update failed', error instanceof Error ? error : new Error(String(error)));
      throw error;
    }
  }

  /**
   * Validates state structure and content
   */
  private isValidVersionedState(state: any): boolean {
    return (
      state &&
      typeof state === 'object' &&
      typeof state.version === 'number' &&
      typeof state.lastModified === 'number' &&
      typeof state.checksum === 'string' &&
      state.data !== undefined
    );
  }

  /**
   * Validates state content based on business rules
   */
  private validateState(state: any): StateValidationError[] {
    const errors: StateValidationError[] = [];

    // Add your business validation rules here
    if (state === null || state === undefined) {
      errors.push({
        field: 'root',
        message: 'State cannot be null or undefined',
        currentValue: state,
      });
    }

    // Example validation for specific state structures
    if (typeof state === 'object') {
      // Validate numeric fields
      Object.entries(state).forEach(([key, value]) => {
        if (key.includes('count') || key.includes('total')) {
          if (typeof value !== 'number' || value < 0) {
            errors.push({
              field: key,
              message: `${key} must be a non-negative number`,
              currentValue: value,
            });
          }
        }
      });
    }

    return errors;
  }

  /**
   * Calculates checksum for state integrity
   */
  private calculateChecksum(data: any): string {
    const crypto = require('crypto');
    const serialized = JSON.stringify(data, Object.keys(data).sort());
    return crypto.createHash('sha256').update(serialized).digest('hex');
  }

  /**
   * Cleanup expired locks
   */
  async cleanupExpiredLocks(): Promise<void> {
    const now = Date.now();
    const expiredLocks: string[] = [];

    for (const [lockKey, lock] of this.activeLocks.entries()) {
      if (now > lock.expiresAt) {
        expiredLocks.push(lockKey);
      }
    }

    for (const lockKey of expiredLocks) {
      const lock = this.activeLocks.get(lockKey)!;
      await this.releaseLock(lockKey, lock.value);
      this.logger.debug('Cleaned up expired lock', { lockKey });
    }
  }

  /**
   * Gets statistics about active locks
   */
  getLockStats(): {
    activeLocks: number;
    lockDetails: Array<{ key: string; expiresAt: number; timeToExpiry: number }>;
  } {
    const now = Date.now();
    const lockDetails = Array.from(this.activeLocks.entries()).map(([key, lock]) => ({
      key,
      expiresAt: lock.expiresAt,
      timeToExpiry: Math.max(0, lock.expiresAt - now),
    }));

    return {
      activeLocks: this.activeLocks.size,
      lockDetails,
    };
  }
}

// =============================================================================
// Global Instance and Factory Functions
// =============================================================================

let globalAtomicStateManager: AtomicStateManager | null = null;

/**
 * Gets the global atomic state manager instance
 */
export function getAtomicStateManager(): AtomicStateManager {
  if (!globalAtomicStateManager) {
    globalAtomicStateManager = new AtomicStateManager();
  }
  return globalAtomicStateManager;
}

/**
 * Creates a new atomic state manager instance with custom options
 */
export function createAtomicStateManager(options?: AtomicOperationOptions): AtomicStateManager {
  return new AtomicStateManager(options);
}

// =============================================================================
// Utility Functions
// =============================================================================

/**
 * Helper function for atomic state updates
 */
export async function updateStateAtomically<T = any>(
  key: string,
  updateFn: (currentState: T | null) => T | Promise<T>,
  options?: AtomicOperationOptions
): Promise<StateUpdateResult<T>> {
  const manager = getAtomicStateManager();
  return manager.updateState(key, updateFn, options);
}

/**
 * Helper function for distributed locking
 */
export async function withDistributedLock<T>(
  lockKey: string,
  operation: () => Promise<T>,
  lockTtlSeconds?: number
): Promise<T> {
  const manager = getAtomicStateManager();
  return manager.withLock(lockKey, operation, lockTtlSeconds);
}

/**
 * Helper function for atomic counter increment
 */
export async function incrementAtomicCounter(
  key: string,
  increment: number = 1,
  maxValue?: number
): Promise<CounterUpdateResult> {
  const manager = getAtomicStateManager();
  return manager.incrementCounter(key, increment, maxValue);
}

export default {
  AtomicStateManager,
  getAtomicStateManager,
  createAtomicStateManager,
  updateStateAtomically,
  withDistributedLock,
  incrementAtomicCounter,
};