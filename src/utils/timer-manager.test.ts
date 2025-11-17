/**
 * Timer Management System Test Suite
 *
 * Comprehensive tests for the timer management system to ensure:
 * - Proper timer creation and cleanup
 * - Leak detection and prevention
 * - Memory pressure handling
 * - Component isolation
 * - Error handling and resilience
 */

import { TimerManager } from './timer-manager';
import { getTimerManager, createTimer, createInterval, clearTimer, clearComponentTimers, shutdownTimerManager } from './timer-manager';

describe('TimerManager', () => {
  let timerManager: TimerManager;

  beforeEach(() => {
    // Create a fresh instance for each test
    timerManager = new TimerManager({
      enableLeakDetection: true,
      leakDetectionInterval: 1000, // Fast for testing
      maxTimerAge: 5000, // 5 seconds for testing
      maxActiveTimers: 10,
      enableStackTrace: false,
      enableMetrics: true,
      metricsInterval: 2000,
      cleanupOnMemoryPressure: true,
      memoryPressureThreshold: 50 * 1024 * 1024, // 50MB for testing
    });
  });

  afterEach(async () => {
    await timerManager.shutdown();
  });

  describe('Basic Timer Operations', () => {
    test('should create and execute timeout', (done) => {
      const handler = jest.fn();
      const timer = timerManager.setTimeout(handler, 100, 'test-component', 'test-timeout');

      expect(timer).toBeDefined();
      expect(handler).not.toHaveBeenCalled();

      setTimeout(() => {
        expect(handler).toHaveBeenCalledTimes(1);
        done();
      }, 150);
    });

    test('should create and execute interval', (done) => {
      const handler = jest.fn();
      const timer = timerManager.setInterval(handler, 100, 'test-component', 'test-interval');

      expect(timer).toBeDefined();

      setTimeout(() => {
        expect(handler).toHaveBeenCalledTimes(2); // Should execute twice in 200ms
        timerManager.clearInterval(timer);
        done();
      }, 250);
    });

    test('should create and execute immediate', (done) => {
      const handler = jest.fn();
      const immediate = timerManager.setImmediate(handler, 'test-component', 'test-immediate');

      expect(immediate).toBeDefined();

      setImmediate(() => {
        expect(handler).toHaveBeenCalledTimes(1);
        done();
      });
    });

    test('should clear timeout properly', () => {
      const handler = jest.fn();
      const timer = timerManager.setTimeout(handler, 1000, 'test-component', 'test-timeout');

      timerManager.clearTimeout(timer);

      // Handler should not be called after clearing
      setTimeout(() => {
        expect(handler).not.toHaveBeenCalled();
      }, 1500);
    });

    test('should clear interval properly', () => {
      const handler = jest.fn();
      const timer = timerManager.setInterval(handler, 100, 'test-component', 'test-interval');

      setTimeout(() => {
        timerManager.clearInterval(timer);
      }, 250);

      // Handler should be called exactly 2-3 times before clearing
      setTimeout(() => {
        expect(handler).toHaveBeenCalledTimes(3);
        // Should not be called again after clearing
        setTimeout(() => {
          expect(handler).toHaveBeenCalledTimes(3);
        }, 200);
      }, 300);
    });

    test('should clear immediate properly', () => {
      const handler = jest.fn();
      const immediate = timerManager.setImmediate(handler, 'test-component', 'test-immediate');

      timerManager.clearImmediate(immediate);

      // Handler should not be called after clearing
      setImmediate(() => {
        expect(handler).not.toHaveBeenCalled();
      });
    });
  });

  describe('Component Timer Management', () => {
    test('should clear all timers for a component', () => {
      const handler1 = jest.fn();
      const handler2 = jest.fn();
      const handler3 = jest.fn();

      // Create timers for different components
      const timer1 = timerManager.setTimeout(handler1, 1000, 'component-a', 'timer-1');
      const timer2 = timerManager.setInterval(handler2, 100, 'component-a', 'timer-2');
      const timer3 = timerManager.setTimeout(handler3, 1000, 'component-b', 'timer-3');

      timerManager.clearComponentTimers('component-a');

      // Component A timers should be cleared
      expect(timer1).toBeDefined();
      expect(timer2).toBeDefined();

      // Component B timer should remain
      setTimeout(() => {
        expect(handler1).not.toHaveBeenCalled();
        expect(handler2).not.toHaveBeenCalled();
        expect(handler3).toHaveBeenCalledTimes(1);
      }, 1500);
    });

    test('should track timers by component correctly', () => {
      const componentA = 'component-a';
      const componentB = 'component-b';

      timerManager.setTimeout(() => {}, 1000, componentA);
      timerManager.setInterval(() => {}, 100, componentA);
      timerManager.setTimeout(() => {}, 1000, componentB);

      const stats = timerManager.getStats();
      expect(stats.metrics.componentStats[componentA].created).toBe(2);
      expect(stats.metrics.componentStats[componentB].created).toBe(1);
    });
  });

  describe('Timer Limits and Error Handling', () => {
    test('should enforce maximum active timers limit', () => {
      const handler = jest.fn();

      // Create timers up to the limit
      for (let i = 0; i < 10; i++) {
        timerManager.setTimeout(handler, 10000, 'test-component', `timer-${i}`);
      }

      // Should throw when trying to create one more
      expect(() => {
        timerManager.setTimeout(handler, 10000, 'test-component', 'timer-exceed');
      }).toThrow('Maximum active timers limit reached');
    });

    test('should prevent timer creation during shutdown', async () => {
      await timerManager.shutdown();

      expect(() => {
        timerManager.setTimeout(() => {}, 1000, 'test-component');
      }).toThrow('TimerManager is shutting down, cannot create new timers');
    });

    test('should handle timer execution errors gracefully', (done) => {
      const errorHandler = jest.fn(() => {
        throw new Error('Test error');
      });

      const timer = timerManager.setTimeout(errorHandler, 100, 'test-component');

      setTimeout(() => {
        expect(errorHandler).toHaveBeenCalled();
        // Should not crash the timer manager
        const stats = timerManager.getStats();
        expect(stats.metrics.totalCreated).toBeGreaterThan(0);
        done();
      }, 200);
    });
  });

  describe('Metrics and Statistics', () => {
    test('should track timer metrics correctly', () => {
      const handler = jest.fn();

      timerManager.setTimeout(handler, 100, 'test-component');
      timerManager.setInterval(() => {}, 1000, 'test-component');

      const stats = timerManager.getStats();
      expect(stats.metrics.totalCreated).toBe(2);
      expect(stats.metrics.activeCount).toBe(2);
      expect(stats.metrics.maxActiveCount).toBe(2);
    });

    test('should update metrics when timers are cleared', () => {
      const handler = jest.fn();
      const timer = timerManager.setTimeout(handler, 1000, 'test-component');

      timerManager.clearTimeout(timer);

      const stats = timerManager.getStats();
      expect(stats.metrics.totalCleared).toBeGreaterThan(0);
    });

    test('should provide comprehensive timer information', () => {
      const component = 'test-component';
      const description = 'test-description';

      timerManager.setTimeout(() => {}, 1000, component, description);

      const stats = timerManager.getStats();
      const activeTimer = stats.activeTimers.find(t => t.component === component);

      expect(activeTimer).toBeDefined();
      expect(activeTimer!.component).toBe(component);
      expect(activeTimer!.description).toBe(description);
      expect(activeTimer!.type).toBe('timeout');
      expect(activeTimer!.isActive).toBe(true);
    });
  });

  describe('Health Check Functionality', () => {
    test('should perform health check successfully', () => {
      timerManager.setTimeout(() => {}, 1000, 'test-component');

      const healthCheck = timerManager.performHealthCheck();
      expect(healthCheck.isHealthy).toBe(true);
      expect(healthCheck.issues).toHaveLength(0);
      expect(healthCheck.stats.activeTimers).toBeGreaterThan(0);
    });

    test('should detect unhealthy conditions', () => {
      // Create many timers to trigger unhealthy condition
      for (let i = 0; i < 8; i++) {
        timerManager.setTimeout(() => {}, 10000, 'test-component');
      }

      const healthCheck = timerManager.performHealthCheck();

      // With our test config, this should be detected as unhealthy
      expect(healthCheck.isHealthy).toBe(false);
      expect(healthCheck.issues.length).toBeGreaterThan(0);
    });
  });

  describe('Memory Pressure Handling', () => {
    test('should detect memory pressure and cleanup', () => {
      // Mock high memory usage
      const originalMemoryUsage = process.memoryUsage;
      process.memoryUsage = () => ({
        rss: 100 * 1024 * 1024,
        heapTotal: 80 * 1024 * 1024,
        heapUsed: 60 * 1024 * 1024, // Above our 50MB threshold
        external: 10 * 1024 * 1024,
        arrayBuffers: 5 * 1024 * 1024,
      });

      // Create some old timers
      for (let i = 0; i < 5; i++) {
        timerManager.setTimeout(() => {}, 10000, 'test-component', `old-timer-${i}`);
      }

      // Force memory pressure check
      const statsBefore = timerManager.getStats();
      timerManager['performMemoryPressureCleanup']();
      const statsAfter = timerManager.getStats();

      expect(statsAfter.metrics.memoryPressureCleanups).toBeGreaterThan(statsBefore.metrics.memoryPressureCleanups);

      // Restore original memory usage function
      process.memoryUsage = originalMemoryUsage;
    });
  });

  describe('Leak Detection', () => {
    test('should detect and clean up leaked timers', (done) => {
      // Create a timer that will become "leaked" (old but active)
      const handler = jest.fn();
      timerManager.setTimeout(handler, 10000, 'leaky-component', 'leaked-timer');

      // Wait for timer to become old
      setTimeout(() => {
        // Trigger leak detection manually
        timerManager['detectTimerLeaks']();

        const stats = timerManager.getStats();
        expect(stats.metrics.leakDetectionCount).toBeGreaterThan(0);
        done();
      }, 6000); // Longer than our maxTimerAge of 5000ms
    }, 10000);
  });
});

describe('Global Timer Manager Functions', () => {
  beforeEach(() => {
    // Reset global instance
    delete require.cache[require.resolve('./timer-manager')];
  });

  test('should provide singleton timer manager', () => {
    const tm1 = getTimerManager();
    const tm2 = getTimerManager();

    expect(tm1).toBe(tm2);
  });

  test('should create timers using convenience functions', (done) => {
    const handler = jest.fn();

    const timer = createTimer(handler, 100, 'test-component', 'convenience-test');
    const interval = createInterval(() => {}, 1000, 'test-component');
    const immediate = createImmediate(() => {}, 'test-component');

    expect(timer).toBeDefined();
    expect(interval).toBeDefined();
    expect(immediate).toBeDefined();

    setTimeout(() => {
      expect(handler).toHaveBeenCalledTimes(1);
      clearTimer(timer);
      clearTimer(interval);
      done();
    }, 150);
  });

  test('should clear component timers using convenience function', () => {
    const handler = jest.fn();

    createTimer(handler, 1000, 'convenience-component');
    createInterval(() => {}, 1000, 'convenience-component');

    clearComponentTimers('convenience-component');

    setTimeout(() => {
      expect(handler).not.toHaveBeenCalled();
    }, 1500);
  });

  test('should shutdown global timer manager', async () => {
    const tm = getTimerManager();
    await shutdownTimerManager();

    expect(() => {
      createTimer(() => {}, 1000, 'test-component');
    }).toThrow();
  });
});

describe('Integration Tests', () => {
  test('should handle complex timer scenarios', (done) => {
    const timerManager = new TimerManager({
      maxActiveTimers: 20,
      enableLeakDetection: false, // Disable for predictable test behavior
    });

    const handlers = {
      timeout1: jest.fn(),
      timeout2: jest.fn(),
      interval: jest.fn(),
    };

    try {
      // Create multiple timers
      const timer1 = timerManager.setTimeout(handlers.timeout1, 100, 'integration-test', 'timeout-1');
      const timer2 = timerManager.setTimeout(handlers.timeout2, 200, 'integration-test', 'timeout-2');
      const interval = timerManager.setInterval(handlers.interval, 50, 'integration-test', 'interval');

      // Clear one timer early
      setTimeout(() => {
        timerManager.clearTimeout(timer1);
      }, 50);

      // Check intermediate state
      setTimeout(() => {
        expect(handlers.timeout1).not.toHaveBeenCalled(); // Cleared
        expect(handlers.interval).toHaveBeenCalledTimes(2); // Should run 2 times
      }, 150);

      // Check final state
      setTimeout(() => {
        expect(handlers.timeout1).not.toHaveBeenCalled();
        expect(handlers.timeout2).toHaveBeenCalledTimes(1);
        expect(handlers.interval).toHaveBeenCalledTimes(4);

        // Clean up
        timerManager.clearInterval(interval);

        // Verify cleanup
        setTimeout(() => {
          const stats = timerManager.getStats();
          expect(stats.metrics.activeCount).toBe(0);

          timerManager.shutdown().then(done);
        }, 100);
      }, 300);
    } catch (error) {
      timerManager.shutdown().then(() => done(error as Error));
    }
  }, 5000);
});

// Performance Test
describe('Performance Tests', () => {
  test('should handle high timer volume efficiently', async () => {
    const timerManager = new TimerManager({
      maxActiveTimers: 1000,
      enableLeakDetection: false,
      enableMetrics: false, // Disable for performance
    });

    const startTime = Date.now();
    const timerCount = 100;

    // Create many timers
    const timers = [];
    for (let i = 0; i < timerCount; i++) {
      const timer = timerManager.setTimeout(() => {}, 1000 + i, 'perf-test');
      timers.push(timer);
    }

    const creationTime = Date.now() - startTime;

    // Clear all timers
    const clearStartTime = Date.now();
    for (const timer of timers) {
      timerManager.clearTimeout(timer);
    }
    const clearTime = Date.now() - clearStartTime;

    // Performance assertions
    expect(creationTime).toBeLessThan(1000); // Should create 100 timers in < 1s
    expect(clearTime).toBeLessThan(500); // Should clear 100 timers in < 0.5s

    const stats = timerManager.getStats();
    expect(stats.metrics.activeCount).toBe(0);

    await timerManager.shutdown();
  });
});