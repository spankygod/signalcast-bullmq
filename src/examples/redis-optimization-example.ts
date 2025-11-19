/**
 * Redis Optimization Example
 * Demonstrates how to use the new non-blocking Redis utilities for optimal performance
 */

import { createRedisClient } from '../config/redis';
import { createIdempotencyManager } from '../utils/idempotency';
import { createRedisCleanupManager, CleanupProgressReporter } from '../utils/redis-cleanup';
import { createRedisPerformanceMonitor } from '../utils/redis-performance-monitor';
import { createRedisOperationsOptimizer, OptimizedRedisClient } from '../utils/redis-operations-optimizer';
import { logger } from '../utils/logger';

async function demonstrateRedisOptimizations(): Promise<void> {
  console.log('🚀 Redis Optimization Example');
  console.log('============================\n');

  // Create a Redis connection
  const redis = createRedisClient();
  await redis.connect();

  try {
    // 1. Performance Monitoring
    console.log('1. Setting up Performance Monitoring');
    console.log('------------------------------------');

    const performanceMonitor = createRedisPerformanceMonitor(redis, {
      enabled: true,
      sampleRate: 1.0,
      thresholds: {
        warningLatencyMs: 50,
        criticalLatencyMs: 200,
        errorRateThreshold: 0.05,
        slowQueryThresholdMs: 100,
      },
      healthCheckIntervalMs: 30000,
    });

    // Monitor some operations
    await performanceMonitor.monitorOperation(
      () => redis.set('example:perf:test', 'value1'),
      'SET',
      ['example:perf:test', 'value1']
    );

    await performanceMonitor.monitorOperation(
      () => redis.get('example:perf:test'),
      'GET',
      ['example:perf:test']
    );

    const metrics = performanceMonitor.getMetrics();
    console.log('Performance Metrics:', {
      totalOperations: metrics.totalOperations,
      averageLatencyMs: metrics.averageLatencyMs.toFixed(2),
      slowQueriesCount: metrics.slowQueries.length,
    });

    // 2. Non-blocking Cleanup Operations
    console.log('\n2. Non-blocking Cleanup Operations');
    console.log('----------------------------------');

    // Create some test data
    const testData = Array.from({ length: 50 }, (_, i) => ({
      key: `test:idempotency:${i}`,
      value: JSON.stringify({
        status: 'completed',
        createdAt: Date.now() - (4000000), // 46+ minutes ago (expired for 1hr TTL)
        updatedAt: Date.now() - (4000000),
      }),
    }));

    // Use pipeline for bulk operations
    const pipeline = redis.pipeline();
    testData.forEach(({ key, value }) => {
      pipeline.setex(key, 3600, value); // 1 hour TTL
    });
    await pipeline.exec();

    console.log(`Created ${testData.length} test records for cleanup demo`);

    const cleanupManager = createRedisCleanupManager(redis, {
      batchSize: 10,
      maxConcurrency: 3,
      timeoutMs: 30000,
    });

    // Progress reporter for cleanup
    const progressReporter = new CleanupProgressReporter(2000); // Report every 2 seconds
    const progressCallback = progressReporter.createCallback('Test Cleanup');

    // Perform cleanup with progress tracking
    const cleanupResult = await cleanupManager.cleanupIdempotencyRecords(
      'test:idempotency:',
      3600, // 1 hour TTL
      {
        progressCallback,
        dryRun: false,
      }
    );

    console.log('Cleanup Results:', {
      deletedCount: cleanupResult.deletedCount,
      totalScanned: cleanupResult.totalScanned,
      elapsedTime: `${cleanupResult.elapsedTimeMs}ms`,
      errorCount: cleanupResult.errorCount,
    });

    // 3. Optimized Operations with Pipelining
    console.log('\n3. Optimized Operations with Pipelining');
    console.log('---------------------------------------');

    const operationsOptimizer = createRedisOperationsOptimizer(redis, {
      enablePipelining: true,
      batchSize: 20,
      batchTimeoutMs: 5,
      enableMetrics: true,
    });

    // Simulate multiple concurrent operations
    const operations = Array.from({ length: 100 }, (_, i) => async () => {
      const key = `optimized:test:${i}`;
      await operationsOptimizer.set(key, `value${i}`);
      return await operationsOptimizer.get(key);
    });

    console.log('Executing 100 optimized operations...');
    const startTime = Date.now();

    const results = await Promise.all(operations.map(op => op()));
    const optimizedTime = Date.now() - startTime;

    const optimizerMetrics = operationsOptimizer.getMetrics();
    console.log('Optimized Operations Results:', {
      operationCount: results.length,
      totalTime: `${optimizedTime}ms`,
      averageOpTime: `${(optimizedTime / results.length).toFixed(2)}ms`,
      pipelineEfficiency: optimizerMetrics.pipelineEfficiency.toFixed(2),
      successfulOperations: optimizerMetrics.successfulOperations,
    });

    // 4. Optimized Redis Client
    console.log('\n4. Optimized Redis Client');
    console.log('------------------------');

    const optimizedClient = new OptimizedRedisClient(redis, {
      enablePipelining: true,
      batchSize: 50,
      batchTimeoutMs: 10,
    });

    // Test optimized client operations
    console.log('Testing optimized client operations...');

    const clientStartTime = Date.now();

    // Batch SET operations
    await optimizedClient.mset(
      Array.from({ length: 50 }, (_, i) => [`client:test:${i}`, `client_value${i}`])
        .reduce((acc, [k, v]) => ({ ...acc, [k]: v }), {})
    );

    // Batch GET operations
    const mgetKeys = Array.from({ length: 50 }, (_, i) => `client:test:${i}`);
    const clientResults = await optimizedClient.mget(mgetKeys);

    const clientTime = Date.now() - clientStartTime;
    const clientMetrics = optimizedClient.getMetrics();

    console.log('Optimized Client Results:', {
      keysRetrieved: clientResults.length,
      allValuesFound: clientResults.every(result => result !== null),
      totalTime: `${clientTime}ms`,
      averageLatency: `${clientMetrics.averageOperationLatencyMs.toFixed(2)}ms`,
    });

    // 5. Health Check
    console.log('\n5. Health Check and Performance Analysis');
    console.log('----------------------------------------');

    const healthCheck = await performanceMonitor.performHealthCheck();
    console.log('Health Check Status:', healthCheck.status);
    console.log('Recommendations:', healthCheck.recommendations);

    const performanceReport = performanceMonitor.getPerformanceReport();
    console.log('Performance Report:', {
      totalOperations: performanceReport.summary.totalOperations,
      errorRate: `${(performanceReport.errorAnalysis.errorRate * 100).toFixed(2)}%`,
      avgLatency: `${performanceReport.summary.averageLatencyMs.toFixed(2)}ms`,
      p95Latency: `${performanceReport.summary.p95LatencyMs.toFixed(2)}ms`,
      recommendations: performanceReport.recommendations,
    });

    // 6. Non-blocking SCAN vs blocking KEYS comparison
    console.log('\n6. Non-blocking SCAN vs blocking KEYS');
    console.log('--------------------------------------');

    // Create some test keys for comparison
    const scanTestKeys = Array.from({ length: 200 }, (_, i) => `scan:test:${i}`);
    const scanPipeline = redis.pipeline();
    scanTestKeys.forEach((key, index) => {
      scanPipeline.set(key, `scan_value_${index}`);
    });
    await scanPipeline.exec();

    // Measure SCAN performance (non-blocking)
    console.log('Measuring SCAN performance...');
    const scanStartTime = Date.now();

    const scanKeys = [];
    let cursor = '0';
    do {
      const [nextCursor, keys] = await redis.scan(cursor, 'MATCH', 'scan:test:*', 'COUNT', 50);
      cursor = nextCursor;
      scanKeys.push(...keys);
    } while (cursor !== '0');

    const scanTime = Date.now() - scanStartTime;

    // Measure KEYS performance (blocking) - with warning
    console.log('Measuring KEYS performance (blocking)...');
    const keysStartTime = Date.now();

    const keysResults = await redis.keys('scan:test:*'); // This will show a deprecation warning

    const keysTime = Date.now() - keysStartTime;

    console.log('Performance Comparison:', {
      scan: {
        keysFound: scanKeys.length,
        time: `${scanTime}ms`,
        nonBlocking: true,
      },
      keys: {
        keysFound: keysResults.length,
        time: `${keysTime}ms`,
        blocking: true,
        warning: 'KEYS blocks Redis server - use SCAN instead',
      },
    });

    // Cleanup test data
    const cleanupPipeline = redis.pipeline();
    scanTestKeys.forEach(key => {
      cleanupPipeline.del(key);
    });
    await cleanupPipeline.exec();

    console.log('\n✅ All Redis optimization demonstrations completed successfully!');

  } catch (error) {
    console.error('❌ Error during Redis optimization demo:', error);
    throw error;
  } finally {
    await redis.quit();
    console.log('\n🔌 Redis connection closed');
  }
}

// Performance comparison functions
async function compareBlockingVsNonBlocking(): Promise<void> {
  console.log('\n📊 Performance Comparison: Blocking vs Non-blocking');
  console.log('==================================================');

  const redis = createRedisClient();
  await redis.connect();

  try {
    // Prepare test data
    const testKeys = Array.from({ length: 1000 }, (_, i) => `perf:test:${i}`);
    const setupPipeline = redis.pipeline();
    testKeys.forEach(key => {
      setupPipeline.set(key, 'test_value');
    });
    await setupPipeline.exec();

    // Test non-blocking operations
    console.log('Testing non-blocking operations...');
    const nonBlockingStart = Date.now();

    // Use optimized operations
    const optimizer = createRedisOperationsOptimizer(redis, {
      enablePipelining: true,
      batchSize: 100,
    });

    const nonBlockingPromises = testKeys.slice(0, 100).map(key =>
      optimizer.get(key)
    );
    await Promise.all(nonBlockingPromises);

    const nonBlockingTime = Date.now() - nonBlockingStart;

    // Test blocking operations
    console.log('Testing blocking operations...');
    const blockingStart = Date.now();

    // Direct Redis operations
    const blockingPromises = testKeys.slice(0, 100).map(key =>
      redis.get(key)
    );
    await Promise.all(blockingPromises);

    const blockingTime = Date.now() - blockingStart;

    console.log('Performance Results:', {
      nonBlocking: {
        time: `${nonBlockingTime}ms`,
        avgPerOp: `${(nonBlockingTime / 100).toFixed(2)}ms`,
        pipelined: true,
      },
      blocking: {
        time: `${blockingTime}ms`,
        avgPerOp: `${(blockingTime / 100).toFixed(2)}ms`,
        pipelined: false,
      },
      improvement: `${((blockingTime - nonBlockingTime) / blockingTime * 100).toFixed(1)}%`,
    });

    // Cleanup
    const cleanupPipeline = redis.pipeline();
    testKeys.forEach(key => {
      cleanupPipeline.del(key);
    });
    await cleanupPipeline.exec();

  } finally {
    await redis.quit();
  }
}

// Main execution
async function main(): Promise<void> {
  try {
    await demonstrateRedisOptimizations();
    await compareBlockingVsNonBlocking();

    console.log('\n🎉 All Redis optimization examples completed!');
    console.log('\nKey Takeaways:');
    console.log('1. Use SCAN instead of KEYS to avoid blocking Redis');
    console.log('2. Implement pipelining for bulk operations');
    console.log('3. Use performance monitoring to identify bottlenecks');
    console.log('4. Implement regular cleanup with cursor-based operations');
    console.log('5. Use optimized clients for better performance');

  } catch (error) {
    console.error('❌ Example failed:', error);
    process.exit(1);
  }
}

// Run the example if this file is executed directly
if (require.main === module) {
  main().catch(error => {
    console.error('Fatal error:', error);
    process.exit(1);
  });
}

export {
  demonstrateRedisOptimizations,
  compareBlockingVsNonBlocking,
};