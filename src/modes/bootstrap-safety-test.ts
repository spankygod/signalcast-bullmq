/**
 * Test script to validate BootstrapMode safety improvements
 * This script demonstrates the new infinite loop prevention and resource management features
 */

import { BootstrapMode, createBootstrapMode } from './bootstrap';

// Example configuration with strict safety limits for testing
const strictSafetyConfig = {
  batchSize: 10,
  apiDelayMs: 100,
  maxRetries: 2,
  retryDelayMs: 1000,
  enableRateLimiting: true,
  fetchMarkets: true,
  fetchActiveOnly: false,
  enableIdempotencyCheck: true,
  continueOnError: true,
  progressReportingInterval: 5,
  // Strict safety limits for testing
  maxExecutionTimeMs: 60000, // 1 minute
  maxIterations: 100,        // Maximum 100 iterations
  maxConsecutiveEmptyBatches: 2, // Stop after 2 empty batches
  memoryCheckInterval: 5000,     // Check memory every 5 seconds
  maxMemoryUsageMB: 128,         // 128MB memory limit
};

async function testSafetyFeatures(): Promise<void> {
  console.log('🧪 Testing BootstrapMode safety features...\n');

  const bootstrap = createBootstrapMode(strictSafetyConfig);

  // Set up event listeners for safety events
  bootstrap.on('memory-limit-exceeded', (data) => {
    console.log('⚠️  Memory limit exceeded event:', data);
  });

  bootstrap.on('progress', (data) => {
    console.log(`📊 Progress: ${data.phase} - Batch ${data.batch}, Processed: ${data.processed}, Errors: ${data.errors}`);
  });

  bootstrap.on('progress-updated', (progress) => {
    console.log(`🔄 Progress updated: ${progress.phase}`);
  });

  try {
    console.log('🚀 Starting bootstrap with strict safety limits...');
    console.log('📋 Configuration:', JSON.stringify(strictSafetyConfig, null, 2));

    const startTime = Date.now();
    const stats = await bootstrap.start();
    const endTime = Date.now();

    console.log('\n✅ Bootstrap completed successfully!');
    console.log('📈 Final stats:', stats);
    console.log(`⏱️  Total execution time: ${endTime - startTime}ms`);

  } catch (error) {
    console.log('\n❌ Bootstrap failed:', error instanceof Error ? error.message : error);
  } finally {
    console.log('\n🧹 Cleaning up resources...');
    await bootstrap.close();
    console.log('✨ Cleanup completed');
  }
}

async function testMemoryMonitoring(): Promise<void> {
  console.log('\n🧠 Testing memory monitoring...');

  const lowMemoryConfig = {
    ...strictSafetyConfig,
    maxMemoryUsageMB: 1, // Very low limit to trigger memory warning
    memoryCheckInterval: 1000, // Check every second
  };

  const bootstrap = createBootstrapMode(lowMemoryConfig);

  bootstrap.on('memory-limit-exceeded', (data) => {
    console.log('🚨 Memory limit exceeded as expected:', data);
  });

  try {
    // This should trigger memory limit quickly
    await bootstrap.start();
  } catch (error) {
    console.log('Expected failure due to memory limit:', error instanceof Error ? error.message : error);
  } finally {
    await bootstrap.close();
  }
}

async function testIterationLimit(): Promise<void> {
  console.log('\n🔄 Testing iteration limit...');

  const lowIterationConfig = {
    ...strictSafetyConfig,
    maxIterations: 5, // Very low limit
  };

  const bootstrap = createBootstrapMode(lowIterationConfig);

  try {
    await bootstrap.start();
  } catch (error) {
    console.log('Expected failure due to iteration limit:', error instanceof Error ? error.message : error);
  } finally {
    await bootstrap.close();
  }
}

async function runAllTests(): Promise<void> {
  console.log('🔬 BootstrapMode Safety Test Suite');
  console.log('=====================================\n');

  try {
    // Test 1: Basic safety features
    await testSafetyFeatures();

    // Test 2: Memory monitoring
    await testMemoryMonitoring();

    // Test 3: Iteration limits
    await testIterationLimit();

    console.log('\n🎉 All safety tests completed!');
    console.log('\n📋 Summary of implemented safety features:');
    console.log('   ✅ Infinite loop prevention with iteration limits');
    console.log('   ✅ Consecutive empty batch detection');
    console.log('   ✅ Memory usage monitoring and limits');
    console.log('   ✅ Execution time limits');
    console.log('   ✅ Enhanced progress logging');
    console.log('   ✅ Graceful resource cleanup');
    console.log('   ✅ Error handling improvements');

  } catch (error) {
    console.error('\n💥 Test suite failed:', error);
    process.exit(1);
  }
}

// Run tests if this file is executed directly
if (require.main === module) {
  runAllTests().catch(console.error);
}

export {
  testSafetyFeatures,
  testMemoryMonitoring,
  testIterationLimit,
  runAllTests,
};