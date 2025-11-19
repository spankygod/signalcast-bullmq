/**
 * Simple Express server with dashboard
 * Provides a web interface to monitor the ingestion system
 */

import express from 'express';
import { createComponentLogger } from './utils/logger';
import { queueManager } from './config/bullmq';
import { IngestionController, createIngestionController } from './services/ingestion.controller';
import { redisManager } from './config/redis';

const logger = createComponentLogger('server');
const app = express();
const PORT = parseInt(process.env.PORT || '3000', 10);

let ingestionController: IngestionController | null = null;

// Serve static files and middleware
app.use(express.static('public'));
app.use(express.json());

// CORS headers
app.use((req, res, next) => {
  res.header('Access-Control-Allow-Origin', '*');
  res.header('Access-Control-Allow-Methods', 'GET, OPTIONS');
  res.header('Access-Control-Allow-Headers', 'Content-Type');
  next();
});

// Dashboard route
app.get('/', async (req, res) => {
  try {
    const healthData = await getHealthData();
    const queueData = await getQueueData();
    const ingestionData = await getIngestionData();
    const workerData = await getWorkerData();

    // Debug: Log queue data structure for main route
    logger.debug('Main route queue data:', {
      type: typeof queueData,
      keys: Object.keys(queueData),
      sample: JSON.stringify(queueData, null, 2).substring(0, 300)
    });

    const html = generateDashboardHTML(healthData, queueData, ingestionData, workerData);
    res.send(html);
  } catch (error) {
    logger.error('Dashboard error:', error as Error);
    res.send(generateErrorHTML(error as Error));
  }
});

// API endpoint for real-time data
app.get('/api/dashboard', async (req, res) => {
  try {
    const [healthData, queueData, ingestionData, workerData] = await Promise.all([
      getHealthData(),
      getQueueData(),
      getIngestionData(),
      getWorkerData()
    ]);

    // Debug: Log queue data structure
    logger.debug('Dashboard queue data:', {
      type: typeof queueData,
      isArray: Array.isArray(queueData),
      keys: Object.keys(queueData),
      sample: JSON.stringify(queueData, null, 2).substring(0, 500)
    });

    res.json({
      health: healthData,
      queues: queueData,
      ingestion: ingestionData,
      workers: workerData,
      timestamp: new Date().toISOString()
    });
  } catch (error) {
    logger.error('Dashboard API error:', error as Error);
    res.status(500).json({ error: 'Failed to get dashboard data' });
  }
});

// Health endpoints (already implemented in health.ts)
app.get('/health', async (req, res) => {
  try {
    const healthData = await getHealthData();
    res.json({
      status: healthData.status,
      timestamp: Date.now(),
      uptime: process.uptime(),
      ...healthData
    });
  } catch (error) {
    res.status(503).json({
      status: 'unhealthy',
      error: (error as Error).message
    });
  }
});

app.get('/ready', (req, res) => {
  res.json({
    status: 'ready',
    timestamp: Date.now()
  });
});

app.get('/live', (req, res) => {
  res.json({
    status: 'alive',
    timestamp: Date.now(),
    uptime: process.uptime()
  });
});

// Worker control endpoints
app.get('/api/workers', async (req, res) => {
  try {
    const controller = await waitForIngestionController(5000);
    if (!controller) {
      return res.status(503).json({ error: 'Ingestion controller not available' });
    }

    const workerStatus = controller.getWorkerStatus();
    res.json({
      success: true,
      workers: workerStatus,
      timestamp: new Date().toISOString()
    });
  } catch (error) {
    logger.error('Failed to get worker status:', error as Error);
    res.status(500).json({ error: 'Failed to get worker status' });
  }
});

app.post('/api/workers/start/:type', async (req, res) => {
  try {
    const controller = await waitForIngestionController(5000);
    if (!controller) {
      return res.status(503).json({ error: 'Ingestion controller not available' });
    }

    const { type } = req.params;

    if (type === 'events') {
      await controller.startEventsWorker();
    } else if (type === 'markets') {
      await controller.startMarketsWorker();
    } else if (type === 'all') {
      await controller.startEventsWorker();
      await controller.startMarketsWorker();
    } else {
      return res.status(400).json({ error: 'Invalid worker type. Use events, markets, or all' });
    }

    res.json({
      success: true,
      message: `${type} worker(s) started successfully`,
      timestamp: new Date().toISOString()
    });
  } catch (error) {
    logger.error('Failed to start worker:', error as Error);
    res.status(500).json({ error: error instanceof Error ? error.message : 'Failed to start worker' });
  }
});

app.post('/api/workers/stop/:type', async (req, res) => {
  try {
    const controller = await waitForIngestionController(5000);
    if (!controller) {
      return res.status(503).json({ error: 'Ingestion controller not available' });
    }

    const { type } = req.params;

    if (type === 'events') {
      await controller.stopEventsWorker();
    } else if (type === 'markets') {
      await controller.stopMarketsWorker();
    } else if (type === 'all') {
      await controller.stopEventsWorker();
      await controller.stopMarketsWorker();
    } else {
      return res.status(400).json({ error: 'Invalid worker type. Use events, markets, or all' });
    }

    res.json({
      success: true,
      message: `${type} worker(s) stopped successfully`,
      timestamp: new Date().toISOString()
    });
  } catch (error) {
    logger.error('Failed to stop worker:', error as Error);
    res.status(500).json({ error: error instanceof Error ? error.message : 'Failed to stop worker' });
  }
});

async function getHealthData() {
  const memUsage = process.memoryUsage();
  const uptime = process.uptime();

  return {
    status: 'healthy',
    uptime: Math.floor(uptime),
    memory: {
      used: Math.round(memUsage.heapUsed / 1024 / 1024),
      total: Math.round(memUsage.heapTotal / 1024 / 1024),
      external: Math.round(memUsage.external / 1024 / 1024),
      percentage: Math.round((memUsage.heapUsed / memUsage.heapTotal) * 100)
    },
    pid: process.pid,
    nodeVersion: process.version,
    platform: process.platform
  };
}

async function getQueueData() {
  try {
    // Add a small delay to ensure queues are initialized
    await new Promise(resolve => setTimeout(resolve, 1000));

    // Get all queue stats from the global queue manager
    const queueStats = await queueManager.getAllQueueStats();

    logger.debug('Queue stats retrieved:', {
      queueCount: Object.keys(queueStats).length,
      queueNames: Object.keys(queueStats),
      statsSample: JSON.stringify(queueStats, null, 2).substring(0, 500)
    });

    // Check if any queue data was returned
    if (Object.keys(queueStats).length === 0) {
      logger.warn('No queues registered with global queue manager - checking Redis for BullMQ keys');

      // Try to count actual BullMQ keys in Redis
      let redisKeyCount = 0;
      let redisKeySample: string[] = [];
      try {
        const redis = redisManager.getGeneralConnection();
        const keys = await redis.keys('bull:*');
        redisKeyCount = keys.length;
        redisKeySample = keys.slice(0, 10); // Show first 10 keys as sample
        logger.info(`Found ${redisKeyCount} BullMQ keys in Redis`);
      } catch (redisError) {
        logger.error('Failed to count Redis keys:', redisError);
      }

      // Try to get more detailed information about the queue manager state
      try {
        const detailedMetrics = await queueManager.getDetailedMetrics();
        logger.info('Queue manager detailed metrics:', {
          system: detailedMetrics.system,
          queueCount: detailedMetrics.system.totalQueues,
          workerCount: detailedMetrics.system.totalWorkers
        });
      } catch (metricsError) {
        logger.error('Failed to get detailed queue metrics:', metricsError instanceof Error ? metricsError : new Error(String(metricsError)));
      }

      return {
        error: redisKeyCount > 0 ? 'Queues exist but not registered with QueueManager' : 'No queues initialized',
        message: redisKeyCount > 0
          ? `Found ${redisKeyCount} BullMQ keys in Redis but queues not properly registered. This may indicate a queue registration issue.`
          : 'Queues may still be starting up. Try refreshing in a moment.',
        timestamp: new Date().toISOString(),
        redisKeyCount,
        redisKeySample,
        debugInfo: {
          queueManagerState: 'available',
          registeredQueues: Object.keys(queueStats),
          redisKeyCount,
          suggestion: redisKeyCount > 0
            ? 'Queues exist in Redis but aren\'t registered with QueueManager - check application logs for registration errors'
            : 'Check if ingestion controller has started and initialized queues'
        }
      };
    }

    // Validate queue stats structure
    const validQueueStats: Record<string, any> = {};
    for (const [queueName, stats] of Object.entries(queueStats)) {
      if (typeof stats === 'object' && stats !== null && !('error' in stats)) {
        validQueueStats[queueName] = stats;
      } else {
        logger.warn(`Invalid stats for queue ${queueName}:`, stats);
      }
    }

    if (Object.keys(validQueueStats).length === 0) {
      return {
        error: 'No valid queue statistics available',
        message: 'All queues returned errors or invalid data.',
        timestamp: new Date().toISOString(),
        debugInfo: {
          originalStats: queueStats,
          queueCount: Object.keys(queueStats).length
        }
      };
    }

    return validQueueStats;
  } catch (error) {
    logger.error('Failed to get queue stats:', error instanceof Error ? error : new Error(String(error)));
    return {
      error: 'Failed to get queue stats',
      message: error instanceof Error ? error.message : 'Unknown error',
      timestamp: new Date().toISOString(),
      debugInfo: {
        errorType: error instanceof Error ? error.constructor.name : 'Unknown',
        stack: error instanceof Error ? error.stack : undefined
      }
    };
  }
}

async function getIngestionData() {
  try {
    // Wait for ingestion controller to be available
    const controller = await waitForIngestionController(5000); // Wait up to 5 seconds

    if (!controller) {
      return {
        status: 'not_initialized',
        mode: 'waiting_for_controller',
        isRunning: false,
        error: 'Ingestion controller not yet initialized (timed out after 5 seconds)'
      };
    }

    // Get comprehensive stats using the public getStats() method
    let stats, state;
    try {
      stats = await ingestionController.getStats();
      state = stats.state;
    } catch (error) {
      logger.error('Failed to get ingestion stats:', error as Error);
      return {
        status: 'error',
        mode: 'error_getting_stats',
        isRunning: false,
        error: `Failed to get ingestion stats: ${(error as Error).message}`
      };
    }

    // Get recent logs (last 50 lines) - this is simplified for now
    const recentLogs = [
      { timestamp: new Date().toISOString(), level: 'info', message: `System running in ${state.mode} mode` }
    ];

    // Add bootstrap progress if available
    if (stats.modeStats.bootstrap) {
      const bootstrapStats = stats.modeStats.bootstrap;
      if (bootstrapStats.progress) {
        recentLogs.push({
          timestamp: new Date().toISOString(),
          level: 'info',
          message: `Bootstrap: ${bootstrapStats.progress.phase} - ${bootstrapStats.progress.processedEvents || 0} events, ${bootstrapStats.progress.processedMarkets || 0} markets`
        });
      }
    }

    // Add live mode status if available
    if (stats.modeStats.live) {
      const liveStats = stats.modeStats.live;
      recentLogs.push({
        timestamp: new Date().toISOString(),
        level: 'info',
        message: `Live mode: ${liveStats.connected ? 'Connected' : 'Disconnected'} - ${liveStats.messagesReceived || 0} messages`
      });
    }

    return {
      status: state.isRunning ? 'running' : 'stopped',
      mode: state.mode,
      isRunning: state.isRunning,
      startedAt: state.startedAt,
      recentLogs: recentLogs.slice(0, 10),
      lastUpdate: new Date().toISOString(),
      stats: stats
    };
  } catch (error) {
    logger.error('Failed to get ingestion data:', error as Error);
    return { status: 'error', error: (error as Error).message };
  }
}

async function getWorkerData() {
  try {
    const detailedMetrics = await queueManager.getDetailedMetrics();

    return {
      totalWorkers: detailedMetrics.system.totalWorkers,
      isShuttingDown: detailedMetrics.system.isShuttingDown,
      workers: detailedMetrics.workers,
      timestamp: new Date().toISOString()
    };
  } catch (error) {
    logger.error('Failed to get worker data:', error instanceof Error ? error : new Error(String(error)));
    return {
      totalWorkers: 0,
      isShuttingDown: false,
      workers: {},
      error: error instanceof Error ? error.message : 'Unknown error',
      timestamp: new Date().toISOString()
    };
  }
}

function generateDashboardHTML(health: any, queues: any, ingestion: any, workers: any) {
  return `
<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>SignalCast BullMQ Dashboard</title>
    <style>
        * {
            margin: 0;
            padding: 0;
            box-sizing: border-box;
        }

        body {
            font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif;
            background: linear-gradient(135deg, #667eea 0%, #764ba2 100%);
            min-height: 100vh;
            color: #333;
        }

        .container {
            max-width: 1200px;
            margin: 0 auto;
            padding: 20px;
        }

        .header {
            background: rgba(255, 255, 255, 0.95);
            backdrop-filter: blur(10px);
            padding: 20px;
            border-radius: 12px;
            margin-bottom: 20px;
            box-shadow: 0 8px 32px rgba(0, 0, 0, 0.1);
        }

        .header h1 {
            color: #2c3e50;
            font-size: 2rem;
            margin-bottom: 10px;
        }

        .status {
            display: inline-block;
            padding: 6px 12px;
            border-radius: 20px;
            font-size: 0.8rem;
            font-weight: 600;
            text-transform: uppercase;
            letter-spacing: 0.5px;
        }

        .status.healthy {
            background: #10b981;
            color: white;
        }

        .status.running {
            background: #3b82f6;
            color: white;
        }

        .status.stopped {
            background: #ef4444;
            color: white;
        }

        .status.error {
            background: #f59e0b;
            color: white;
        }

        .grid {
            display: grid;
            grid-template-columns: repeat(auto-fit, minmax(300px, 1fr));
            gap: 20px;
            margin-bottom: 20px;
        }

        .card {
            background: rgba(255, 255, 255, 0.95);
            backdrop-filter: blur(10px);
            padding: 20px;
            border-radius: 12px;
            box-shadow: 0 8px 32px rgba(0, 0, 0, 0.1);
        }

        .card h2 {
            color: #2c3e50;
            margin-bottom: 15px;
            font-size: 1.2rem;
            display: flex;
            align-items: center;
            gap: 8px;
        }

        .metric {
            display: flex;
            justify-content: space-between;
            padding: 8px 0;
            border-bottom: 1px solid #e5e7eb;
        }

        .metric:last-child {
            border-bottom: none;
        }

        .metric-label {
            color: #6b7280;
            font-size: 0.9rem;
        }

        .metric-value {
            font-weight: 600;
            color: #1f2937;
        }

        /* Worker Status Styles */
        .worker-section {
            padding: 16px;
            text-align: center;
        }

        .worker-count {
            display: flex;
            flex-direction: column;
            align-items: center;
            margin-bottom: 12px;
        }

        .worker-count.success .metric-value {
            color: #10b981;
        }

        .worker-count.critical .metric-value {
            color: #ef4444;
        }

        .worker-status {
            font-size: 0.9rem;
            font-weight: 500;
        }

        .worker-controls {
            margin-top: 12px;
            display: flex;
            gap: 8px;
            flex-wrap: wrap;
            justify-content: center;
        }

        .worker-btn {
            padding: 8px 16px;
            border: none;
            border-radius: 6px;
            font-size: 0.85rem;
            font-weight: 500;
            cursor: pointer;
            transition: all 0.2s ease;
            min-width: 120px;
        }

        .worker-btn:hover {
            transform: translateY(-1px);
            box-shadow: 0 4px 12px rgba(0, 0, 0, 0.15);
        }

        .worker-btn:active {
            transform: translateY(0);
        }

        .start-btn {
            background: #10b981;
            color: white;
        }

        .start-btn:hover {
            background: #059669;
        }

        .start-all-btn {
            background: #3b82f6;
            color: white;
        }

        .start-all-btn:hover {
            background: #2563eb;
        }

        .stop-btn {
            background: #ef4444;
            color: white;
        }

        .stop-btn:hover {
            background: #dc2626;
        }

        .stop-all-btn {
            background: #f59e0b;
            color: white;
        }

        .stop-all-btn:hover {
            background: #d97706;
        }

        .error-section {
            background: rgba(239, 68, 68, 0.1);
            border: 1px solid rgba(239, 68, 68, 0.3);
            border-radius: 8px;
            padding: 15px;
            margin-top: 15px;
        }

        .error-section h3 {
            color: #dc2626;
            margin-bottom: 10px;
            font-size: 1rem;
        }

        .error-message {
            color: #991b1b;
            font-family: 'Courier New', monospace;
            font-size: 0.9rem;
            background: rgba(255, 255, 255, 0.8);
            padding: 10px;
            border-radius: 4px;
            overflow-x: auto;
        }

        .log-entry {
            padding: 8px;
            margin: 4px 0;
            border-radius: 4px;
            font-family: 'Courier New', monospace;
            font-size: 0.85rem;
            background: rgba(0, 0, 0, 0.05);
        }

        .log-entry.info {
            border-left: 4px solid #3b82f6;
        }

        .log-entry.error {
            border-left: 4px solid #ef4444;
            background: rgba(239, 68, 68, 0.05);
        }

        .timestamp {
            color: #6b7280;
            font-size: 0.8rem;
        }

        .refresh-btn {
            background: #3b82f6;
            color: white;
            border: none;
            padding: 8px 16px;
            border-radius: 6px;
            cursor: pointer;
            font-size: 0.9rem;
            margin-left: 10px;
        }

        .refresh-btn:hover {
            background: #2563eb;
        }

        .auto-refresh {
            display: flex;
            align-items: center;
            gap: 8px;
            margin-left: auto;
        }

        .auto-refresh input {
            margin-right: 5px;
        }

        @keyframes pulse {
            0%, 100% { opacity: 1; }
            50% { opacity: 0.5; }
        }

        .loading {
            animation: pulse 2s infinite;
        }

        .progress-bar {
            width: 100%;
            height: 8px;
            background: #e5e7eb;
            border-radius: 4px;
            overflow: hidden;
            margin: 10px 0;
        }

        .progress-fill {
            height: 100%;
            background: #10b981;
            transition: width 0.3s ease;
        }
    </style>
</head>
<body>
    <div class="container">
        <div class="header">
            <h1>🚀 SignalCast BullMQ Dashboard</h1>
            <div style="display: flex; align-items: center;">
                <div>
                    <strong style="color: #374151;">System:</strong>
                    <span class="status ${health.status}" style="margin-left: 8px;">${health.status}</span>
                </div>
                <div style="margin-left: 20px;">
                    <strong style="color: #374151;">Ingestion:</strong>
                    <span class="status ${ingestion.isRunning ? 'running' : 'stopped'}" style="margin-left: 8px;">
                        ${ingestion.isRunning ? '● Active' : '● Idle'}
                    </span>
                </div>
                <div class="auto-refresh">
                    <input type="checkbox" id="autoRefresh" checked>
                    <label for="autoRefresh">Auto-refresh (5s)</label>
                    <button class="refresh-btn" onclick="location.reload()">Refresh Now</button>
                </div>
            </div>
            <div style="margin-top: 10px; font-size: 0.9rem; color: #6b7280;">
                ${ingestion.isRunning ?
                    `🔄 Ingestion is active in ${ingestion.mode} mode` :
                    ingestion.mode === 'waiting_for_controller' ?
                    `⏳ Waiting for ingestion system to initialize...` :
                    ingestion.mode === 'error_getting_stats' ?
                    `⚠️ Error getting ingestion status` :
                    `💤 Ingestion is idle - no data processing currently active`
                }
            </div>
        </div>

        <div class="grid">
            <div class="card">
                <h2>💻 System Health</h2>
                <div class="metric">
                    <span class="metric-label">Uptime</span>
                    <span class="metric-value">${formatUptime(health.uptime)}</span>
                </div>
                <div class="metric">
                    <span class="metric-label">Memory Usage</span>
                    <span class="metric-value">${health.memory.used}MB / ${health.memory.total}MB (${health.memory.percentage}%)</span>
                </div>
                <div class="progress-bar">
                    <div class="progress-fill" style="width: ${Math.min(health.memory.percentage, 100)}%"></div>
                </div>
                <div class="metric">
                    <span class="metric-label">External Memory</span>
                    <span class="metric-value">${health.memory.external}MB</span>
                </div>
                <div class="metric">
                    <span class="metric-label">Process ID</span>
                    <span class="metric-value">${health.pid}</span>
                </div>
                <div class="metric">
                    <span class="metric-label">Node.js Version</span>
                    <span class="metric-value">${health.nodeVersion}</span>
                </div>
            </div>

            <div class="card">
                <h2>🔄 Ingestion Status</h2>
                <div class="metric">
                    <span class="metric-label">Current State</span>
                    <span class="metric-value">
                        <span class="status ${ingestion.isRunning ? 'running' : 'stopped'}">
                            ${ingestion.isRunning ? '🔄 Processing Data' : '💤 Idle'}
                        </span>
                    </span>
                </div>
                <div class="metric">
                    <span class="metric-label">Mode</span>
                    <span class="metric-value">${ingestion.mode}</span>
                </div>
                <div class="metric">
                    <span class="metric-label">Description</span>
                    <span class="metric-value" style="font-size: 0.9rem; color: #6b7280;">
                        ${ingestion.mode === 'bootstrap' ? '📥 Fetching historical data' :
                          ingestion.mode === 'live' ? '📡 Real-time WebSocket updates' :
                          ingestion.mode === 'hybrid' ? '📥📡 Bootstrap + Live mode' :
                          ingestion.mode === 'disabled' ? '❌ Ingestion disabled' :
                          ingestion.mode === 'waiting_for_controller' ? '⏳ Waiting for ingestion system to start' :
                          ingestion.mode === 'error_getting_stats' ? '⚠️ Error getting ingestion status' :
                          '🤔 Unknown mode'}
                    </span>
                </div>
                ${ingestion.error ? `
                <div class="metric">
                    <span class="metric-label">Error</span>
                    <span class="metric-value" style="font-size: 0.8rem; color: #ef4444;">
                        ${ingestion.error}
                    </span>
                </div>
                ` : ''}
                ${ingestion.startedAt ? `
                <div class="metric">
                    <span class="metric-label">Started At</span>
                    <span class="metric-value">${formatTimestamp(ingestion.startedAt)}</span>
                </div>
                ` : ''}
                <div class="metric">
                    <span class="metric-label">Last Update</span>
                    <span class="metric-value">${formatTimestamp(ingestion.lastUpdate)}</span>
                </div>
            </div>

            <div class="card">
                <h2>📊 Queue Status</h2>
                ${function() {
                    try {
                        // Check if queues is an object with queue data
                        const queueNames = Object.keys(queues);
                        if (queueNames.length === 0) {
                            return '<p style="color: #6b7280;">No queue data available - queues may still be initializing</p>';
                        }

                        // Check if we have a global error object
                        if (queues.error) {
                            return `
                                <div class="error-section">
                                    <h3>❌ Queue System Error</h3>
                                    <div class="error-message">${queues.error}</div>
                                    ${queues.message ? `<div style="margin-top: 8px; font-size: 0.85rem; color: #6b7280;">${queues.message}</div>` : ''}
                                    ${queues.timestamp ? `<div style="margin-top: 5px; font-size: 0.75rem; color: #9ca3af;">${formatTimestamp(queues.timestamp)}</div>` : ''}
                                </div>
                            `;
                        }

                        // Generate HTML for each queue
                        return queueNames.map(queueName => {
                            const queueData = queues[queueName];

                            // Skip if queueData looks like error properties
                            if (queueName === 'error' || queueName === 'message' || queueName === 'timestamp') {
                                return '';
                            }

                            return `
                                <h4 style="margin: 15px 0 10px 0; color: #374151;">${queueName}</h4>
                                ${queueData && typeof queueData === 'object' && queueData.error ?
                                    `<div class="error-section">
                                        <h3>❌ Queue Error</h3>
                                        <div class="error-message">${queueData.error}</div>
                                        ${queueData.message ? `<div style="margin-top: 8px; font-size: 0.85rem; color: #6b7280;">${queueData.message}</div>` : ''}
                                    </div>` :
                                    queueData && typeof queueData === 'object' ?
                                        `<div class="metric">
                                            <span class="metric-label">Waiting</span>
                                            <span class="metric-value">${queueData.waiting || 0}</span>
                                        </div>
                                        <div class="metric">
                                            <span class="metric-label">Active</span>
                                            <span class="metric-value">${queueData.active || 0}</span>
                                        </div>
                                        <div class="metric">
                                            <span class="metric-label">Completed</span>
                                            <span class="metric-value">${queueData.completed || 0}</span>
                                        </div>
                                        <div class="metric">
                                            <span class="metric-label">Failed</span>
                                            <span class="metric-value">${queueData.failed || 0}</span>
                                        </div>
                                        <div class="metric">
                                            <span class="metric-label">Total Jobs</span>
                                            <span class="metric-value">${(queueData.waiting || 0) + (queueData.active || 0) + (queueData.completed || 0) + (queueData.failed || 0)}</span>
                                        </div>` :
                                        `<div style="color: #6b7280; font-style: italic;">No data available for ${queueName}</div>`
                                }
                            `;
                        }).join('');
                    } catch (error) {
                        return `<p style="color: #ef4444;">Error rendering queue data: ${error}</p>`;
                    }
                }()}
            </div>
        </div>

        <div class="card">
            <h2>👷 Worker Status</h2>
            ${function() {
                try {
                    if (workers.error) {
                        return `
                            <div class="error-section">
                                <h3>❌ Worker Error</h3>
                                <div class="error-message">${workers.error}</div>
                            </div>
                        `;
                    }

                    if (workers.totalWorkers === 0) {
                        return `
                            <div class="worker-section">
                                <div class="worker-count critical">
                                    <span class="metric-value">${workers.totalWorkers}</span>
                                    <span class="metric-label">Workers Running</span>
                                </div>
                                <div class="worker-status">
                                    <span style="color: #ef4444;">❌ No workers are running!</span>
                                    <div style="margin-top: 12px; font-size: 0.85rem; color: #6b7280;">
                                        Start workers manually using the controls below:
                                    </div>
                                    <div class="worker-controls" style="margin-top: 12px; display: flex; gap: 8px; flex-wrap: wrap; justify-content: center;">
                                        <button onclick="startWorker('events')" class="worker-btn start-btn">
                                            🚀 Start Events Worker
                                        </button>
                                        <button onclick="startWorker('markets')" class="worker-btn start-btn">
                                            🚀 Start Markets Worker
                                        </button>
                                        <button onclick="startWorker('all')" class="worker-btn start-all-btn">
                                            🚀 Start All Workers
                                        </button>
                                    </div>
                                </div>
                            </div>
                        `;
                    }

                    let workerHtml = `
                        <div class="worker-count ${workers.totalWorkers > 0 ? 'success' : 'critical'}">
                            <span class="metric-value">${workers.totalWorkers}</span>
                            <span class="metric-label">Workers Running</span>
                        </div>
                        <div class="worker-status">
                            <span style="color: ${workers.totalWorkers > 0 ? '#10b981' : '#ef4444'};">
                                ${workers.totalWorkers > 0 ? '✅ Workers are running' : '❌ No workers running'}
                            </span>
                            ${workers.isShuttingDown ? '<span style="color: #f59e0b; margin-left: 8px;">⚠️ Shutting down</span>' : ''}
                        </div>
                        ${workers.totalWorkers > 0 ? `
                        <div class="worker-controls" style="margin-top: 12px; display: flex; gap: 8px; flex-wrap: wrap; justify-content: center;">
                            <button onclick="stopWorker('events')" class="worker-btn stop-btn">
                                ⏹️ Stop Events Worker
                            </button>
                            <button onclick="stopWorker('markets')" class="worker-btn stop-btn">
                                ⏹️ Stop Markets Worker
                            </button>
                            <button onclick="stopWorker('all')" class="worker-btn stop-all-btn">
                                ⏹️ Stop All Workers
                            </button>
                        </div>
                        ` : ''}
                    `;

                    if (workers.workers && Object.keys(workers.workers).length > 0) {
                        workerHtml += '<div style="margin-top: 12px; font-size: 0.9rem;">';
                        workerHtml += '<h4 style="margin-bottom: 8px;">Worker Details:</h4>';

                        for (const [workerName, workerInfo] of Object.entries(workers.workers)) {
                            const status = (workerInfo as any).registered ? 'success' : 'critical';
                            const statusIcon = (workerInfo as any).registered ? '✅' : '❌';
                            const statusText = (workerInfo as any).registered ? 'Registered' : 'Not Registered';

                            workerHtml += `
                                <div class="worker-item" style="display: flex; justify-content: space-between; align-items: center; padding: 4px 8px; margin: 2px 0; background: #f9fafb; border-radius: 4px;">
                                    <span>${workerName}</span>
                                    <span style="color: ${(workerInfo as any).registered ? '#10b981' : '#ef4444'};">
                                        ${statusIcon} ${statusText}
                                    </span>
                                </div>
                            `;
                        }
                        workerHtml += '</div>';
                    }

                    return workerHtml;
                } catch (error) {
                    return '<div class="error-section">Error displaying worker data</div>';
                }
            }()}
        </div>

        <div class="card">
            <h2>📝 Recent Activity</h2>
            ${ingestion.recentLogs && ingestion.recentLogs.length > 0 ?
                ingestion.recentLogs.map((log: any) => `
                    <div class="log-entry ${log.level}">
                        <span class="timestamp">${formatTimestamp(log.timestamp)}</span>
                        <span>${log.message}</span>
                    </div>
                `).join('') :
                '<p style="color: #6b7280;">No recent activity logged</p>'
            }
        </div>

        ${queues.error || ingestion.error ? `
        <div class="card">
            <h2>⚠️ Errors & Issues</h2>
            ${queues.error ? `
                <div class="error-section">
                    <h3>Queue Error</h3>
                    <div class="error-message">${queues.error}</div>
                </div>
            ` : ''}
            ${ingestion.error ? `
                <div class="error-section">
                    <h3>Ingestion Error</h3>
                    <div class="error-message">${ingestion.error}</div>
                </div>
            ` : ''}
        </div>
        ` : ''}
    </div>

    <script>
        // Auto-refresh functionality
        const autoRefreshCheckbox = document.getElementById('autoRefresh');

        function refreshPage() {
            if (autoRefreshCheckbox && autoRefreshCheckbox.checked) {
                setTimeout(() => {
                    location.reload();
                }, 5000);
            }
        }

        // Worker control functions
        async function startWorker(type) {
            const button = event.target;
            const originalText = button.textContent;
            button.textContent = '⏳ Starting...';
            button.disabled = true;

            try {
                const response = await fetch('/api/workers/start/' + type, {
                    method: 'POST',
                    headers: {
                        'Content-Type': 'application/json'
                    }
                });

                const result = await response.json();

                if (result.success) {
                    button.textContent = '✅ Started!';
                    setTimeout(() => {
                        refreshPage();
                    }, 1500);
                } else {
                    button.textContent = '❌ Error';
                    button.style.background = '#ef4444';
                    setTimeout(() => {
                        button.textContent = originalText;
                        button.disabled = false;
                        button.style.background = '';
                    }, 3000);
                }
            } catch (error) {
                console.error('Failed to start worker:', error);
                button.textContent = '❌ Failed';
                button.style.background = '#ef4444';
                setTimeout(() => {
                    button.textContent = originalText;
                    button.disabled = false;
                    button.style.background = '';
                }, 3000);
            }
        }

        async function stopWorker(type) {
            const button = event.target;
            const originalText = button.textContent;
            button.textContent = '⏳ Stopping...';
            button.disabled = true;

            try {
                const response = await fetch('/api/workers/stop/' + type, {
                    method: 'POST',
                    headers: {
                        'Content-Type': 'application/json'
                    }
                });

                const result = await response.json();

                if (result.success) {
                    button.textContent = '✅ Stopped!';
                    setTimeout(() => {
                        refreshPage();
                    }, 1500);
                } else {
                    button.textContent = '❌ Error';
                    button.style.background = '#ef4444';
                    setTimeout(() => {
                        button.textContent = originalText;
                        button.disabled = false;
                        button.style.background = '';
                    }, 3000);
                }
            } catch (error) {
                console.error('Failed to stop worker:', error);
                button.textContent = '❌ Failed';
                button.style.background = '#ef4444';
                setTimeout(() => {
                    button.textContent = originalText;
                    button.disabled = false;
                    button.style.background = '';
                }, 3000);
            }
        }

        refreshPage();
    </script>
</body>
</html>`;
}

function generateErrorHTML(error: Error) {
  return `
<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>Dashboard Error</title>
    <style>
        body {
            font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif;
            background: linear-gradient(135deg, #ef4444 0%, #dc2626 100%);
            min-height: 100vh;
            display: flex;
            align-items: center;
            justify-content: center;
            color: white;
            margin: 0;
            padding: 20px;
        }
        .error-container {
            background: rgba(0, 0, 0, 0.2);
            backdrop-filter: blur(10px);
            padding: 40px;
            border-radius: 12px;
            box-shadow: 0 8px 32px rgba(0, 0, 0, 0.3);
            max-width: 600px;
            text-align: center;
        }
        .error-title {
            font-size: 2rem;
            margin-bottom: 20px;
        }
        .error-message {
            background: rgba(0, 0, 0, 0.3);
            padding: 20px;
            border-radius: 8px;
            font-family: 'Courier New', monospace;
            font-size: 0.9rem;
            margin: 20px 0;
        }
        .retry-btn {
            background: white;
            color: #dc2626;
            border: none;
            padding: 12px 24px;
            border-radius: 6px;
            cursor: pointer;
            font-size: 1rem;
            font-weight: 600;
        }
        .retry-btn:hover {
            background: #f3f4f6;
        }
    </style>
</head>
<body>
    <div class="error-container">
        <h1 class="error-title">⚠️ Dashboard Error</h1>
        <p>Unable to load dashboard data. The application may still be running.</p>
        <div class="error-message">${error.message}</div>
        <button class="retry-btn" onclick="location.reload()">Retry</button>
    </div>
</body>
</html>`;
}

function formatUptime(seconds: number): string {
  const hours = Math.floor(seconds / 3600);
  const minutes = Math.floor((seconds % 3600) / 60);
  const secs = Math.floor(seconds % 60);

  if (hours > 0) {
    return `${hours}h ${minutes}m ${secs}s`;
  } else if (minutes > 0) {
    return `${minutes}m ${secs}s`;
  } else {
    return `${secs}s`;
  }
}

function formatTimestamp(timestamp: string): string {
  return new Date(timestamp).toLocaleString();
}

// Function to set the ingestion controller for dashboard access
export function setIngestionController(controller: IngestionController) {
  ingestionController = controller;
  logger.info('Ingestion controller set for dashboard');
}

// Function to wait for ingestion controller to be available
async function waitForIngestionController(maxWaitMs = 10000): Promise<IngestionController | null> {
  const startTime = Date.now();

  while (!ingestionController && (Date.now() - startTime) < maxWaitMs) {
    await new Promise(resolve => setTimeout(resolve, 500));
  }

  return ingestionController;
}

export async function startServer() {
  try {
    logger.info('Starting dashboard server...');

    // Ingestion controller will be initialized by the main application
    // Dashboard will show status once the main app starts it
    logger.info('Dashboard server ready - waiting for ingestion controller initialization');

    const server = app.listen(PORT, '0.0.0.0', () => {
      logger.info(`Dashboard server running on http://0.0.0.0:${PORT}`);
      logger.info(`Visit http://159.203.138.174:${PORT} to view the dashboard`);
    });

    // Handle graceful shutdown
    process.on('SIGTERM', () => {
      logger.info('Received SIGTERM, shutting down gracefully...');
      server.close(() => {
        logger.info('Dashboard server stopped');
      });
    });

    process.on('SIGINT', () => {
      logger.info('Received SIGINT, shutting down gracefully...');
      server.close(() => {
        logger.info('Dashboard server stopped');
      });
    });

    return server;
  } catch (error) {
    logger.error('Failed to start dashboard server:', error as Error);
    throw error;
  }
}

export default startServer;