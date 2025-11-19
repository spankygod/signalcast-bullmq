/**
 * Structured logging utility with Pino
 * Provides production-ready logging with multiple levels, error context, and performance monitoring
 */

import pino, { Logger, Level, LoggerOptions } from 'pino';

// Import Node.js modules
import * as os from 'os';
import { createLoggingConfig } from '../config/env';
import type { LoggingConfig } from '../types';

// =============================================================================
// Types and Interfaces
// =============================================================================

export interface LogContext {
  [key: string]: any;
  requestId?: string;
  userId?: string;
  jobId?: string;
  correlationId?: string;
  component?: string;
  action?: string;
  duration?: number;
  error?: Error;
  statusCode?: number;
}

export interface PerformanceMetrics {
  operation: string;
  duration: number;
  metadata?: Record<string, any>;
}

export interface LogEntry {
  level: Level;
  time: number;
  pid: number;
  hostname: string;
  msg: string;
  context?: LogContext;
  error?: {
    type: string;
    message: string;
    stack: string;
  };
  performance?: PerformanceMetrics;
}

// =============================================================================
// Logger Configuration
// =============================================================================

/**
 * Creates Pino logger options based on configuration
 */
function createLoggerOptions(config: LoggingConfig): LoggerOptions {
  const baseOptions: LoggerOptions = {
    level: config.level,
    timestamp: config.timestamp ? pino.stdTimeFunctions.isoTime : false,
    formatters: {
      level: (label: string) => ({ level: label }),
      log: (object: any) => {
        // Remove potentially sensitive data from logs
        const sanitized = { ...object };

        // Remove sensitive fields
        const sensitiveFields = ['password', 'token', 'secret', 'key', 'auth'];
        sensitiveFields.forEach(field => {
          if (sanitized[field]) {
            sanitized[field] = '[REDACTED]';
          }
        });

        return sanitized;
      },
    },
    base: {
      pid: process.pid,
      hostname: os.hostname(),
      service: 'signalcast-bullmq',
      version: process.env.npm_package_version || '1.0.0',
    },
  };

  // Add pretty printing for development
  if (config.prettyPrint && process.env.NODE_ENV === 'development') {
    // Check if we should use colors (TTY detection + config)
    const shouldUseColors = config.cliColors &&
      process.stdout.isTTY &&
      process.env.NO_COLOR !== '1';

    return {
      ...baseOptions,
      transport: {
        target: 'pino-pretty',
        options: {
          colorize: shouldUseColors,
          colorizeObjects: shouldUseColors,
          translateTime: 'HH:MM:ss Z',
          ignore: 'pid,hostname',
          messageFormat: shouldUseColors ? '{msg} {context.jobId}' : '{msg} {context.jobId}',
          customColors: shouldUseColors ? 'err:red,warn:yellow,info:green,debug:gray,fatal:bold red' : undefined,
          customPrettifiers: shouldUseColors ? {
            time: (timestamp: string) => `\x1b[34m${timestamp}\x1b[0m`, // Blue timestamps
            level: (label: string) => {
              const colors: Record<string, string> = {
                'INFO': '\x1b[32mINFO\x1b[0m',     // Green for success/info
                'WARN': '\x1b[33mWARN\x1b[0m',     // Yellow for warnings
                'ERROR': '\x1b[31mERROR\x1b[0m',   // Red for errors
                'FATAL': '\x1b[1;31mFATAL\x1b[0m', // Bold red for fatal
                'DEBUG': '\x1b[90mDEBUG\x1b[0m',   // Gray for debug
                'TRACE': '\x1b[37mTRACE\x1b[0m'    // Dim white for trace
              };
              return colors[label] || label;
            }
          } : undefined,
        },
      },
    };
  }

  // Add file logging if enabled
  if (config.file?.enabled) {
    return baseOptions; // Simplified for compatibility
  }

  return baseOptions;
}

// =============================================================================
// Logger Class
// =============================================================================

export class AppLogger {
  private logger: Logger;
  private config: LoggingConfig;

  constructor(config?: LoggingConfig) {
    this.config = config || createLoggingConfig();
    this.logger = pino(createLoggerOptions(this.config));
  }

  /**
   * Creates a child logger with additional context
   */
  child(context: LogContext): AppLogger {
    const childLogger = this.logger.child(context);
    const newLogger = Object.create(AppLogger.prototype);
    newLogger.logger = childLogger;
    newLogger.config = this.config;
    return newLogger;
  }

  /**
   * Logs a trace message
   */
  trace(message: string, context?: LogContext): void {
    if (context) {
      this.logger.trace({ context }, message);
    } else {
      this.logger.trace(message);
    }
  }

  /**
   * Logs a debug message
   */
  debug(message: string, context?: LogContext): void {
    if (context) {
      this.logger.debug({ context }, message);
    } else {
      this.logger.debug(message);
    }
  }

  /**
   * Logs an info message
   */
  info(message: string, context?: LogContext): void {
    if (context) {
      this.logger.info({ context }, message);
    } else {
      this.logger.info(message);
    }
  }

  /**
   * Logs a warning message
   */
  warn(message: string, context?: LogContext): void {
    if (context) {
      this.logger.warn({ context }, message);
    } else {
      this.logger.warn(message);
    }
  }

  /**
   * Logs an error message with full error context
   */
  error(message: string, error?: Error | LogContext, additionalContext?: LogContext): void {
    if (error instanceof Error) {
      const errorContext = {
        error: {
          type: error.constructor.name,
          message: error.message,
          stack: error.stack,
        },
        ...additionalContext,
      };
      this.logger.error(errorContext, message);
    } else {
      const context = { ...error, ...additionalContext };
      this.logger.error({ context }, message);
    }
  }

  /**
   * Logs a fatal error message
   */
  fatal(message: string, error?: Error, context?: LogContext): void {
    if (error) {
      const errorContext = {
        error: {
          type: error.constructor.name,
          message: error.message,
          stack: error.stack,
        },
        ...context,
      };
      this.logger.fatal(errorContext, message);
    } else {
      this.logger.fatal({ context }, message);
    }
  }

  /**
   * Performance logging - measures and logs operation duration
   */
  async measurePerformance<T>(
    operation: string,
    fn: () => Promise<T>,
    metadata?: Record<string, any>
  ): Promise<T> {
    const startTime = Date.now();

    try {
      this.debug(`Starting operation: ${operation}`, {
        operation,
        metadata,
        startTime,
      });

      const result = await fn();
      const duration = Date.now() - startTime;

      this.info(`Operation completed successfully: ${operation}`, {
        performance: {
          operation,
          duration,
          metadata,
        },
      });

      return result;
    } catch (error) {
      const duration = Date.now() - startTime;

      this.error(`Operation failed: ${operation}`, error instanceof Error ? error : new Error(String(error)), {
        performance: {
          operation,
          duration,
          metadata,
        },
      });

      throw error;
    }
  }

  /**
   * Synchronous performance measurement
   */
  measureSyncPerformance<T>(
    operation: string,
    fn: () => T,
    metadata?: Record<string, any>
  ): T {
    const startTime = Date.now();

    try {
      this.debug(`Starting sync operation: ${operation}`, {
        operation,
        metadata,
        startTime,
      });

      const result = fn();
      const duration = Date.now() - startTime;

      this.info(`Sync operation completed successfully: ${operation}`, {
        performance: {
          operation,
          duration,
          metadata,
        },
      });

      return result;
    } catch (error) {
      const duration = Date.now() - startTime;

      this.error(`Sync operation failed: ${operation}`, error instanceof Error ? error : new Error(String(error)), {
        performance: {
          operation,
          duration,
          metadata,
        },
      });

      throw error;
    }
  }

  /**
   * Creates a performance timer for manual measurement
   */
  startTimer(operation: string, metadata?: Record<string, any>): {
    operation: string;
    startTime: number;
    metadata?: Record<string, any>;
    end: (additionalContext?: LogContext) => number;
  } {
    const startTime = Date.now();

    this.debug(`Timer started: ${operation}`, {
      operation,
      metadata,
      startTime,
    });

    return {
      operation,
      startTime,
      metadata,
      end: (additionalContext?: LogContext) => {
        const duration = Date.now() - startTime;

        this.info(`Timer ended: ${operation}`, {
          performance: {
            operation,
            duration,
            metadata: { ...metadata, ...additionalContext },
          },
        });

        return duration;
      },
    };
  }

  /**
   * Logs HTTP request/response
   */
  logHttpRequest(
    method: string,
    url: string,
    statusCode: number,
    duration: number,
    requestSize?: number,
    responseSize?: number,
    context?: LogContext
  ): void {
    this.info(`HTTP ${method} ${url} - ${statusCode}`, {
      context: {
        ...context,
        http: {
          method,
          url,
          statusCode,
          duration,
          requestSize,
          responseSize,
        },
      },
    });
  }

  /**
   * Logs database operations
   */
  logDatabaseOperation(
    operation: string,
    table: string,
    duration: number,
    affectedRows?: number,
    context?: LogContext
  ): void {
    this.debug(`DB ${operation} on ${table}`, {
      context: {
        ...context,
        database: {
          operation,
          table,
          duration,
          affectedRows,
        },
      },
    });
  }

  /**
   * Logs queue operations
   */
  logQueueOperation(
    operation: string,
    queueName: string,
    jobId?: string,
    duration?: number,
    context?: LogContext
  ): void {
    this.info(`Queue ${operation}: ${queueName}`, {
      context: {
        ...context,
        queue: {
          operation,
          queueName,
          jobId,
          duration,
        },
      },
    });
  }

  /**
   * Gets the underlying Pino logger instance
   */
  getRawLogger(): Logger {
    return this.logger;
  }

  /**
   * Updates log level at runtime
   */
  setLevel(level: string): void {
    this.logger.level = level;
  }

  /**
   * Gets current log level
   */
  getLevel(): string {
    return this.logger.level;
  }

  /**
   * Checks if a level is enabled
   */
  isLevelEnabled(level: string): boolean {
    return this.logger.isLevelEnabled(level as any);
  }
}

// =============================================================================
// Global Logger Instance
// =============================================================================

// Create the default logger instance
export const logger = new AppLogger();

// Create a logger factory for creating loggers with different configurations
export const createLogger = (config?: LoggingConfig): AppLogger => {
  return new AppLogger(config);
};

// =============================================================================
// Utility Functions
// =============================================================================

/**
 * Creates a logger with component context
 */
export const createComponentLogger = (component: string): AppLogger => {
  return logger.child({ component });
};

/**
 * Creates a logger with request context
 */
export const createRequestLogger = (requestId: string, userId?: string): AppLogger => {
  return logger.child({ requestId, userId });
};

/**
 * Creates a logger with job context
 */
export const createJobLogger = (jobId: string, jobType?: string): AppLogger => {
  return logger.child({ jobId, jobType, component: 'queue' });
};

/**
 * Decorator for automatic performance logging
 */
export function logPerformance(operation?: string, metadata?: Record<string, any>) {
  return function (target: any, propertyName: string, descriptor: PropertyDescriptor) {
    const method = descriptor.value;
    const operationName = operation || `${target.constructor.name}.${propertyName}`;

    descriptor.value = async function (...args: any[]) {
      return logger.measurePerformance(
        operationName,
        () => method.apply(this, args),
        metadata
      );
    };

    return descriptor;
  };
}

/**
 * Decorator for error logging
 */
export function logErrors(message?: string) {
  return function (target: any, propertyName: string, descriptor: PropertyDescriptor) {
    const method = descriptor.value;
    const errorMessage = message || `Error in ${target.constructor.name}.${propertyName}`;

    descriptor.value = async function (...args: any[]) {
      try {
        return await method.apply(this, args);
      } catch (error) {
        logger.error(errorMessage, error instanceof Error ? error : new Error(String(error)), {
          method: propertyName,
          class: target.constructor.name,
          args: args.length, // Log argument count, not the actual args to avoid sensitive data
        });
        throw error;
      }
    };

    return descriptor;
  };
}

// =============================================================================
// Log Stream for External Services
// =============================================================================

/**
 * Creates a readable stream of logs for external services
 */
export const createLogStream = () => {
  return process.stdout; // Simplified for compatibility
};

/**
 * Creates a stream for specific log levels
 */
export const createLevelStream = (level: string) => {
  return pino.multistream([
    { level, stream: process.stdout },
  ]);
};

// =============================================================================
// Export
// =============================================================================

export default logger;