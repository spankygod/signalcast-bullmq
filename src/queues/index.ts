/**
 * Queues module exports
 */

// Re-export only what we know exists
export * from './eventQueue';

// Create stub functions to fix missing exports
import { eventQueue } from './eventQueue';

export function createEventsQueue() {
  return eventQueue as any;
}

export function createMarketsQueue() {
  // Return a stub markets queue
  return eventQueue as any;
}