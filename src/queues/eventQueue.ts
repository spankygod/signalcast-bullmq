import { Queue } from "bullmq";
import { getRedisConnection } from "../redis/connection";

export const eventQueue = new Queue("signalcast_event", {
  connection: getRedisConnection() as any,
});
