import { Queue } from "bullmq";
import { redis } from "../redis/connection";

export const eventQueue = new Queue("signalcast_event", {
  connection: redis,
});
