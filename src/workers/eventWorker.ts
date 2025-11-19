import { Worker } from "bullmq";
import { redis } from "../redis/connection";

export const eventWorker = new Worker(
  "signalcast_event",
  async (job) => {
    console.log("processing job:", job.data);
  },
  {
    connection: redis as any,
    concurrency: 5,
  }
);
