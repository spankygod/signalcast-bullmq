import { eventQueue } from "../queues/eventQueue";

export const enqueueEvent = async (id: string) => {
  await eventQueue.add("event-fetch", { id });
};
