const { client, pubClient } = require('../config/redis');
const Task = require('../models/task.model');

const QUEUE_KEY = 'task:queue';
const CACHE_PREFIX = 'task:status:';
const TTL = parseInt(process.env.TASK_TTL || '45', 10);

/**
 * Enqueue a task by pushing its ID to the Redis list.
 */
const enqueueTask = async (taskId) => {
  try {
    await client.rPush(QUEUE_KEY, taskId.toString());
    console.log(`Task ${taskId} enqueued successfully`);
  } catch (err) {
    console.error(`Failed to enqueue task ${taskId}:`, err);
    throw err;
  }
};

/**
 * Cache task status in Redis.
 */
const cacheTaskStatus = async (task) => {
  try {
    const key = `${CACHE_PREFIX}${task.id}`;
    await client.set(key, JSON.stringify(task), { EX: TTL });
  } catch (err) {
    console.error(`Failed to cache status for task ${task.id}:`, err);
  }
};

/**
 * Publish task update via Redis Pub/Sub.
 */
const publishTaskUpdate = async (task) => {
  try {
    await pubClient.publish('task:updates', JSON.stringify(task));
  } catch (err) {
    console.error(`Failed to publish update for task ${task.id}:`, err);
  }
};

/**
 * Process a single task.
 */
const processTask = async (taskId, workerId) => {
  console.log(`[Worker ${workerId}] Processing task: ${taskId}`);

  try {
    // 1. Transition task to 'processing' and increment attempt atomically
    const task = await Task.findOneAndUpdate(
      { _id: taskId, status: { $in: ['pending', 'processing'] } },
      { 
        $set: { status: 'processing' },
        $inc: { attempts: 1 } 
      },
      { new: true }
    );

    if (!task) {
      console.log(`[Worker ${workerId}] Task ${taskId} is either already completed/failed or does not exist. Skipping.`);
      return;
    }

    // Cache current processing state and publish update
    await cacheTaskStatus(task);
    await publishTaskUpdate(task);

    // 2. Simulate processing delay (random 2-5 seconds)
    const delayMs = Math.floor(Math.random() * (5000 - 2000 + 1)) + 2000;
    console.log(`[Worker ${workerId}] Task ${taskId} processing for ${delayMs}ms (Attempt ${task.attempts}/${task.maxAttempts})...`);
    await new Promise((resolve) => setTimeout(resolve, delayMs));

    // 3. Simulate random failure (~30%)
    const isFailed = Math.random() < 0.3;

    if (isFailed) {
      console.log(`[Worker ${workerId}] Task ${taskId} simulated execution FAILURE.`);

      if (task.attempts < task.maxAttempts) {
        // Retry logic: set back to pending and re-enqueue
        const retryingTask = await Task.findByIdAndUpdate(
          taskId,
          { 
            status: 'pending',
            result: { error: `Attempt ${task.attempts} failed. Retrying...`, failedAt: new Date() }
          },
          { new: true }
        );

        console.log(`[Worker ${workerId}] Re-enqueuing task ${taskId} for attempt ${task.attempts + 1}`);
        await cacheTaskStatus(retryingTask);
        await publishTaskUpdate(retryingTask);
        await enqueueTask(taskId);
      } else {
        // Fail permanently after max attempts
        const failedTask = await Task.findByIdAndUpdate(
          taskId,
          { 
            status: 'failed',
            result: { error: `Task failed after maximum of ${task.maxAttempts} attempts.`, failedAt: new Date() }
          },
          { new: true }
        );

        console.log(`[Worker ${workerId}] Task ${taskId} has EXHAUSTED all retries. Marked as FAILED.`);
        await cacheTaskStatus(failedTask);
        await publishTaskUpdate(failedTask);
      }
    } else {
      // Success
      console.log(`[Worker ${workerId}] Task ${taskId} completed SUCCESSFULLY.`);
      const completedTask = await Task.findByIdAndUpdate(
        taskId,
        { 
          status: 'completed',
          result: { message: `Task processed successfully on attempt ${task.attempts}`, completedAt: new Date() }
        },
        { new: true }
      );

      await cacheTaskStatus(completedTask);
      await publishTaskUpdate(completedTask);
    }
  } catch (err) {
    console.error(`[Worker ${workerId}] Error processing task ${taskId}:`, err);
    // If database or redis query failed mid-execution, set back to pending to allow retry
    try {
      const resetTask = await Task.findOneAndUpdate(
        { _id: taskId, status: 'processing' },
        { status: 'pending' },
        { new: true }
      );
      if (resetTask) {
        await cacheTaskStatus(resetTask);
        await publishTaskUpdate(resetTask);
        await enqueueTask(taskId);
      }
    } catch (nestedErr) {
      console.error(`[Worker ${workerId}] Failed to roll back task state for task ${taskId}:`, nestedErr);
    }
  }
};

/**
 * Start multiple concurrent workers.
 */
const startWorkers = (numWorkers = 3) => {
  console.log(`Starting ${numWorkers} background task queue workers...`);
  for (let i = 1; i <= numWorkers; i++) {
    workerLoop(i);
  }
};

const workerLoop = async (workerId) => {
  console.log(`Worker ${workerId} is ready and listening for tasks.`);
  while (true) {
    try {
      // blPop returns { key: 'task:queue', element: 'taskId' }
      const result = await client.blPop(QUEUE_KEY, 0); // 0 blocks indefinitely
      if (result && result.element) {
        await processTask(result.element, workerId);
      }
    } catch (err) {
      console.error(`Worker ${workerId} error popping from queue:`, err);
      // Prevent rapid looping in case of Redis connection failure
      await new Promise((resolve) => setTimeout(resolve, 2000));
    }
  }
};

module.exports = {
  enqueueTask,
  startWorkers,
  cacheTaskStatus
};
