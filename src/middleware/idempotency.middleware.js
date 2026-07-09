const mongoose = require('mongoose');
const { client } = require('../config/redis');
const Task = require('../models/task.model');

const CACHE_PREFIX = 'task:status:';

const idempotencyMiddleware = async (req, res, next) => {
  // Only apply to task creation (POST /tasks)
  if (req.method !== 'POST') {
    return next();
  }
  console.log("hii");

  const idempotencyKey = req.headers['x-idempotency-key'] || req.body.idempotencyKey;

  if (!idempotencyKey) {
    return res.status(400).json({
      error: "Idempotency key is required. Please provide it in the 'X-Idempotency-Key' header or the 'idempotencyKey' field in the request body."
    });
  }

  const redisLockKey = `idempotency:${idempotencyKey}`;

  try {
    // 1. Check if the idempotency key already exists in Redis
    const existingTaskId = await client.get(redisLockKey);

    if (existingTaskId) {
      console.log(`[Idempotency] Hit! Existing taskId found for key '${idempotencyKey}': ${existingTaskId}`);

      // Try fetching task status from Redis Cache first
      const cachedTaskStr = await client.get(`${CACHE_PREFIX}${existingTaskId}`);
      if (cachedTaskStr) {
        res.setHeader('X-Idempotency-Result', 'Duplicate');
        return res.status(200).json(JSON.parse(cachedTaskStr));
      }

      // If cache miss, fetch from MongoDB
      const task = await Task.findById(existingTaskId);
      if (task) {
        res.setHeader('X-Idempotency-Result', 'Duplicate');
        return res.status(200).json(task);
      }
    }

    // 2. Generate a new mongoose ObjectId to use as the Task ID
    const newTaskId = new mongoose.Types.ObjectId().toString();

    // 3. Atomically acquire lock / save key mapping in Redis (24-hour expiration)
    const acquired = await client.set(redisLockKey, newTaskId, {
      NX: true,
      EX: 86400
    });

    if (!acquired) {
      // Race condition occurred: another request acquired the lock first.
      console.log(`[Idempotency] Race condition detected. Reading lock for key: ${idempotencyKey}`);
      const racedTaskId = await client.get(redisLockKey);
      if (racedTaskId) {
        const task = await Task.findById(racedTaskId);
        if (task) {
          res.setHeader('X-Idempotency-Result', 'Duplicate');
          return res.status(200).json(task);
        }
      }
    }

    // Attach generated ID and the validated idempotencyKey to the request object
    req.taskId = newTaskId;
    req.idempotencyKey = idempotencyKey;
    next();
  } catch (err) {
    console.error('[Idempotency Middleware Error]:', err);
    res.status(500).json({ error: 'Internal server error while verifying task idempotency' });
  }
};

module.exports = idempotencyMiddleware;
