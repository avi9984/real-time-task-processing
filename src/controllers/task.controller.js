const Task = require('../models/task.model');
const { client } = require('../config/redis');
const { enqueueTask, cacheTaskStatus } = require('../services/queue.service');

const CACHE_PREFIX = 'task:status:';

const createTask = async (req, res) => {
  try {
    const { type } = req.body;

    if (!type) {
      // Clean up the idempotency lock since we will not proceed due to bad input
      await client.del(`idempotency:${req.idempotencyKey}`);
      return res.status(400).json({ error: "Task 'type' is required." });
    }

    // Create the task in MongoDB using the pre-generated req.taskId
    const task = new Task({
      _id: req.taskId,
      idempotencyKey: req.idempotencyKey,
      type,
      status: 'pending',
      attempts: 0
    });

    await task.save();

    // Cache initial status in Redis
    await cacheTaskStatus(task);

    // Queue the task for processing in the background
    await enqueueTask(task._id);

    res.status(201).json(task);
  } catch (err) {
    console.error('[Create Task Error]:', err);
    // Cleanup lock in Redis if creation fails
    if (req.idempotencyKey) {
      await client.del(`idempotency:${req.idempotencyKey}`);
    }
    res.status(500).json({ error: 'Internal server error while creating task' });
  }
};

const getTaskStatus = async (req, res) => {
  const { id } = req.params;

  try {
    const cacheKey = `${CACHE_PREFIX}${id}`;
    // 1. Check Redis Cache
    const cachedTask = await client.get(cacheKey);

    if (cachedTask) {
      res.setHeader('X-Cache', 'HIT');
      return res.status(200).json(JSON.parse(cachedTask));
    }

    // 2. Fall back to MongoDB
    const task = await Task.findById(id);

    if (!task) {
      return res.status(404).json({ error: `Task not found with ID ${id}` });
    }

    // 3. Populate Redis Cache
    await cacheTaskStatus(task);

    res.setHeader('X-Cache', 'MISS');
    return res.status(200).json(task);
  } catch (err) {
    console.error(`[Get Task Status Error] ID ${id}:`, err);
    res.status(500).json({ error: 'Internal server error while fetching task status' });
  }
};

const listTasks = async (req, res) => {
  try {
    // List up to 100 most recent tasks
    const tasks = await Task.find().sort({ createdAt: -1 }).limit(100);
    res.status(200).json(tasks);
  } catch (err) {
    console.error('[List Tasks Error]:', err);
    res.status(500).json({ error: 'Internal server error while listing tasks' });
  }
};

module.exports = {
  createTask,
  getTaskStatus,
  listTasks
};
