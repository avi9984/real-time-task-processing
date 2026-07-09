const express = require('express');
const router = express.Router();
const taskController = require('../controllers/task.controller');
const idempotencyMiddleware = require('../middleware/idempotency.middleware');

router.post('/', idempotencyMiddleware, taskController.createTask);
router.get('/:id', taskController.getTaskStatus);
router.get('/', taskController.listTasks);

module.exports = router;
