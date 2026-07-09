const { WebSocketServer } = require('ws');
const { subClient } = require('../config/redis');

let wss;
const clientSubscriptions = new Map(); // ws client -> Set of taskIds

const initWebSocket = (server) => {
  wss = new WebSocketServer({ server });

  wss.on('connection', (ws) => {
    console.log('WebSocket client connected');
    clientSubscriptions.set(ws, new Set());

    ws.send(JSON.stringify({ 
      event: 'connection', 
      message: 'Connected to Real-time Task Processing System WebSocket Server' 
    }));

    ws.on('message', (message) => {
      try {
        const data = JSON.parse(message);
        if (data.action === 'subscribe' && data.taskId) {
          clientSubscriptions.get(ws).add(data.taskId);
          ws.send(JSON.stringify({ event: 'subscribed', taskId: data.taskId }));
          console.log(`WebSocket client subscribed to task: ${data.taskId}`);
        } else if (data.action === 'unsubscribe' && data.taskId) {
          clientSubscriptions.get(ws).delete(data.taskId);
          ws.send(JSON.stringify({ event: 'unsubscribed', taskId: data.taskId }));
          console.log(`WebSocket client unsubscribed from task: ${data.taskId}`);
        }
      } catch (err) {
        ws.send(JSON.stringify({ event: 'error', message: 'Invalid message format' }));
      }
    });

    ws.on('close', () => {
      clientSubscriptions.delete(ws);
      console.log('WebSocket client disconnected');
    });
  });

  // Subscribe to Redis Pub/Sub channel
  subClient.subscribe('task:updates', (message) => {
    try {
      const task = JSON.parse(message);
      broadcastTaskUpdate(task);
    } catch (err) {
      console.error('Error parsing Redis Pub/Sub message:', err);
    }
  });

  console.log('WebSocket Server initialized successfully');
};

const broadcastTaskUpdate = (task) => {
  if (!wss) return;

  const payload = JSON.stringify({ event: 'task_update', data: task });

  wss.clients.forEach((ws) => {
    if (ws.readyState === 1) { // WebSocket.OPEN
      const subs = clientSubscriptions.get(ws);
      // Broadcast if they specifically subscribed to this task, or if they have no active subscriptions (receive all)
      if (!subs || subs.size === 0 || subs.has(task.id)) {
        ws.send(payload);
      }
    }
  });
};

module.exports = {
  initWebSocket,
  broadcastTaskUpdate
};
