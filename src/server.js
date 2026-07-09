require('dotenv').config();
const http = require('http');
const express = require('express');
const cors = require('cors');
const helmet = require('helmet');
const morgan = require('morgan');

const connectDB = require('./config/db');
const { connectRedis } = require('./config/redis');
const { initWebSocket } = require('./services/websocket.service');
const { startWorkers } = require('./services/queue.service');
const taskRoutes = require('./routes/task.routes');

const app = express();
const PORT = process.env.PORT || 5000;

// Apply Middlewares
app.use(cors());

// Configure Helmet to allow WebSockets and inline scripts for our client dashboard
app.use(
  helmet({
    contentSecurityPolicy: {
      directives: {
        defaultSrc: ["'self'"],
        connectSrc: ["'self'", "ws:", "wss:"],
        styleSrc: ["'self'", "'unsafe-inline'", "https://fonts.googleapis.com"],
        fontSrc: ["'self'", "https://fonts.gstatic.com"],
        scriptSrc: ["'self'", "'unsafe-inline'"]
      }
    }
  })
);

app.use(morgan('dev'));
app.use(express.json());

// Serve static test dashboard files
app.use(express.static('public'));

// Routes
app.use('/tasks', taskRoutes);

// Health check
app.get('/health', (req, res) => {
  res.status(200).json({ status: 'OK', service: 'real-time-task-processing' });
});

const startServer = async () => {
  try {
    // 1. Connect MongoDB
    await connectDB();

    // 2. Connect Redis and setup Pub/Sub
    await connectRedis();

    // 3. Create HTTP Server
    const server = http.createServer(app);

    // 4. Bind WebSocket Server to HTTP server
    initWebSocket(server);

    // 5. Spin up 3 queue workers to process tasks concurrently
    startWorkers(3);

    // 6. Listen
    server.listen(PORT, () => {
      console.log(`====================================================`);
      console.log(`🚀 Server started on port ${PORT}`);
      console.log(`📡 WebSocket endpoint: ws://localhost:${PORT}`);
      console.log(`🖥️  Web Dashboard: http://localhost:${PORT}`);
      console.log(`====================================================`);
    });
  } catch (err) {
    console.error('CRITICAL: Server startup failed:', err);
    process.exit(1);
  }
};

startServer();
