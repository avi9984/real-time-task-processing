# Real-Time Task Processing System

A robust, production-ready real-time task processing system built with **Express**, **MongoDB**, **Redis**, and **WebSockets**. It features an asynchronous task queue with concurrent background workers, automatic retries with exponential backoff potential, atomic state transitions, distributed locking for idempotency, and real-time state broadcasts.

---

## 📖 Table of Contents
- [System Architecture](#-system-architecture)
  - [Architecture Flow Diagram](#architecture-flow-diagram)
  - [Key Components](#key-components)
- [🛡️ Idempotency Mechanism](#️-idempotency-mechanism)
  - [Idempotency Verification Flow](#idempotency-verification-flow)
  - [Race Condition Mitigation](#race-condition-mitigation)
- [🔄 Retry Logic & Fault Tolerance](#-retry-logic--fault-tolerance)
  - [State Transitions](#state-transitions)
  - [Graceful Rollbacks](#graceful-rollbacks)
- [📡 Real-Time WebSockets & Pub/Sub](#-real-time-websockets--pubsub)
- [🔌 API Reference](#-api-reference)
  - [HTTP REST Endpoints](#http-rest-endpoints)
  - [WebSocket Event Protocol](#websocket-event-protocol)
- [🛠️ Getting Started](#️-getting-started)
  - [Environment Configuration](#environment-configuration)
  - [Installation & Running](#installation--running)
- [🧪 API Testing (Postman / Portman)](#-api-testing-postman--portman)

---

## 🏗️ System Architecture

The application is structured around a decoupled model where the HTTP request-response cycle is kept extremely short. Heavy lifting is delegated to background workers via a Redis-backed queue.

### Architecture Flow Diagram

```mermaid
flowchart TD
    Client[Client / Dashboard] -- 1. POST /tasks (idempotency key) --> API[API Server Express]
    API -- 2. Check & lock key --> RedisLock[(Redis Idempotency Lock)]
    API -- 3. Save Task (status: pending) --> MongoDB[(MongoDB)]
    API -- 4. Enqueue Task ID --> RedisQueue{Redis List 'task:queue'}
    API -- 5. 201 Created Response --> Client
    
    subgraph Background Processing
        RedisQueue -- blPop --> Workers[Concurrent Workers]
        Workers -- 6. Atomically set status: processing --> MongoDB
        Workers -- 7. Execute Task (Simulated 30% error) --> WorkerExec{Result}
        WorkerExec -- Success --> WorkersSuccess[Mark completed]
        WorkerExec -- Failure (attempts < max) --> WorkersRetry[Mark pending & Re-enqueue]
        WorkerExec -- Failure (attempts >= max) --> WorkersFail[Mark failed]
    end
    
    WorkersSuccess & WorkersRetry & WorkersFail --> DBUpdate[(Update MongoDB)]
    WorkersSuccess & WorkersRetry & WorkersFail --> RedisCache[(Update Redis Status Cache)]
    WorkersSuccess & WorkersRetry & WorkersFail -- Publish update --> PubSub((Redis Pub/Sub 'task:updates'))
    
    PubSub -- Subscribe --> WS[WebSocket Server]
    WS -- Real-time Broadcast --> Client
```

### Key Components

1. **Express API Server (`src/server.js`)**: Serves the REST API endpoints and static frontend assets. Coordinates database, Redis, and WebSocket server startups.
2. **Idempotency Middleware (`src/middleware/idempotency.middleware.js`)**: Uses Redis distributed locks to reject duplicate submissions and serve cached results for identical requests.
3. **Redis Task Queue (`src/services/queue.service.js`)**: Leverages Redis lists (`task:queue`) as a reliable FIFO queue.
4. **Concurrent Workers (`src/services/queue.service.js`)**: Uses Redis blocking pop (`blPop`) to poll for task IDs. Workers run in parallel and process tasks independently.
5. **WebSocket & Pub/Sub (`src/services/websocket.service.js`)**: Uses a Pub/Sub topology (`task:updates` channel) to broadcast task events across potentially multiple servers to connected WebSocket clients.

---

## 🛡️ Idempotency Mechanism

Idempotency guarantees that performing an operation multiple times yields the same result as performing it once. In our task processor, this prevents duplicating identical heavy tasks (e.g., duplicate payments or double notifications) if a network interruption occurs during the submission phase.

### Idempotency Verification Flow

```mermaid
sequenceDiagram
    autonumber
    actor Client
    participant Middleware as Idempotency Middleware
    participant Redis as Redis Cache
    participant DB as MongoDB
    participant Controller as Task Controller

    Client->>Middleware: POST /tasks { idempotencyKey, type }
    Note over Middleware: Checks 'X-Idempotency-Key' header<br/>or 'idempotencyKey' body field
    
    Middleware->>Redis: GET idempotency:KEY
    alt Key Exists (Duplicate Request)
        Redis-->>Middleware: Return associated taskId
        Middleware->>Redis: GET task:status:taskId (Cache Check)
        alt Cache Hit
            Redis-->>Middleware: Return cached task JSON
            Middleware-->>Client: 200 OK (X-Idempotency-Result: Duplicate)
        else Cache Miss
            Middleware->>DB: FindById(taskId)
            DB-->>Middleware: Return task document
            Middleware-->>Client: 200 OK (X-Idempotency-Result: Duplicate)
        end
    else Key Does Not Exist (New Request)
        Middleware->>Redis: SET idempotency:KEY with NX=true, EX=86400 (Lock)
        alt Lock Acquired Successfully
            Middleware->>Middleware: Generate new ObjectId (taskId)
            Middleware->>Controller: Pass taskId & idempotencyKey
            Controller->>DB: Save Task (pending)
            Controller->>Redis: Cache status & Enqueue taskId
            Controller-->>Client: 201 Created (Initial response)
        else Lock Acquisition Fails (Race Condition)
            Middleware->>Redis: GET idempotency:KEY
            Redis-->>Middleware: Return taskId
            Middleware->>DB: FindById(taskId)
            DB-->>Middleware: Return task document
            Middleware-->>Client: 200 OK (X-Idempotency-Result: Duplicate)
        end
    end
```

### Race Condition Mitigation
If two requests with the same idempotency key hit the server at the exact same millisecond, standard database queries would fail to prevent duplicates.
To prevent this, the system uses Redis' atomic `SET ... NX` option:
* The first request to arrive calls `client.set(redisLockKey, newTaskId, { NX: true, EX: 86400 })`. This sets the key **only if it does not already exist** and returns true.
* The duplicate request trying to run the same command will get `null` (since the key exists), detecting a race condition. It then polls the active lock to return the result of the first request rather than executing a new one.

---

## 🔄 Retry Logic & Fault Tolerance

Task queues are prone to temporary failures (network drops, third-party API rate limits, database lockouts). To handle this, the queue uses an automatic retry model.

### State Transitions

A task progresses through several phases:
* `pending` ➔ `processing` ➔ `completed` OR back to `pending` (if retry is scheduled).

```mermaid
stateDiagram-v2
    [*] --> pending: Client creates task
    pending --> processing: Worker pops taskId (blPop)<br/>Transitions atomically, attempts++
    processing --> completed: Process succeeded
    processing --> pending: Process failed & attempts < maxAttempts<br/>Re-enqueued in Redis Queue
    processing --> failed: Process failed & attempts >= maxAttempts
```

### Retry Algorithm (Worker Level)
When a background worker pops a task:
1. **Atomic Status Promotion**: The worker calls MongoDB's `findOneAndUpdate` to transition the task's state from `pending`/`processing` to `processing` and increment `attempts` in one atomic operation. This prevents multiple workers from processing the same task if it was enqueued multiple times.
2. **Execution**: The worker processes the task. A simulated execution time of 2-5 seconds is applied, followed by a simulated **30% failure rate**.
3. **Failure Checking**:
   * If failure occurs and `attempts < maxAttempts` (default: 4 attempts total, i.e., 1 initial + 3 retries), the worker resets the database status to `pending`, attaches the error details, and calls `rPush` to append the task ID back into the Redis queue.
   * If `attempts >= maxAttempts`, the worker marks the task status as `failed` permanently.

### Graceful Rollbacks
If a system crash or database timeout occurs while a worker is midway through a task, the worker wraps its block in a `try-catch`. In the catch block, it attempts to roll back the database state of that task to `pending` and pushes it back into the queue so that another worker can pick it up.

---

## 📡 Real-Time WebSockets & Pub/Sub

The WebSocket server provides clients with live, sub-second updates about their task status (e.g. tracking when a task starts processing, when it fails on an attempt, or completes).

* **Pub/Sub Broker**: A designated Redis duplicate client (`pubClient` and `subClient`) handles publishing and subscribing to the `task:updates` channel.
* **WebSocket Server (`src/services/websocket.service.js`)**:
  * Broadcasts task state modifications as they occur on the backend.
  * Allows clients to scope updates. A client can send a WebSocket message requesting to `subscribe` to a specific `taskId`.
  * If a client has specified subscriptions, they only receive events for those tasks. If they haven't set specific subscriptions, they receive updates for all tasks (ideal for system dashboards).

---

## 🔌 API Reference

### HTTP REST Endpoints

#### 1. Create a Task
Creates a new task and enqueues it.

* **URL**: `/tasks`
* **Method**: `POST`
* **Headers**:
  * `X-Idempotency-Key` (Optional, string) - Unique key identifying this request. Can also be passed in the body.
* **Request Body**:
  ```json
  {
    "type": "data_aggregation",
    "idempotencyKey": "unique-uuid-or-nanoid"
  }
  ```
* **Response (201 Created)**:
  ```json
  {
    "id": "64bc0b3952ba91e84e12f00a",
    "idempotencyKey": "unique-uuid-or-nanoid",
    "type": "data_aggregation",
    "status": "pending",
    "attempts": 0,
    "maxAttempts": 4,
    "result": null,
    "createdAt": "2026-07-09T17:18:17.000Z",
    "updatedAt": "2026-07-09T17:18:17.000Z"
  }
  ```
* **Response (200 OK - Duplicate Submission)**:
  * Headers: `X-Idempotency-Result: Duplicate`
  * Body: Returns the current state of the existing task.

#### 2. Get Task Status
Retrieve details and current status of a specific task. Uses Redis cache for sub-millisecond retrieval.

* **URL**: `/tasks/:id`
* **Method**: `GET`
* **Response Headers**:
  * `X-Cache: HIT` (if served from Redis) or `X-Cache: MISS` (if served from MongoDB and cached)
* **Response (200 OK)**:
  ```json
  {
    "id": "64bc0b3952ba91e84e12f00a",
    "idempotencyKey": "unique-uuid-or-nanoid",
    "type": "data_aggregation",
    "status": "completed",
    "attempts": 1,
    "maxAttempts": 4,
    "result": {
      "message": "Task processed successfully on attempt 1",
      "completedAt": "2026-07-09T17:18:21.000Z"
    },
    "createdAt": "2026-07-09T17:18:17.000Z",
    "updatedAt": "2026-07-09T17:18:21.000Z"
  }
  ```

#### 3. List Tasks
Retrieve the 100 most recent tasks stored in the system.

* **URL**: `/tasks`
* **Method**: `GET`
* **Response (200 OK)**:
  ```json
  [
    {
      "id": "64bc0b3952ba91e84e12f00a",
      "idempotencyKey": "unique-uuid-or-nanoid",
      "type": "data_aggregation",
      "status": "completed",
      "attempts": 1,
      "maxAttempts": 4,
      "result": { ... },
      "createdAt": "2026-07-09T17:18:17.000Z",
      "updatedAt": "2026-07-09T17:18:21.000Z"
    }
  ]
  ```

#### 4. Health Check
* **URL**: `/health`
* **Method**: `GET`
* **Response (200 OK)**:
  ```json
  {
    "status": "OK",
    "service": "real-time-task-processing"
  }
  ```

---

### WebSocket Event Protocol

* **WebSocket Connection URL**: `ws://localhost:5000`

#### Client Messages (Outgoing Actions)

##### 1. Subscribe to Task updates
Receive events only for a specific taskId.
```json
{
  "action": "subscribe",
  "taskId": "64bc0b3952ba91e84e12f00a"
}
```

##### 2. Unsubscribe from Task updates
```json
{
  "action": "unsubscribe",
  "taskId": "64bc0b3952ba91e84e12f00a"
}
```

#### Server Messages (Incoming Events)

##### 1. Connection Event
Sent upon initial WebSocket connection.
```json
{
  "event": "connection",
  "message": "Connected to Real-time Task Processing System WebSocket Server"
}
```

##### 2. Task Update Broadcast
Sent when a task transitions states.
```json
{
  "event": "task_update",
  "data": {
    "id": "64bc0b3952ba91e84e12f00a",
    "idempotencyKey": "unique-uuid-or-nanoid",
    "type": "data_aggregation",
    "status": "processing",
    "attempts": 1,
    "maxAttempts": 4,
    "result": null,
    "createdAt": "2026-07-09T17:18:17.000Z",
    "updatedAt": "2026-07-09T17:18:19.000Z"
  }
}
```

---

## 🛠️ Getting Started

### Environment Configuration

Create a `.env` file in the root folder with the following variables:

```env
PORT=5000
MONGODB_URI=mongodb://127.0.0.1:27017/task_processing
REDIS_URL=redis://127.0.0.1:6379
TASK_TTL=45
```

### Installation & Running

1. **Start MongoDB and Redis** on your local machine.
2. **Install Node.js Dependencies**:
   ```bash
   npm install
   ```
3. **Run the Development Server**:
   ```bash
   npm run dev
   ```
4. **Access the Real-Time Dashboard**:
   Open [http://localhost:5000](http://localhost:5000) in your web browser.

---

## 🧪 API Testing (Postman / Portman)

To make testing this API easy, we have provided a ready-made Postman/Portman collection JSON file in the project:
`task-processing-api.postman_collection.json`

### Importing into Postman / Portman

1. Open Postman.
2. Click the **Import** button in the top left.
3. Select the file `task-processing-api.postman_collection.json` from the root of this project.
4. Set your Environment variables or use the default collection variable `{{base_url}}` (configured to `http://localhost:5000` by default).

### Included Test Cases

* **Health Check**: Verifies the API is alive.
* **Create Task (New Request)**: Generates a randomized UUID idempotency key via Postman Pre-request scripts and creates a new task.
* **Get Task Status**: Retrieves the state of the task created in the previous step.
* **List Tasks**: Fetches up to 100 recent tasks.
* **Create Task (Idempotency Check - Duplicate Submission)**: Resubmits the request using the same idempotency key generated in step 2. Asserts that the response header `X-Idempotency-Result` is set to `Duplicate` and the status code is `200 OK`.
