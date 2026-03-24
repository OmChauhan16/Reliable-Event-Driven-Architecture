# Fault-Tolerant User Registration — Transactional Outbox Pattern

A production-grade event-driven microservices system that guarantees **every registered user eventually gets a Welcome Todo**, even when RabbitMQ is completely down during registration.

---

## Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                         AUTH SERVICE                            │
│                                                                 │
│  POST /register ──► MongoDB Transaction ──► users collection   │
│                              │                                  │
│                              └──────────► outbox collection     │
│                                           (status: PENDING)     │
│                                                                 │
│  ┌─────────────────────────────────────────────────────────┐   │
│  │  RELAY WORKER (polls every 5s)                          │   │
│  │  - Read PENDING events from outbox                      │   │
│  │  - Publish to RabbitMQ with publisher confirms          │   │
│  │  - Mark SENT only after broker ACK                      │   │
│  └─────────────────────────────────────────────────────────┘   │
└──────────────────────────────────────────────────────────────┬──┘
                                                               │
                                                    RabbitMQ   │
                                             USER_REGISTERED   │
                                                   Queue       │
                                                               │
┌──────────────────────────────────────────────────────────────▼──┐
│                        TODO SERVICE                             │
│                                                                 │
│  Consumer ──► Create "Welcome to the App" Todo                 │
│              (idempotent via unique messageId index)            │
└─────────────────────────────────────────────────────────────────┘
```

### Key Patterns

| Pattern | Where | Why |
|---|---|---|
| **Transactional Outbox** | Auth Service | Atomically writes User + Outbox event in one MongoDB transaction |
| **Publisher Confirms** | Relay Worker | Only marks event SENT after broker ACKs the message |
| **Idempotent Consumer** | Todo Service | Unique index on `messageId` prevents duplicate todos |
| **At-Least-Once Delivery** | Relay Worker | Events stay PENDING until confirmed; retried on every poll cycle |

---

## Prerequisites

- [Docker](https://docs.docker.com/get-docker/) ≥ 24
- [Docker Compose](https://docs.docker.com/compose/install/) ≥ 2.x

---

## Quick Start

### 1. Clone / unzip the project

```bash
cd event-driven-arch
```

### 2. Start everything

```bash
docker compose up --build
```

This starts:
- 3-node MongoDB replica set (`mongo1`, `mongo2`, `mongo3`)
- Replica set initialiser (one-shot container)
- RabbitMQ with management UI
- Auth Service on port **3001**
- Todo Service on port **3002**

Wait ~30 seconds for the replica set to elect a primary and all services to connect.

### 3. Register a user

```bash
curl -s -X POST http://localhost:3001/register \
  -H "Content-Type: application/json" \
  -d '{"email":"alice@example.com","password":"secret123"}' | jq
```

Expected response:
```json
{
  "message": "User registered successfully.",
  "userId": "...",
  "email": "alice@example.com"
}
```

### 4. Verify the Welcome Todo was created

```bash
# Replace <userId> with the ID from the registration response
curl -s http://localhost:3002/todos/<userId> | jq
```

Expected:
```json
[
  {
    "_id": "...",
    "userId": "...",
    "title": "Welcome to the App! 🎉",
    "completed": false,
    "messageId": "...",
    "createdAt": "..."
  }
]
```

### 5. Monitor RabbitMQ

Open http://localhost:15672 in your browser.  
Login: `guest` / `guest`

---

## Simulating Failures

### Test 1: RabbitMQ is DOWN during registration

This is the core reliability test. The outbox pattern ensures the event is never lost.

**Step 1:** Stop RabbitMQ

```bash
docker compose stop rabbitmq
```

**Step 2:** Register a new user (this succeeds — User + Outbox event are written atomically to MongoDB)

```bash
curl -s -X POST http://localhost:3001/register \
  -H "Content-Type: application/json" \
  -d '{"email":"bob@example.com","password":"secret456"}' | jq
```

**Step 3:** Check outbox — the event should be PENDING

```bash
docker exec -it mongo1 mongosh authdb --eval \
  "db.outboxes.find({},{eventType:1,status:1,attempts:1}).pretty()"
```

You'll see status `PENDING`. The relay worker logs will show connection errors but keep retrying.

**Step 4:** Restart RabbitMQ

```bash
docker compose start rabbitmq
```

**Step 5:** Within ~5 seconds the relay worker publishes the pending event. Check the outbox:

```bash
docker exec -it mongo1 mongosh authdb --eval \
  "db.outboxes.find({},{eventType:1,status:1,sentAt:1}).pretty()"
```

Status changes to `SENT`. The Todo service creates bob's welcome todo automatically.

---

### Test 2: Idempotent consumer (duplicate message delivery)

**Step 1:** Find a SENT outbox event ID

```bash
docker exec -it mongo1 mongosh authdb --eval \
  "db.outboxes.findOne({status:'SENT'})"
```

Note the `_id` — this is also the `messageId` on the RabbitMQ message.

**Step 2:** Manually re-publish the same message to the queue

```bash
# Open the RabbitMQ Management UI → Queues → USER_REGISTERED → Publish message
# Set "Properties" header: message_id = <the outbox _id from above>
# Payload: {"userId":"<userId>","email":"...","registeredAt":"..."}
```

Or via CLI inside the rabbitmq container:
```bash
docker exec -it rabbitmq rabbitmqadmin publish \
  exchange="" \
  routing_key="USER_REGISTERED" \
  properties='{"message_id":"<outbox_id>"}' \
  payload='{"userId":"<userId>","email":"user@example.com"}'
```

**Step 3:** Check Todo count — it must still be **1**, not 2

```bash
curl -s http://localhost:3002/todos/<userId> | jq length
```

The duplicate-key error on `messageId` is caught and the message is ACKed without creating a second todo.

---

### Test 3: MongoDB transaction rollback

**Step 1:** Register with a duplicate email (transaction aborts)

```bash
# Register alice first (if not already done)
curl -s -X POST http://localhost:3001/register \
  -H "Content-Type: application/json" \
  -d '{"email":"alice@example.com","password":"secret123"}'

# Try to register alice again
curl -s -X POST http://localhost:3001/register \
  -H "Content-Type: application/json" \
  -d '{"email":"alice@example.com","password":"anotherpass"}' | jq
```

Expected: `409 Conflict`. No outbox event is created because the transaction was aborted before committing.

---

## Viewing Logs

```bash
# All services
docker compose logs -f

# Specific service
docker compose logs -f auth-service
docker compose logs -f todo-service
```

---

## Stopping the Stack

```bash
# Stop but keep volumes (data persists)
docker compose down

# Full reset (delete all data)
docker compose down -v
```

---

## Project Structure

```
event-driven-arch/
├── auth-service/
│   ├── Dockerfile
│   ├── package.json
│   └── src/
│       ├── index.js              # Express entry + MongoDB connect
│       ├── models/
│       │   ├── User.js           # User schema (email, password)
│       │   └── Outbox.js         # Outbox schema (eventType, payload, status)
│       ├── routes/
│       │   └── register.js       # POST /register — transactional write
│       └── workers/
│           ├── rabbitmq.js       # RabbitMQ connection helper
│           └── relayWorker.js    # Outbox poller → RabbitMQ publisher
│
├── todo-service/
│   ├── Dockerfile
│   ├── package.json
│   └── src/
│       ├── index.js              # Express entry + health + todos endpoint
│       ├── models/
│       │   └── Todo.js           # Todo schema (userId, title, messageId★)
│       └── workers/
│           └── consumer.js       # RabbitMQ consumer (idempotent)
│
├── mongo-init/
│   └── init-replica.js           # Initialises rs0 replica set
│
├── docker-compose.yml
└── README.md
```

★ `messageId` has a unique index — the idempotency key.

---

## Why This Approach?

### The Problem with "Register then Publish"

```
1. Save user to DB  ✅
2. Publish to RabbitMQ  ❌  (broker down)
→ User exists, but Welcome Todo is never created. Lost event.
```

### The Problem with "Publish then Register"

```
1. Publish to RabbitMQ  ✅
2. Save user to DB  ❌  (DB error)
→ Event sent for a user that doesn't exist. Phantom event.
```

### The Transactional Outbox Solution

```
1. MongoDB Transaction:
   a. Save user  ✅
   b. Save outbox event (PENDING)  ✅
   → Commit atomically
2. Relay worker (async, retryable):
   a. Poll PENDING events
   b. Publish to RabbitMQ
   c. Wait for ACK
   d. Mark SENT
→ If broker is down: event stays PENDING, retried every 5s until delivery.
→ If service crashes after publish but before marking SENT: event is re-published.
   Consumer's unique messageId index prevents the duplicate todo.
```
