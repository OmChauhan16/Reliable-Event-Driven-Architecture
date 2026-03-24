const amqp = require('amqplib');
const Todo = require('../models/Todo');

const RABBITMQ_URL = process.env.RABBITMQ_URL || 'amqp://guest:guest@rabbitmq:5672';
const QUEUE_NAME = 'USER_REGISTERED';
const RECONNECT_DELAY_MS = 5000;

/**
 * Processes a single USER_REGISTERED message.
 *
 * Idempotency guarantee:
 *   The Todo schema has a unique index on `messageId`.
 *   If this exact message was already processed, the insert throws
 *   a duplicate-key error (code 11000), which we catch and handle
 *   gracefully — the message is ACKed so it is not redelivered.
 */
async function handleMessage(msg) {
  const messageId = msg.properties.messageId;
  let payload;

  try {
    payload = JSON.parse(msg.content.toString());
  } catch (err) {
    console.error('[Consumer] Failed to parse message payload:', err.message);
    // Bad message — cannot process; ACK to remove from queue
    return { ack: true };
  }

  console.log(`[Consumer] Processing USER_REGISTERED for userId=${payload.userId} (messageId=${messageId})`);

  try {
    const todo = await Todo.create({
      userId: payload.userId,
      title: 'Welcome to the App! 🎉',
      messageId: messageId,
    });

    console.log(`[Consumer] ✅ Welcome Todo created: ${todo._id} for user ${payload.userId}`);
    return { ack: true };

  } catch (err) {
    if (err.code === 11000) {
      // Duplicate messageId → already processed (idempotent delivery)
      console.log(`[Consumer] ⚠️  Duplicate message detected (messageId=${messageId}) — skipping`);
      return { ack: true }; // ACK to remove from queue
    }

    // Unexpected DB error — NACK to requeue
    console.error(`[Consumer] ❌ DB error creating todo:`, err.message);
    return { ack: false };
  }
}

/**
 * Connects to RabbitMQ and starts consuming USER_REGISTERED messages.
 * Automatically reconnects on connection loss.
 */
async function startConsumer() {
  try {
    console.log('[Consumer] Connecting to RabbitMQ...');
    const connection = await amqp.connect(RABBITMQ_URL);

    connection.on('error', (err) => {
      console.warn('[Consumer] Connection error:', err.message);
    });

    connection.on('close', () => {
      console.warn('[Consumer] Connection closed. Reconnecting in', RECONNECT_DELAY_MS, 'ms...');
      setTimeout(startConsumer, RECONNECT_DELAY_MS);
    });

    const channel = await connection.createChannel();

    // Ensure queue exists and is durable (matches producer declaration)
    await channel.assertQueue(QUEUE_NAME, { durable: true });

    // Process one message at a time (fair dispatch)
    channel.prefetch(1);

    console.log(`[Consumer] 👂 Listening on queue: ${QUEUE_NAME}`);

    channel.consume(QUEUE_NAME, async (msg) => {
      if (!msg) return; // consumer cancelled

      const result = await handleMessage(msg);

      if (result.ack) {
        channel.ack(msg);
      } else {
        // Requeue=false on first failure to avoid tight retry loop;
        // use a dead-letter queue in production for retry logic.
        channel.nack(msg, false, true);
      }
    });

  } catch (err) {
    console.warn(`[Consumer] Could not connect: ${err.message}. Retrying in ${RECONNECT_DELAY_MS}ms...`);
    setTimeout(startConsumer, RECONNECT_DELAY_MS);
  }
}

module.exports = { startConsumer };
