const Outbox = require('../models/Outbox');
const { getChannel } = require('./rabbitmq');

const POLL_INTERVAL_MS = parseInt(process.env.RELAY_POLL_INTERVAL_MS || '5000', 10);
const MAX_ATTEMPTS = 5;
const QUEUE_NAME = 'USER_REGISTERED';

/**
 * Processes a single outbox event:
 *  1. Publishes to RabbitMQ with publisher confirms
 *  2. Waits for broker ACK
 *  3. Only then marks the event as SENT
 *
 * If RabbitMQ is unavailable or NACKs, the event stays PENDING
 * and will be retried on the next poll cycle.
 */
async function processEvent(event) {
  const ch = await getChannel(); // throws if broker unreachable

  const messageBuffer = Buffer.from(JSON.stringify(event.payload));

  await new Promise((resolve, reject) => {
    const ok = ch.sendToQueue(QUEUE_NAME, messageBuffer, {
      persistent: true,         // survive broker restart
      contentType: 'application/json',
      messageId: event._id.toString(), // idempotency key for consumer
    });

    if (!ok) {
      // Channel buffer full — back-pressure
      return reject(new Error('Channel buffer full (back-pressure)'));
    }

    // waitForConfirms waits until the broker ACKs ALL unconfirmed messages
    ch.waitForConfirms()
      .then(resolve)
      .catch(reject);
  });

  // ACK received → safe to mark as SENT
  await Outbox.findByIdAndUpdate(event._id, {
    status: 'SENT',
    sentAt: new Date(),
  });

  console.log(`[Relay] Event SENT → ${event.eventType} (id: ${event._id})`);
}

/**
 * Single poll cycle: fetch all PENDING events and attempt delivery.
 */
async function pollAndRelay() {
  const pendingEvents = await Outbox.find({
    status: 'PENDING',
    attempts: { $lt: MAX_ATTEMPTS },
  })
    .sort({ createdAt: 1 }) // FIFO
    .limit(50);

  if (pendingEvents.length === 0) return;

  console.log(`[Relay] Found ${pendingEvents.length} pending event(s)`);

  for (const event of pendingEvents) {
    try {
      // Increment attempt counter before trying (so crashes don't loop forever)
      await Outbox.findByIdAndUpdate(event._id, {
        $inc: { attempts: 1 },
        lastAttemptAt: new Date(),
      });

      await processEvent(event);
    } catch (err) {
      console.warn(`[Relay] Failed to publish event ${event._id}: ${err.message}`);

      const updatedAttempts = event.attempts + 1;
      if (updatedAttempts >= MAX_ATTEMPTS) {
        await Outbox.findByIdAndUpdate(event._id, {
          status: 'FAILED',
          errorMessage: err.message,
        });
        console.error(`[Relay] Event ${event._id} moved to FAILED after ${MAX_ATTEMPTS} attempts`);
      }
      // Otherwise it stays PENDING and will be retried next cycle
    }
  }
}

/**
 * Starts the relay worker loop.
 * Runs every POLL_INTERVAL_MS milliseconds.
 */
function startRelayWorker() {
  console.log(`[Relay] Worker started. Poll interval: ${POLL_INTERVAL_MS}ms`);

  const tick = async () => {
    try {
      await pollAndRelay();
    } catch (err) {
      console.error('[Relay] Unexpected error in poll cycle:', err.message);
    } finally {
      setTimeout(tick, POLL_INTERVAL_MS);
    }
  };

  // Initial delay to let services boot
  setTimeout(tick, POLL_INTERVAL_MS);
}

module.exports = { startRelayWorker };
