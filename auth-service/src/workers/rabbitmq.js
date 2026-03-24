const amqp = require('amqplib');

const RABBITMQ_URL = process.env.RABBITMQ_URL || 'amqp://guest:guest@rabbitmq:5672';

let connection = null;
let channel = null;

/**
 * Returns a confirmed channel (publisher confirms enabled).
 * Re-uses the existing connection/channel if healthy.
 */
async function getChannel() {
  if (channel && channel.connection) {
    try {
      // lightweight liveness check
      await channel.checkQueue('USER_REGISTERED');
      return channel;
    } catch (_) {
      // channel is dead, fall through to reconnect
      channel = null;
      connection = null;
    }
  }

  connection = await amqp.connect(RABBITMQ_URL);

  connection.on('error', (err) => {
    console.warn('[Relay] RabbitMQ connection error:', err.message);
    connection = null;
    channel = null;
  });

  connection.on('close', () => {
    console.warn('[Relay] RabbitMQ connection closed');
    connection = null;
    channel = null;
  });

  // confirmChannel gives us .waitForConfirms() / publisher confirms
  channel = await connection.createConfirmChannel();

  await channel.assertQueue('USER_REGISTERED', {
    durable: true, // survive broker restarts
  });

  console.log('[Relay] RabbitMQ channel ready');
  return channel;
}

module.exports = { getChannel };
