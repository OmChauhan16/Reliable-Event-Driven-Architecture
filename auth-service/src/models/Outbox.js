const mongoose = require('mongoose');

/**
 * Outbox pattern: events are written atomically with the business entity.
 * The relay worker picks up PENDING events and publishes them to RabbitMQ,
 * marking them SENT only after receiving an ACK from the broker.
 */
const outboxSchema = new mongoose.Schema(
  {
    eventType: {
      type: String,
      required: true,
    },
    payload: {
      type: mongoose.Schema.Types.Mixed,
      required: true,
    },
    status: {
      type: String,
      enum: ['PENDING', 'SENT', 'FAILED'],
      default: 'PENDING',
    },
    attempts: {
      type: Number,
      default: 0,
    },
    lastAttemptAt: {
      type: Date,
    },
    sentAt: {
      type: Date,
    },
    errorMessage: {
      type: String,
    },
  },
  { timestamps: true }
);

// Index for efficient polling of pending events
outboxSchema.index({ status: 1, createdAt: 1 });

module.exports = mongoose.model('Outbox', outboxSchema);
