const mongoose = require('mongoose');

const todoSchema = new mongoose.Schema(
  {
    userId: {
      type: String,
      required: true,
      index: true,
    },
    title: {
      type: String,
      required: true,
    },
    completed: {
      type: Boolean,
      default: false,
    },
    /**
     * messageId is the RabbitMQ message ID (= outbox event _id).
     * Unique index guarantees idempotency:
     * inserting the same messageId twice throws a duplicate-key error,
     * which the consumer catches and treats as "already processed".
     */
    messageId: {
      type: String,
      required: true,
      unique: true,
    },
  },
  { timestamps: true }
);

module.exports = mongoose.model('Todo', todoSchema);
