const express = require('express');
const mongoose = require('mongoose');
const { startConsumer } = require('./workers/consumer');

const app = express();
app.use(express.json());

const MONGO_URI = process.env.MONGO_URI || 'mongodb://mongo1:27017,mongo2:27017,mongo3:27017/tododb?replicaSet=rs0';
const PORT = process.env.PORT || 3002;

async function connectWithRetry(uri, retries = 10, delay = 3000) {
  for (let i = 0; i < retries; i++) {
    try {
      await mongoose.connect(uri);
      console.log('[Todo] MongoDB connected');
      return;
    } catch (err) {
      console.log(`[Todo] MongoDB connection attempt ${i + 1}/${retries} failed: ${err.message}`);
      if (i < retries - 1) await new Promise(r => setTimeout(r, delay));
    }
  }
  throw new Error('[Todo] Could not connect to MongoDB after multiple attempts');
}

async function start() {
  await connectWithRetry(MONGO_URI);

  app.get('/health', (req, res) => res.json({ status: 'ok', service: 'todo-service' }));

  app.get('/todos/:userId', async (req, res) => {
    const Todo = require('./models/Todo');
    try {
      const todos = await Todo.find({ userId: req.params.userId });
      res.json(todos);
    } catch (err) {
      res.status(500).json({ error: err.message });
    }
  });

  app.listen(PORT, () => {
    console.log(`[Todo] Service running on port ${PORT}`);
  });

  startConsumer();
}

start().catch(err => {
  console.error('[Todo] Fatal startup error:', err);
  process.exit(1);
});
