const express = require('express');
const mongoose = require('mongoose');
const registerRouter = require('./routes/register');
const { startRelayWorker } = require('./workers/relayWorker');

const app = express();
app.use(express.json());

const MONGO_URI = process.env.MONGO_URI || 'mongodb://mongo1:27017,mongo2:27017,mongo3:27017/authdb?replicaSet=rs0';
const PORT = process.env.PORT || 3001;

async function connectWithRetry(uri, retries = 10, delay = 3000) {
  for (let i = 0; i < retries; i++) {
    try {
      await mongoose.connect(uri);
      console.log('[Auth] MongoDB connected');
      return;
    } catch (err) {
      console.log(`[Auth] MongoDB connection attempt ${i + 1}/${retries} failed: ${err.message}`);
      if (i < retries - 1) await new Promise(r => setTimeout(r, delay));
    }
  }
  throw new Error('[Auth] Could not connect to MongoDB after multiple attempts');
}

async function start() {
  await connectWithRetry(MONGO_URI);

  app.use('/register', registerRouter);

  app.get('/health', (req, res) => res.json({ status: 'ok', service: 'auth-service' }));

  app.listen(PORT, () => {
    console.log(`[Auth] Service running on port ${PORT}`);
  });

  // Start the outbox relay worker
  startRelayWorker();
}

start().catch(err => {
  console.error('[Auth] Fatal startup error:', err);
  process.exit(1);
});
