const express = require('express');
const mongoose = require('mongoose');
const User = require('../models/User');
const Outbox = require('../models/Outbox');

const router = express.Router();

/**
 * POST /register
 * Atomically creates:
 *  1. A User document
 *  2. An Outbox event (USER_REGISTERED)
 * Both writes happen inside a single MongoDB transaction.
 * If either fails, both are rolled back.
 */
router.post('/', async (req, res) => {
  const { email, password } = req.body;

  if (!email || !password) {
    return res.status(400).json({ error: 'Email and password are required.' });
  }

  if (password.length < 6) {
    return res.status(400).json({ error: 'Password must be at least 6 characters.' });
  }

  const session = await mongoose.startSession();

  try {
    session.startTransaction();

    // Check for existing user (within the session for consistency)
    const existing = await User.findOne({ email }).session(session);
    if (existing) {
      await session.abortTransaction();
      session.endSession();
      return res.status(409).json({ error: 'Email already registered.' });
    }

    // 1. Create the user
    const [user] = await User.create([{ email, password }], { session });

    // 2. Write the outbox event in the SAME transaction
    await Outbox.create(
      [
        {
          eventType: 'USER_REGISTERED',
          payload: {
            userId: user._id.toString(),
            email: user.email,
            registeredAt: user.createdAt,
          },
          status: 'PENDING',
        },
      ],
      { session }
    );

    // Commit — both writes land together or neither does
    await session.commitTransaction();
    session.endSession();

    console.log(`[Auth] User registered: ${email} (id: ${user._id})`);

    return res.status(201).json({
      message: 'User registered successfully.',
      userId: user._id,
      email: user.email,
    });
  } catch (err) {
    await session.abortTransaction();
    session.endSession();

    console.error('[Auth] Registration transaction failed:', err.message);

    if (err.code === 11000) {
      return res.status(409).json({ error: 'Email already registered.' });
    }

    return res.status(500).json({ error: 'Registration failed. Please try again.' });
  }
});

module.exports = router;
