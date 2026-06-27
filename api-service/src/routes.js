import express from 'express';
import { v4 as uuidv4 } from 'uuid';
import { kafkaService } from './kafka.js';
import { dbService } from './db.js';

const router = express.Router();

// UUID regex validation
const UUID_REGEX = /^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$/;

// Helper to validate UUID format
function isValidUuid(id) {
  return typeof id === 'string' && UUID_REGEX.test(id);
}

/**
 * POST /api/user-activity-events
 * Publishes user activity events to Kafka.
 */
router.post('/user-activity-events', async (req, res) => {
  const { event_type, payload } = req.body;

  // 1. Basic validation
  if (!event_type || typeof event_type !== 'string' || event_type.trim() === '') {
    return res.status(400).json({ error: 'event_type is required and must be a non-empty string' });
  }

  if (!payload || typeof payload !== 'object') {
    return res.status(400).json({ error: 'payload must be a valid object' });
  }

  // Determine user_id and recipient_id based on event type mapping
  let userId = payload.user_id;
  let recipientId = payload.recipient_id;

  if (event_type === 'user_liked_post') {
    // According to Core Requirement 1, the input has user_id, post_id, liked_by_user_id
    // recipient_id is mapped from payload.user_id (owner)
    // user_id in Kafka is mapped from liked_by_user_id (actor)
    recipientId = recipientId || payload.user_id;
    userId = userId === payload.user_id ? (payload.liked_by_user_id || userId) : userId;
    
    if (!payload.post_id) {
      return res.status(400).json({ error: 'payload.post_id is required for user_liked_post' });
    }
    if (!payload.liked_by_user_id && !payload.recipient_id) {
      return res.status(400).json({ error: 'payload.liked_by_user_id is required for user_liked_post' });
    }
  } else if (event_type === 'user_commented') {
    // Similarly for comments
    recipientId = recipientId || payload.user_id;
    userId = userId === payload.user_id ? (payload.commented_by_user_id || userId) : userId;

    if (!payload.commented_by_user_id && !payload.recipient_id) {
      return res.status(400).json({ error: 'payload.commented_by_user_id is required for user_commented' });
    }
  }

  // Ensure both mapped values exist and are valid format
  if (!userId || !recipientId) {
    return res.status(400).json({ error: 'payload must contain user_id and recipient_id (or mapping equivalents)' });
  }

  // Optional UUID format validation for actors/recipients
  if (!isValidUuid(userId) || !isValidUuid(recipientId)) {
    return res.status(400).json({ error: 'user_id and recipient_id must be valid UUIDs' });
  }

  try {
    const eventId = uuidv4();
    const kafkaMessage = {
      event_id: eventId,
      timestamp: new Date().toISOString(),
      source: 'api-service',
      event_type,
      payload: {
        ...payload,
        user_id: userId,
        recipient_id: recipientId
      }
    };

    await kafkaService.publishEvent(kafkaMessage);

    return res.status(202).json({
      message: 'Event published successfully',
      event_id: eventId
    });
  } catch (error) {
    console.error('Failed to publish event to Kafka:', error);
    return res.status(500).json({ error: 'Internal Server Error' });
  }
});

/**
 * GET /api/users/:userId/notifications
 * Retrieves unread notifications for a specific user, sorted by created_at desc.
 */
router.get('/users/:userId/notifications', async (req, res) => {
  const { userId } = req.params;

  // Path validation
  if (!userId || !isValidUuid(userId)) {
    return res.status(400).json({ error: 'userId is required and must be a valid UUID' });
  }

  try {
    const pool = dbService.getDbPool();
    const [rows] = await pool.query(
      'SELECT notification_id, recipient_user_id, event_type, message_content, status, created_at, processed_event_id FROM notifications WHERE recipient_user_id = ? AND status = "unread" ORDER BY created_at DESC',
      [userId]
    );

    return res.status(200).json(rows);
  } catch (error) {
    console.error('Failed to query notifications:', error);
    return res.status(500).json({ error: 'Internal Server Error' });
  }
});

/**
 * PATCH /api/notifications/:notificationId/read
 * Marks a notification as read.
 */
router.patch('/notifications/:notificationId/read', async (req, res) => {
  const { notificationId } = req.params;

  // Path validation
  if (!notificationId || !isValidUuid(notificationId)) {
    return res.status(400).json({ error: 'notificationId is required and must be a valid UUID' });
  }

  try {
    const pool = dbService.getDbPool();
    const [result] = await pool.query(
      'UPDATE notifications SET status = "read" WHERE notification_id = ?',
      [notificationId]
    );

    if (result.affectedRows === 0) {
      return res.status(404).json({ error: 'Notification not found' });
    }

    return res.status(204).send();
  } catch (error) {
    console.error('Failed to update notification:', error);
    return res.status(500).json({ error: 'Internal Server Error' });
  }
});

export default router;
