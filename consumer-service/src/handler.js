import { v4 as uuidv4 } from 'uuid';
import { dbService } from './db.js';

/**
 * Maps a Kafka event to a notification record.
 */
function mapEventToNotification(event) {
  const { event_type, event_id, payload } = event;

  if (!event_type || !event_id || !payload) {
    throw new Error('Invalid event structure: missing event_type, event_id, or payload');
  }

  const recipientUserId = payload.recipient_id;
  const actorId = payload.user_id;

  if (!recipientUserId) {
    throw new Error('Invalid event payload: missing recipient_id');
  }

  let messageContent = '';
  if (event_type === 'user_liked_post') {
    messageContent = `User ${actorId} liked your post`;
  } else if (event_type === 'user_commented') {
    messageContent = `User ${actorId} commented on your post`;
  } else {
    throw new Error(`Unsupported event type: ${event_type}`);
  }

  return {
    notification_id: uuidv4(),
    recipient_user_id: recipientUserId,
    event_type,
    message_content: messageContent,
    status: 'unread',
    processed_event_id: event_id
  };
}

/**
 * Inserts a notification record into the MySQL database.
 * Gracefully handles duplicate events by catching ER_DUP_ENTRY.
 */
async function insertNotification(notification) {
  const pool = dbService.getDbPool();
  try {
    await pool.query(
      `INSERT INTO notifications (notification_id, recipient_user_id, event_type, message_content, status, processed_event_id)
       VALUES (?, ?, ?, ?, ?, ?)`,
      [
        notification.notification_id,
        notification.recipient_user_id,
        notification.event_type,
        notification.message_content,
        notification.status,
        notification.processed_event_id
      ]
    );
    console.log(`Stored notification ${notification.notification_id} for event ${notification.processed_event_id}`);
    return true;
  } catch (error) {
    if (error.code === 'ER_DUP_ENTRY') {
      console.info(`Skipped duplicate event message. Event ID: ${notification.processed_event_id}`);
      return false;
    }
    // Re-throw other errors (e.g. database connection down) to cause consumer retry
    throw error;
  }
}

export const handlerService = {
  mapEventToNotification,
  insertNotification
};
