import { expect } from 'chai';
import sinon from 'sinon';
import { handlerService } from '../src/handler.js';
import { dbService } from '../src/db.js';

describe('Consumer Service Unit Tests', () => {
  let dbStub;
  let queryStub;

  beforeEach(() => {
    queryStub = sinon.stub();
    dbStub = sinon.stub(dbService, 'getDbPool').returns({
      query: queryStub
    });
  });

  afterEach(() => {
    sinon.restore();
  });

  describe('Event Mapping Logic', () => {
    const validUserId = '11111111-1111-1111-1111-111111111111';
    const validRecipientId = '22222222-2222-2222-2222-222222222222';
    const validEventId = '33333333-3333-3333-3333-333333333333';

    it('should map user_liked_post event correctly', () => {
      const event = {
        event_id: validEventId,
        event_type: 'user_liked_post',
        payload: {
          user_id: validUserId,
          recipient_id: validRecipientId,
          post_id: 'post-abc'
        }
      };

      const result = handlerService.mapEventToNotification(event);

      expect(result.notification_id).to.be.a('string');
      expect(result.recipient_user_id).to.equal(validRecipientId);
      expect(result.event_type).to.equal('user_liked_post');
      expect(result.message_content).to.equal(`User ${validUserId} liked your post`);
      expect(result.status).to.equal('unread');
      expect(result.processed_event_id).to.equal(validEventId);
    });

    it('should map user_commented event correctly', () => {
      const event = {
        event_id: validEventId,
        event_type: 'user_commented',
        payload: {
          user_id: validUserId,
          recipient_id: validRecipientId,
          post_id: 'post-abc',
          comment_id: 'comment-xyz'
        }
      };

      const result = handlerService.mapEventToNotification(event);

      expect(result.notification_id).to.be.a('string');
      expect(result.recipient_user_id).to.equal(validRecipientId);
      expect(result.event_type).to.equal('user_commented');
      expect(result.message_content).to.equal(`User ${validUserId} commented on your post`);
      expect(result.status).to.equal('unread');
      expect(result.processed_event_id).to.equal(validEventId);
    });

    it('should throw error if event_id is missing', () => {
      const event = {
        event_type: 'user_liked_post',
        payload: { user_id: validUserId, recipient_id: validRecipientId }
      };

      expect(() => handlerService.mapEventToNotification(event)).to.throw('missing event_type, event_id, or payload');
    });

    it('should throw error if recipient_id is missing in payload', () => {
      const event = {
        event_id: validEventId,
        event_type: 'user_liked_post',
        payload: { user_id: validUserId }
      };

      expect(() => handlerService.mapEventToNotification(event)).to.throw('missing recipient_id');
    });

    it('should throw error for unsupported event types', () => {
      const event = {
        event_id: validEventId,
        event_type: 'user_shared_post',
        payload: { user_id: validUserId, recipient_id: validRecipientId }
      };

      expect(() => handlerService.mapEventToNotification(event)).to.throw('Unsupported event type');
    });
  });

  describe('Database Persistence & Idempotency', () => {
    const mockNotification = {
      notification_id: 'notif-123',
      recipient_user_id: 'user-recip',
      event_type: 'user_liked_post',
      message_content: 'User actor liked your post',
      status: 'unread',
      processed_event_id: 'event-uuid'
    };

    it('should insert notification successfully', async () => {
      queryStub.resolves([{ affectedRows: 1 }]);

      const result = await handlerService.insertNotification(mockNotification);

      expect(result).to.be.true;
      expect(queryStub.calledOnce).to.be.true;
    });

    it('should catch ER_DUP_ENTRY unique constraint violation and return false without throwing', async () => {
      const dbError = new Error('Duplicate entry');
      dbError.code = 'ER_DUP_ENTRY';
      queryStub.rejects(dbError);

      const result = await handlerService.insertNotification(mockNotification);

      expect(result).to.be.false;
      expect(queryStub.calledOnce).to.be.true;
    });

    it('should throw other database errors', async () => {
      const dbError = new Error('Connection lost');
      dbError.code = 'PROTOCOL_CONNECTION_LOST';
      queryStub.rejects(dbError);

      try {
        await handlerService.insertNotification(mockNotification);
        throw new Error('Should have thrown database error');
      } catch (err) {
        expect(err.code).to.equal('PROTOCOL_CONNECTION_LOST');
      }
    });
  });
});
