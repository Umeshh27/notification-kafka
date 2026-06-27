import { expect } from 'chai';
import request from 'supertest';
import sinon from 'sinon';
import app from '../src/app.js';
import { kafkaService } from '../src/kafka.js';
import { dbService } from '../src/db.js';

describe('API Service Unit Tests', () => {
  let publishStub;
  let dbStub;
  let queryStub;

  beforeEach(() => {
    // Stub Kafka publishEvent
    publishStub = sinon.stub(kafkaService, 'publishEvent').resolves();

    // Stub DB Pool
    queryStub = sinon.stub();
    dbStub = sinon.stub(dbService, 'getDbPool').returns({
      query: queryStub
    });
  });

  afterEach(() => {
    sinon.restore();
  });

  describe('POST /api/user-activity-events', () => {
    const validUserId = '11111111-1111-1111-1111-111111111111';
    const validActorId = '22222222-2222-2222-2222-222222222222';
    const validPostId = '33333333-3333-3333-3333-333333333333';

    it('should return 400 if event_type is missing', async () => {
      const res = await request(app)
        .post('/api/user-activity-events')
        .send({
          payload: { user_id: validUserId }
        });
      expect(res.status).to.equal(400);
      expect(res.body.error).to.include('event_type');
    });

    it('should return 400 if payload is missing', async () => {
      const res = await request(app)
        .post('/api/user-activity-events')
        .send({
          event_type: 'user_liked_post'
        });
      expect(res.status).to.equal(400);
      expect(res.body.error).to.include('payload');
    });

    it('should return 400 if user_id is missing', async () => {
      const res = await request(app)
        .post('/api/user-activity-events')
        .send({
          event_type: 'user_liked_post',
          payload: { liked_by_user_id: validActorId, post_id: validPostId }
        });
      expect(res.status).to.equal(400);
      expect(res.body.error).to.include('user_id');
    });

    it('should return 400 if post_id is missing for user_liked_post', async () => {
      const res = await request(app)
        .post('/api/user-activity-events')
        .send({
          event_type: 'user_liked_post',
          payload: { user_id: validUserId, liked_by_user_id: validActorId }
        });
      expect(res.status).to.equal(400);
      expect(res.body.error).to.include('post_id');
    });

    it('should return 400 if actor is missing for user_liked_post', async () => {
      const res = await request(app)
        .post('/api/user-activity-events')
        .send({
          event_type: 'user_liked_post',
          payload: { user_id: validUserId, post_id: validPostId }
        });
      expect(res.status).to.equal(400);
      expect(res.body.error).to.include('liked_by_user_id');
    });

    it('should return 400 if user_id is not a valid UUID', async () => {
      const res = await request(app)
        .post('/api/user-activity-events')
        .send({
          event_type: 'user_liked_post',
          payload: { user_id: 'invalid-uuid', liked_by_user_id: validActorId, post_id: validPostId }
        });
      expect(res.status).to.equal(400);
      expect(res.body.error).to.include('UUID');
    });

    it('should return 202 and publish event to Kafka on valid payload', async () => {
      const res = await request(app)
        .post('/api/user-activity-events')
        .send({
          event_type: 'user_liked_post',
          payload: {
            user_id: validUserId,
            liked_by_user_id: validActorId,
            post_id: validPostId
          }
        });

      expect(res.status).to.equal(202);
      expect(res.body.message).to.equal('Event published successfully');
      expect(res.body.event_id).to.be.a('string');
      expect(publishStub.calledOnce).to.be.true;

      const publishedEvent = publishStub.firstCall.args[0];
      expect(publishedEvent.event_type).to.equal('user_liked_post');
      expect(publishedEvent.source).to.equal('api-service');
      expect(publishedEvent.payload.recipient_id).to.equal(validUserId);
      expect(publishedEvent.payload.user_id).to.equal(validActorId);
    });
  });

  describe('GET /api/users/:userId/notifications', () => {
    const validUserId = '11111111-1111-1111-1111-111111111111';

    it('should return 400 if userId is not a valid UUID', async () => {
      const res = await request(app).get('/api/users/invalid-uuid/notifications');
      expect(res.status).to.equal(400);
      expect(res.body.error).to.include('UUID');
    });

    it('should return 200 with notification list', async () => {
      const mockNotifications = [
        {
          notification_id: 'notif-1',
          recipient_user_id: validUserId,
          event_type: 'user_liked_post',
          message_content: 'User X liked your post',
          status: 'unread',
          created_at: new Date().toISOString(),
          processed_event_id: 'event-1'
        }
      ];
      queryStub.resolves([mockNotifications]);

      const res = await request(app).get(`/api/users/${validUserId}/notifications`);
      expect(res.status).to.equal(200);
      expect(res.body).to.deep.equal(mockNotifications);
      expect(queryStub.calledOnce).to.be.true;
    });
  });

  describe('PATCH /api/notifications/:notificationId/read', () => {
    const validNotifId = '99999999-9999-9999-9999-999999999999';

    it('should return 400 if notificationId is not a valid UUID', async () => {
      const res = await request(app).patch('/api/notifications/invalid-uuid/read');
      expect(res.status).to.equal(400);
      expect(res.body.error).to.include('UUID');
    });

    it('should return 404 if notification does not exist', async () => {
      queryStub.resolves([{ affectedRows: 0 }]);

      const res = await request(app).patch(`/api/notifications/${validNotifId}/read`);
      expect(res.status).to.equal(404);
      expect(res.body.error).to.include('not found');
    });

    it('should return 204 when marked read successfully', async () => {
      queryStub.resolves([{ affectedRows: 1 }]);

      const res = await request(app).patch(`/api/notifications/${validNotifId}/read`);
      expect(res.status).to.equal(204);
      expect(res.text).to.be.empty;
    });
  });
});
