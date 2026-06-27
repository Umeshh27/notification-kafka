import dotenv from 'dotenv';
dotenv.config();

export const config = {
  db: {
    host: process.env.DB_HOST || 'localhost',
    port: parseInt(process.env.DB_PORT || '3306', 10),
    user: process.env.DB_USER || 'notification_user',
    password: process.env.DB_PASSWORD || 'notification_pass',
    database: process.env.DB_NAME || 'notification_db'
  },
  kafka: {
    brokers: (process.env.KAFKA_BROKERS || 'localhost:9092').split(','),
    clientId: process.env.KAFKA_CLIENT_ID || 'consumer-service',
    topic: process.env.KAFKA_TOPIC || 'user-activity',
    groupId: process.env.KAFKA_CONSUMER_GROUP || 'notification-consumer-group'
  }
};
