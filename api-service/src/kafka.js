import { Kafka } from 'kafkajs';
import { config } from './config.js';

const kafka = new Kafka({
  clientId: config.kafka.clientId,
  brokers: config.kafka.brokers
});

const producer = kafka.producer();
let isConnected = false;

async function connectProducer() {
  if (!isConnected) {
    await producer.connect();
    isConnected = true;
    console.log('Kafka Producer connected successfully');
  }
  return producer;
}

async function disconnectProducer() {
  if (isConnected) {
    await producer.disconnect();
    isConnected = false;
    console.log('Kafka Producer disconnected');
  }
}

async function publishEvent(event) {
  const prod = await connectProducer();
  await prod.send({
    topic: config.kafka.topic,
    acks: -1, // Equivalent to acks=all in KafkaJS
    messages: [
      {
        key: event.payload.recipient_id || event.payload.user_id,
        value: JSON.stringify(event)
      }
    ]
  });
}

async function ensureTopicExists() {
  const admin = kafka.admin();
  try {
    await admin.connect();
    const topics = await admin.listTopics();
    if (!topics.includes(config.kafka.topic)) {
      console.log(`Topic '${config.kafka.topic}' does not exist, creating...`);
      await admin.createTopics({
        topics: [{
          topic: config.kafka.topic,
          numPartitions: 1,
          replicationFactor: 1
        }]
      });
      console.log(`Topic '${config.kafka.topic}' created successfully`);
    } else {
      console.log(`Topic '${config.kafka.topic}' already exists`);
    }
  } catch (error) {
    console.error('Failed to verify/create topic via Kafka Admin:', error.message);
  } finally {
    try {
      await admin.disconnect();
    } catch (e) {
      // Ignore disconnect errors
    }
  }
}

export const kafkaService = {
  connectProducer,
  disconnectProducer,
  publishEvent,
  ensureTopicExists
};
