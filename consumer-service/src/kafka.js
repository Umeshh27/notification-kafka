import { Kafka } from 'kafkajs';
import { config } from './config.js';
import { handlerService } from './handler.js';

const kafka = new Kafka({
  clientId: config.kafka.clientId,
  brokers: config.kafka.brokers
});

const consumer = kafka.consumer({
  groupId: config.kafka.groupId
});

let isConnected = false;

async function connectConsumer() {
  if (!isConnected) {
    await consumer.connect();
    await consumer.subscribe({
      topic: config.kafka.topic,
      fromBeginning: true
    });
    isConnected = true;
    console.log(`Kafka Consumer connected and subscribed to topic: ${config.kafka.topic}`);
  }
  return consumer;
}

export async function disconnectConsumer() {
  if (isConnected) {
    await consumer.disconnect();
    isConnected = false;
    console.log('Kafka Consumer disconnected');
  }
}

export async function startPolling() {
  const cons = await connectConsumer();

  await cons.run({
    autoCommit: false,
    eachMessage: async ({ topic, partition, message }) => {
      try {
        const payloadString = message.value.toString();
        const event = JSON.parse(payloadString);
        console.log(`Processing event_type: ${event.event_type}, event_id: ${event.event_id}`);

        const notification = handlerService.mapEventToNotification(event);
        await handlerService.insertNotification(notification);

        // Commit offset manually after successful database insert or duplicate skip
        const nextOffset = (BigInt(message.offset) + 1n).toString();
        await cons.commitOffsets([
          { topic, partition, offset: nextOffset }
        ]);
      } catch (err) {
        console.error('Error processing event message:', err.message);

        // If it's a validation error or syntax error (poison pill), commit offset and proceed
        if (err instanceof SyntaxError || err.message.includes('Invalid event') || err.message.includes('Unsupported event type')) {
          const nextOffset = (BigInt(message.offset) + 1n).toString();
          await cons.commitOffsets([
            { topic, partition, offset: nextOffset }
          ]);
          console.warn(`Poison pill message committed to prevent consumer crash loop. Error: ${err.message}`);
        } else {
          // Re-throw database connection errors or infrastructure issues to crash and retry
          throw err;
        }
      }
    }
  });
}
