import { startPolling, disconnectConsumer } from './kafka.js';
import { dbService } from './db.js';

const start = async () => {
  console.log('Starting Kafka Consumer service...');
  try {
    await startPolling();
  } catch (err) {
    console.error('Fatal error in consumer polling loop:', err);
    process.exit(1);
  }
};

const shutdown = async () => {
  console.log('Shutting down Consumer service...');
  try {
    await disconnectConsumer();
    const pool = dbService.getDbPool();
    await pool.end();
    console.log('Consumer Service connections closed. Exit successful.');
    process.exit(0);
  } catch (err) {
    console.error('Error during shutdown:', err);
    process.exit(1);
  }
};

process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);

// Only boot if not running unit tests
if (process.env.NODE_ENV !== 'test' && typeof global.it !== 'function') {
  start();
}
