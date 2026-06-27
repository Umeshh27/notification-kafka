import express from 'express';
import { config } from './config.js';
import router from './routes.js';
import { kafkaService } from './kafka.js';
import { dbService } from './db.js';

const app = express();

app.use(express.json());

// Mount routes
app.use('/api', router);

// Health check endpoint for Docker / orchestration
app.get('/health', async (req, res) => {
  try {
    const pool = dbService.getDbPool();
    await pool.query('SELECT 1');
    return res.status(200).json({ status: 'UP', db: 'UP' });
  } catch (error) {
    return res.status(500).json({ status: 'DOWN', error: error.message });
  }
});

let server;

// Only start the server if this file is run directly (not in unit tests)
if (process.env.NODE_ENV !== 'test' && typeof global.it !== 'function') {
  server = app.listen(config.port, async () => {
    console.log(`API service running on port ${config.port}`);
    await kafkaService.ensureTopicExists();
  });

  const shutdown = async () => {
    console.log('Shutting down API service...');
    if (server) {
      server.close(async () => {
        try {
          await kafkaService.disconnectProducer();
          const pool = dbService.getDbPool();
          await pool.end();
          console.log('API Service connections closed. Exit successful.');
          process.exit(0);
        } catch (err) {
          console.error('Error during shutdown:', err);
          process.exit(1);
        }
      });
    } else {
      process.exit(0);
    }
  };

  process.on('SIGTERM', shutdown);
  process.on('SIGINT', shutdown);
}

export default app;
