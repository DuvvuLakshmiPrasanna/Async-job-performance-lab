const IORedis = require('ioredis');
const config = require('./config');

// BullMQ requires maxRetriesPerRequest to be null on the connection it manages.
const connection = new IORedis(config.redisUrl, {
  maxRetriesPerRequest: null,
});

connection.on('error', (err) => {
  console.error('[redis] Connection error:', err.message);
});

module.exports = connection;
