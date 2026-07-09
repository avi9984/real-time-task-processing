const { createClient } = require('redis');

const client = createClient({
  url: process.env.REDIS_URL || 'redis://127.0.0.1:6379',
  RESP: 2
});

client.on('error', (err) => console.error('Redis Client Error', err));
client.on('connect', () => console.log('Redis Client Connected'));

const pubClient = client.duplicate();
const subClient = client.duplicate();

pubClient.on('error', (err) => console.error('Redis PubClient Error', err));
subClient.on('error', (err) => console.error('Redis SubClient Error', err));

const connectRedis = async () => {
  try {
    await client.connect();
    await pubClient.connect();
    await subClient.connect();
    
    console.log('Redis Pub/Sub clients connected successfully');
  } catch (error) {
    console.error('Failed to connect to Redis:', error);
    process.exit(1);
  }
};

module.exports = {
  client,
  pubClient,
  subClient,
  connectRedis
};
