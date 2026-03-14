const IORedis = require("ioredis");
const { logger } = require("@flowmaster/shared");

let client;

async function initRedis() {
  const url = process.env.REDIS_URL;
  if (!url) throw new Error("REDIS_URL is required");

  client = new IORedis(url, {
    maxRetriesPerRequest: null,
    enableReadyCheck: true
  });
  await client.ping();
  logger.info("redis connected");
  return client;
}

module.exports = { initRedis };

