const { kafka: kafkaShared, logger } = require("@flowmaster/shared");

function normalizeMessage(message) {
  const headers = {};
  for (const [k, v] of Object.entries(message.headers || {})) {
    headers[k] = Buffer.isBuffer(v) ? v.toString("utf8") : String(v);
  }
  return {
    key: message.key ? message.key.toString("utf8") : null,
    value: message.value ? message.value.toString("utf8") : null,
    headers
  };
}

async function createKafkaRuntime() {
  const kafka = kafkaShared.createKafka();
  const producer = await kafkaShared.createProducer(kafka);
  const consumer = await kafkaShared.createConsumer(kafka, process.env.KAFKA_GROUP_ID || "orchestrator-group");

  let connected = true;

  consumer.on(consumer.events.CRASH, (e) => {
    connected = false;
    logger.error({ err: e.payload.error }, "kafka consumer crashed");
  });
  consumer.on(consumer.events.CONNECT, () => {
    connected = true;
    logger.info("kafka consumer connected");
  });

  return {
    producer,
    consumer,
    normalizeMessage,
    async isConnected() {
      return connected;
    },
    async stop() {
      await Promise.allSettled([consumer.disconnect(), producer.disconnect()]);
    }
  };
}

module.exports = { createKafkaRuntime };

