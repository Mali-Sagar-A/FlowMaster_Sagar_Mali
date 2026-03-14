const { Kafka, logLevel } = require("kafkajs");
const logger = require("./logger");

function createKafka() {
  const brokers = (process.env.KAFKA_BROKERS || "localhost:9092")
    .split(",")
    .map((s) => s.trim())
    .filter(Boolean);

  const clientId = process.env.KAFKA_CLIENT_ID || process.env.OTEL_SERVICE_NAME || "flowmaster";

  return new Kafka({
    clientId,
    brokers,
    logLevel: logLevel.NOTHING,
    logCreator: () => ({ level, log }) => {
      const { message, ...rest } = log;
      const lvl = level >= 4 ? "error" : level >= 3 ? "warn" : level >= 2 ? "info" : "debug";
      logger[lvl]({ kafka: rest }, message);
    }
  });
}

async function createProducer(kafka) {
  const producer = kafka.producer({
    allowAutoTopicCreation: true,
    idempotent: true,
    maxInFlightRequests: 1
  });
  await producer.connect();
  return producer;
}

async function createConsumer(kafka, groupId) {
  const consumer = kafka.consumer({ groupId, allowAutoTopicCreation: true });
  await consumer.connect();
  return consumer;
}

module.exports = { createKafka, createProducer, createConsumer };

