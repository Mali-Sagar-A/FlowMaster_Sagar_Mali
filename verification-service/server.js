require("@flowmaster/shared").tracing.initTracing();

const express = require("express");
const IORedis = require("ioredis");
const { Queue, Worker } = require("bullmq");
const { logger, kafka: kafkaShared, metrics, circuitBreaker, otelKafka, tracing } = require("@flowmaster/shared");

const TOPICS = {
  WORKFLOW_COMMANDS: "workflow_commands",
  VERIFICATION_EVENTS: "verification_events",
  COMPENSATION_EVENTS: "compensation_events"
};

const COMMANDS = {
  START: "start_verification",
  REVERT: "revert_verification"
};

function stepStateKey(workflowId) {
  return `verification:done:${workflowId}`;
}

async function main() {
  const redis = new IORedis(process.env.REDIS_URL, { maxRetriesPerRequest: null });
  await redis.ping();

  const kafka = kafkaShared.createKafka();
  const producer = await kafkaShared.createProducer(kafka);
  const consumer = await kafkaShared.createConsumer(kafka, process.env.KAFKA_GROUP_ID || "verification-group");

  const producerBreaker = new circuitBreaker.CircuitBreaker({
    name: "kafka-produce",
    failureThreshold: 5,
    halfOpenAfterMs: 10000
  });

  const queue = new Queue("verification-jobs", {
    connection: redis,
    defaultJobOptions: {
      attempts: 5,
      backoff: { type: "exponential", delay: 1000 },
      removeOnComplete: true,
      removeOnFail: 100
    }
  });

  const stepTime = metrics.histograms.stepExecutionTime();

  const worker = new Worker(
    "verification-jobs",
    async (job) => {
      const { workflowId, eventId, headers } = job.data;
      const start = Date.now();

      // Idempotency: if already done, re-emit success and exit.
      const already = await redis.get(stepStateKey(workflowId));
      if (already) {
        await emit({
          producer,
          producerBreaker,
          topic: TOPICS.VERIFICATION_EVENTS,
          key: workflowId,
          headers,
          value: {
            event_id: eventId,
            type: "verification_success",
            workflow_id: workflowId,
            step_name: "verify_id",
            ts: new Date().toISOString(),
            idempotent_replay: true
          }
        });
        return;
      }

      // Simulate verification work
      await sleep(randInt(150, 600));
      const fail = Math.random() < Number(process.env.FAILURE_RATE || 0.15);

      if (fail) throw new Error("verification_failed_simulated");

      await redis.set(stepStateKey(workflowId), "1", "EX", 60 * 60);

      await emit({
        producer,
        producerBreaker,
        topic: TOPICS.VERIFICATION_EVENTS,
        key: workflowId,
        headers,
        value: {
          event_id: eventId,
          type: "verification_success",
          workflow_id: workflowId,
          step_name: "verify_id",
          ts: new Date().toISOString()
        }
      });

      stepTime.observe(
        { workflow_name: "loan_approval", step_name: "verify_id", service: "verification-service", outcome: "success" },
        (Date.now() - start) / 1000
      );
    },
    { connection: redis, concurrency: Number(process.env.WORKER_CONCURRENCY || 20) }
  );

  worker.on("failed", async (job, err) => {
    const { workflowId, eventId, headers } = job.data || {};
    if (!workflowId) return;

    // Only emit failure when job is fully exhausted
    if ((job.attemptsMade || 0) < (job.opts.attempts || 1)) return;

    await emit({
      producer,
      producerBreaker,
      topic: TOPICS.VERIFICATION_EVENTS,
      key: workflowId,
      headers,
      value: {
        event_id: eventId,
        type: "verification_failed",
        workflow_id: workflowId,
        step_name: "verify_id",
        ts: new Date().toISOString(),
        error: String(err?.message || err)
      }
    });
  });

  await consumer.subscribe({ topic: TOPICS.WORKFLOW_COMMANDS });
  await consumer.subscribe({ topic: TOPICS.COMPENSATION_EVENTS });

  const tracer = tracing.getTracer("verification-service");

  await consumer.run({
    eachMessage: async ({ topic, message }) => {
      const headers = normalizeHeaders(message.headers);
      const ctx = otelKafka.extractContextFromHeaders(headers);

      const raw = message.value?.toString("utf8");
      if (!raw) return;
      let evt;
      try {
        evt = JSON.parse(raw);
      } catch {
        return;
      }

      const workflowId = evt.workflow_id;
      const type = evt.type;
      if (!workflowId || !type) return;

      const span = otelKafka.startConsumerSpan(
        tracer,
        `${topic} ${type}`,
        ctx,
        otelKafka.spanAttrsFromKafka({
          topic,
          key: message.key?.toString("utf8"),
          type,
          workflowId,
          stepName: evt.step_name
        })
      );

      try {
        if (topic === TOPICS.WORKFLOW_COMMANDS && type === COMMANDS.START) {
          // JobId ensures BullMQ dedupe per workflow+step
          await queue.add(
            "verify_id",
            { workflowId, eventId: evt.event_id, headers },
            { jobId: `verify_id:${workflowId}` }
          );
        }

        if (topic === TOPICS.COMPENSATION_EVENTS && type === COMMANDS.REVERT) {
          await handleCompensation({ workflowId, producer, producerBreaker, headers, redis });
        }
      } finally {
        span.end();
      }
    }
  });

  const app = express();
  app.get("/health", async (_req, res) => {
    const ok = (await redis.ping()) === "PONG";
    res.status(ok ? 200 : 503).json({ ok });
  });
  app.get("/metrics", metrics.metricsMiddleware());
  const port = Number(process.env.PORT || 3001);
  app.listen(port, () => logger.info({ port }, "verification-service listening"));
}

async function handleCompensation({ workflowId, producer, producerBreaker, headers, redis }) {
  await redis.del(stepStateKey(workflowId));
  await emit({
    producer,
    producerBreaker,
    topic: TOPICS.COMPENSATION_EVENTS,
    key: workflowId,
    headers,
    value: {
      event_id: headers.event_id || undefined,
      type: "compensation_verify_id_done",
      workflow_id: workflowId,
      step_name: "verify_id",
      ts: new Date().toISOString()
    }
  });
}

async function emit({ producer, producerBreaker, topic, key, headers, value }) {
  const outHeaders = otelKafka.injectTraceHeaders({ ...(headers || {}), type: value.type, workflow_id: value.workflow_id });
  await producerBreaker.exec(() =>
    producer.send({
      topic,
      messages: [{ key, value: JSON.stringify(value), headers: outHeaders }]
    })
  );
}

function normalizeHeaders(headers) {
  const out = {};
  for (const [k, v] of Object.entries(headers || {})) {
    out[k] = Buffer.isBuffer(v) ? v.toString("utf8") : String(v);
  }
  return out;
}

function sleep(ms) {
  return new Promise((r) => setTimeout(r, ms));
}

function randInt(min, max) {
  return Math.floor(Math.random() * (max - min + 1)) + min;
}

main().catch((err) => {
  logger.error({ err }, "fatal startup error");
  process.exit(1);
});

