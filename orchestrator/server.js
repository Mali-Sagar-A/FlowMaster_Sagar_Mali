require("@flowmaster/shared").tracing.initTracing();

const express = require("express");
const { logger, metrics } = require("@flowmaster/shared");

const { initDb } = require("./services/db");
const { initRedis } = require("./services/redis");
const { loadWorkflowDefinition } = require("./yaml/loader");
const { createKafkaRuntime } = require("./kafka/runtime");
const { createSagaOrchestrator } = require("./saga/orchestrator");
const { startTimeoutWorker } = require("./saga/timeoutWorker");
const { workflowsRouter } = require("./controllers/workflows");
const { healthRouter } = require("./controllers/health");

async function main() {
  const app = express();
  app.use(express.json({ limit: "1mb" }));

  const db = await initDb();
  const redis = await initRedis();
  const workflowDef = await loadWorkflowDefinition(process.env.WORKFLOW_YAML_PATH);

  const kafka = await createKafkaRuntime();
  const orchestrator = await createSagaOrchestrator({ db, redis, kafka, workflowDef });
  startTimeoutWorker({ redis, orchestrator });

  app.use("/health", healthRouter({ db, redis, kafka }));
  app.use("/workflows", workflowsRouter({ orchestrator }));
  app.get("/metrics", metrics.metricsMiddleware());

  const port = Number(process.env.PORT || 3000);
  app.listen(port, () => logger.info({ port }, "orchestrator listening"));

  await orchestrator.start();
}

main().catch((err) => {
  logger.error({ err }, "fatal startup error");
  process.exit(1);
});

