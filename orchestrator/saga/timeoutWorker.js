const { Worker } = require("bullmq");
const { logger, ids } = require("@flowmaster/shared");

/**
 * Step-timeout worker:
 * - If a step command was issued but no result event arrived, re-issues the step command via Outbox.
 * - Safety relies on idempotency in downstream services (dedupe by command event_id and workflow+step).
 */
function startTimeoutWorker({ redis, orchestrator }) {
  const worker = new Worker(
    "workflow-step-timeouts",
    async (job) => {
      const { workflowId, stepName } = job.data || {};
      if (!workflowId || !stepName) return;

      // If the workflow already advanced past this step, no retry.
      const wf = await orchestrator.getWorkflowLight(workflowId);
      if (!wf) return;

      if (wf.status === "COMPLETED" || wf.status === "FAILED") return;
      if (wf.current_step && wf.current_step !== stepName) return;

      await orchestrator.retryStep(workflowId, stepName, {
        reason: "timeout",
        retry_event_id: ids.newUuid()
      });
    },
    { connection: redis, concurrency: Number(process.env.TIMEOUT_WORKER_CONCURRENCY || 10) }
  );

  worker.on("failed", (job, err) => {
    logger.warn({ jobId: job?.id, err }, "timeout job failed");
  });
  worker.on("error", (err) => {
    logger.error({ err }, "timeout worker error");
  });

  return worker;
}

module.exports = { startTimeoutWorker };

