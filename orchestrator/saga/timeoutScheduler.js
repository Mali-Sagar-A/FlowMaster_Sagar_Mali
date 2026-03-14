const { Queue } = require("bullmq");
const { logger } = require("@flowmaster/shared");

class TimeoutScheduler {
  constructor({ redis }) {
    this.redis = redis;
    this.queue = new Queue("workflow-step-timeouts", {
      connection: redis,
      defaultJobOptions: {
        attempts: 5,
        backoff: { type: "exponential", delay: 2000 },
        removeOnComplete: true,
        removeOnFail: 100
      }
    });
  }

  async scheduleStepTimeout({ workflowId, stepName, actionType }) {
    const id = `timeout:${workflowId}:${stepName}`;
    await this.queue.add(
      "step-timeout",
      { workflowId, stepName, actionType },
      {
        jobId: id,
        delay: Number(process.env.STEP_TIMEOUT_MS || 10000)
      }
    );
  }
}

module.exports = { TimeoutScheduler };

