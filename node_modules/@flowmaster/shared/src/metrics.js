const client = require("prom-client");

const registry = new client.Registry();
client.collectDefaultMetrics({ register: registry });

function createOrGetMetric(factory, name, config) {
  const existing = registry.getSingleMetric(name);
  if (existing) return existing;
  return factory({ ...config, name, registers: [registry] });
}

const counters = {
  workflowFailures: (labels = ["workflow_name", "step_name", "reason"]) =>
    createOrGetMetric(
      (cfg) => new client.Counter(cfg),
      "workflow_failures_total",
      { help: "Total workflow failures", labelNames: labels }
    )
};

const histograms = {
  workflowLatency: (labels = ["workflow_name", "status"]) =>
    createOrGetMetric(
      (cfg) => new client.Histogram(cfg),
      "workflow_latency_seconds",
      {
        help: "Workflow end-to-end latency in seconds",
        labelNames: labels,
        buckets: [0.1, 0.25, 0.5, 1, 2, 5, 10, 20, 60]
      }
    ),
  stepExecutionTime: (labels = ["workflow_name", "step_name", "service", "outcome"]) =>
    createOrGetMetric(
      (cfg) => new client.Histogram(cfg),
      "step_execution_time_seconds",
      {
        help: "Step execution time in seconds",
        labelNames: labels,
        buckets: [0.01, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10]
      }
    )
};

function metricsMiddleware() {
  return async (req, res) => {
    res.setHeader("Content-Type", registry.contentType);
    res.end(await registry.metrics());
  };
}

module.exports = { registry, counters, histograms, metricsMiddleware };

