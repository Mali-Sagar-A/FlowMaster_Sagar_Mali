const { diag, DiagConsoleLogger, DiagLogLevel, trace, context, propagation } = require("@opentelemetry/api");
const { NodeSDK } = require("@opentelemetry/sdk-node");
const { getNodeAutoInstrumentations } = require("@opentelemetry/auto-instrumentations-node");
const { OTLPTraceExporter } = require("@opentelemetry/exporter-trace-otlp-http");

function initTracing() {
  if (process.env.OTEL_DIAGNOSTIC_LOG_LEVEL) {
    diag.setLogger(new DiagConsoleLogger(), DiagLogLevel[process.env.OTEL_DIAGNOSTIC_LOG_LEVEL] || DiagLogLevel.INFO);
  }

  const endpoint = process.env.OTEL_EXPORTER_OTLP_ENDPOINT;
  const exporter = endpoint ? new OTLPTraceExporter({ url: `${endpoint.replace(/\/$/, "")}/v1/traces` }) : undefined;

  const sdk = new NodeSDK({
    traceExporter: exporter,
    instrumentations: [getNodeAutoInstrumentations()]
  });

  sdk.start();

  process.on("SIGTERM", async () => {
    try {
      await sdk.shutdown();
    } finally {
      process.exit(0);
    }
  });

  return sdk;
}

function getTracer(name = process.env.OTEL_SERVICE_NAME || "flowmaster") {
  return trace.getTracer(name);
}

module.exports = { initTracing, getTracer, context, propagation };

