const { context, propagation, trace } = require("@opentelemetry/api");

function injectTraceHeaders(headers = {}) {
  const carrier = { ...headers };
  propagation.inject(context.active(), carrier, {
    set: (c, k, v) => {
      c[k] = String(v);
    }
  });
  return carrier;
}

function extractContextFromHeaders(headers = {}) {
  const carrier = { ...headers };
  return propagation.extract(context.active(), carrier, {
    get: (c, k) => c[k],
    keys: (c) => Object.keys(c)
  });
}

function spanAttrsFromKafka({ topic, key, type, workflowId, stepName }) {
  return {
    "messaging.system": "kafka",
    "messaging.destination": topic,
    "messaging.message_id": undefined,
    "messaging.kafka.message_key": key || undefined,
    "flowmaster.event_type": type || undefined,
    "flowmaster.workflow_id": workflowId || undefined,
    "flowmaster.step_name": stepName || undefined
  };
}

function startConsumerSpan(tracer, name, parentCtx, attrs) {
  return tracer.startSpan(name, { kind: 1, attributes: attrs }, parentCtx); // 1 = CONSUMER
}

function startProducerSpan(tracer, name, attrs) {
  return tracer.startSpan(name, { kind: 2, attributes: attrs }); // 2 = PRODUCER
}

module.exports = {
  injectTraceHeaders,
  extractContextFromHeaders,
  spanAttrsFromKafka,
  startConsumerSpan,
  startProducerSpan,
  trace
};

