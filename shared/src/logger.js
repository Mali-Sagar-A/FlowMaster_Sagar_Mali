const pino = require("pino");

const level = process.env.LOG_LEVEL || (process.env.NODE_ENV === "production" ? "info" : "debug");

module.exports = pino({
  level,
  base: {
    service: process.env.OTEL_SERVICE_NAME || process.env.SERVICE_NAME || "unknown-service"
  },
  redact: {
    paths: ["req.headers.authorization"],
    remove: true
  }
});

