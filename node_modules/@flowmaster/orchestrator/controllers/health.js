const express = require("express");

function healthRouter({ db, redis, kafka }) {
  const router = express.Router();

  router.get("/", async (_req, res) => {
    const checks = {
      postgres: false,
      redis: false,
      kafka: false
    };

    try {
      await db.query("select 1");
      checks.postgres = true;
    } catch {}

    try {
      await redis.ping();
      checks.redis = true;
    } catch {}

    try {
      checks.kafka = await kafka.isConnected();
    } catch {}

    const ok = checks.postgres && checks.redis && checks.kafka;
    res.status(ok ? 200 : 503).json({ ok, checks });
  });

  return router;
}

module.exports = { healthRouter };

