const { ids, logger, time } = require("@flowmaster/shared");

class OutboxPublisher {
  constructor({ db, kafka }) {
    this.db = db;
    this.kafka = kafka;
    this.running = false;
  }

  async enqueue({ id, workflowId, topic, key, value, headers }) {
    await this.db.query(
      `insert into outbox_events(id, workflow_id, topic, key, value, headers, status)
       values ($1,$2,$3,$4,$5::jsonb,$6::jsonb,'PENDING')`,
      [id || ids.newUuid(), workflowId, topic, key, JSON.stringify(value), JSON.stringify(headers || {})]
    );
  }

  async start() {
    if (this.running) return;
    this.running = true;
    this.loop().catch((err) => logger.error({ err }, "outbox publisher loop failed"));
  }

  async loop() {
    while (this.running) {
      const batch = await this.db.query(
        `
        with next as (
          select id
          from outbox_events
          where status = 'PENDING'
          order by created_at asc
          limit 50
          for update skip locked
        )
        update outbox_events
        set status = 'SENDING', attempts = attempts + 1
        where id in (select id from next)
        returning id, workflow_id, topic, key, value, headers, attempts;
      `
      );

      if (batch.rows.length === 0) {
        await time.sleep(200);
        continue;
      }

      for (const row of batch.rows) {
        try {
          await this.kafka.producer.send({
            topic: row.topic,
            messages: [
              {
                key: row.key,
                value: JSON.stringify(row.value),
                headers: Object.fromEntries(Object.entries(row.headers || {}).map(([k, v]) => [k, String(v)]))
              }
            ]
          });

          await this.db.query("update outbox_events set status='SENT', sent_at=now(), last_error=null where id=$1", [row.id]);
        } catch (err) {
          logger.warn({ err, outbox_id: row.id, topic: row.topic }, "outbox publish failed");
          await this.db.query("update outbox_events set status='PENDING', last_error=$2 where id=$1", [
            row.id,
            String(err?.message || err)
          ]);
          await time.sleep(Math.min(2000, 100 * row.attempts));
        }
      }
    }
  }
}

module.exports = { OutboxPublisher };

