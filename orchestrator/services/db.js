const { Pool } = require("pg");
const { logger } = require("@flowmaster/shared");

let pool;

async function initDb() {
  const connectionString = process.env.POSTGRES_URL;
  if (!connectionString) throw new Error("POSTGRES_URL is required");

  pool = new Pool({
    connectionString,
    max: Number(process.env.PG_POOL_MAX || 20)
  });

  await pool.query("select 1");
  await ensureSchema(pool);
  logger.info("postgres connected");

  return pool;
}

async function ensureSchema(db) {
  await db.query(`
    create table if not exists workflows (
      id uuid primary key,
      workflow_name text not null,
      status text not null,
      current_step text,
      input jsonb not null default '{}'::jsonb,
      created_at timestamptz not null default now(),
      updated_at timestamptz not null default now(),
      started_at timestamptz,
      completed_at timestamptz
    );
  `);

  await db.query(`
    create table if not exists workflow_events (
      id uuid primary key,
      workflow_id uuid not null references workflows(id) on delete cascade,
      step_name text,
      event_type text not null,
      payload jsonb not null default '{}'::jsonb,
      ts timestamptz not null default now()
    );
  `);
  await db.query(`create index if not exists idx_workflow_events_wf_ts on workflow_events(workflow_id, ts);`);

  await db.query(`
    create table if not exists outbox_events (
      id uuid primary key,
      workflow_id uuid not null references workflows(id) on delete cascade,
      topic text not null,
      key text not null,
      value jsonb not null,
      headers jsonb not null default '{}'::jsonb,
      status text not null default 'PENDING',
      created_at timestamptz not null default now(),
      sent_at timestamptz,
      attempts int not null default 0,
      last_error text
    );
  `);
  await db.query(`create index if not exists idx_outbox_pending on outbox_events(status, created_at);`);
}

module.exports = { initDb };

