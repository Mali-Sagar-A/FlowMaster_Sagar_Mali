const { ids, logger, metrics } = require("@flowmaster/shared");
const { WORKFLOW_STATUS } = require("./constants");
const { OutboxPublisher } = require("./outboxPublisher");
const { TimeoutScheduler } = require("./timeoutScheduler");
const { applyEvent } = require("./stateMachine");

const TOPICS = {
  WORKFLOW_COMMANDS: "workflow_commands",
  VERIFICATION_EVENTS: "verification_events",
  CREDIT_EVENTS: "credit_events",
  COMPENSATION_EVENTS: "compensation_events"
};

function cacheKey(id) {
  return `wf:${id}`;
}

async function createSagaOrchestrator({ db, redis, kafka, workflowDef }) {
  const outbox = new OutboxPublisher({ db, kafka });
  const timeouts = new TimeoutScheduler({ redis });

  const workflowLatency = metrics.histograms.workflowLatency();
  const workflowFailures = metrics.counters.workflowFailures();

  async function start() {
    await outbox.start();
    await startConsumers();
    await recoverUnfinishedWorkflows();
  }

  async function startConsumers() {
    const { consumer, normalizeMessage } = kafka;
    await consumer.subscribe({ topic: TOPICS.VERIFICATION_EVENTS });
    await consumer.subscribe({ topic: TOPICS.CREDIT_EVENTS });
    await consumer.subscribe({ topic: TOPICS.COMPENSATION_EVENTS });

    await consumer.run({
      autoCommit: true,
      eachMessage: async ({ topic, message }) => {
        const m = normalizeMessage(message);
        if (!m.value) return;
        let evt;
        try {
          evt = JSON.parse(m.value);
        } catch (err) {
          logger.warn({ topic, err }, "invalid json message");
          return;
        }

        const workflowId = evt.workflow_id;
        const eventType = evt.type;
        const stepName = evt.step_name || null;
        const eventId = evt.event_id || m.headers["event_id"];

        if (!workflowId || !eventType) return;

        // Idempotency: avoid double-applying the same event_id
        if (eventId) {
          const inserted = await tryInsertEventOnce(db, {
            id: eventId,
            workflow_id: workflowId,
            step_name: stepName,
            event_type: eventType,
            payload: evt
          });
          if (!inserted) return;
        } else {
          // Fallback: store without dedupe key (still preserves history)
          await insertEvent(db, {
            id: ids.newUuid(),
            workflow_id: workflowId,
            step_name: stepName,
            event_type: eventType,
            payload: evt
          });
        }

        await handleExternalEvent({ workflowId, eventType, stepName, payload: evt });
      }
    });
  }

  async function startWorkflow({ workflowName, input }) {
    if (workflowName !== workflowDef.name) {
      throw new Error(`Unknown workflow: ${workflowName}`);
    }

    const workflowId = ids.newUuid();
    const createdAt = new Date();

    await db.query(
      `insert into workflows(id, workflow_name, status, current_step, input, created_at, updated_at, started_at)
       values ($1, $2, $3, $4, $5::jsonb, now(), now(), now())`,
      [workflowId, workflowName, WORKFLOW_STATUS.STARTED, workflowDef.steps[0]?.name || null, JSON.stringify(input || {})]
    );

    const startedEvent = {
      event_id: ids.newUuid(),
      type: "workflow_started",
      workflow_id: workflowId,
      workflow_name: workflowName,
      ts: createdAt.toISOString(),
      payload: input || {}
    };

    await insertEvent(db, {
      id: startedEvent.event_id,
      workflow_id: workflowId,
      step_name: null,
      event_type: startedEvent.type,
      payload: startedEvent
    });

    await issueStepCommand({ workflowId, stepIndex: 0 });

    return { workflow_id: workflowId, status: WORKFLOW_STATUS.STARTED };
  }

  async function getWorkflow(workflowId) {
    const cached = await redis.get(cacheKey(workflowId));
    if (cached) return JSON.parse(cached);

    const { rows } = await db.query(
      "select id, workflow_name, status, current_step, input, created_at, updated_at, started_at, completed_at from workflows where id = $1",
      [workflowId]
    );
    if (!rows[0]) return null;

    const { rows: ev } = await db.query(
      "select id, step_name, event_type, payload, ts from workflow_events where workflow_id = $1 order by ts asc",
      [workflowId]
    );

    const result = { ...rows[0], events: ev };
    await redis.set(cacheKey(workflowId), JSON.stringify(result), "EX", 10);
    return result;
  }

  async function getWorkflowLight(workflowId) {
    const { rows } = await db.query("select id, status, current_step, started_at from workflows where id = $1", [workflowId]);
    return rows[0] || null;
  }

  async function handleExternalEvent({ workflowId, eventType, stepName, payload }) {
    const wf = await loadWorkflow(db, workflowId);
    if (!wf) return;

    const startedAt = wf.started_at ? new Date(wf.started_at).getTime() : Date.now();

    const sm = applyEvent({ workflowDef, workflow: wf, eventType, stepName, payload });
    if (!sm.changed) return;

    await persistWorkflowState(db, workflowId, sm.status, sm.currentStepName);
    await redis.del(cacheKey(workflowId));

    if (sm.action?.type === "ISSUE_STEP") {
      await issueStepCommand({ workflowId, stepIndex: sm.action.stepIndex });
    } else if (sm.action?.type === "COMPENSATE") {
      await issueCompensation({ workflowId, stepIndex: sm.action.stepIndex });
    } else if (sm.action?.type === "COMPENSATE_DONE") {
      await finalizeFailure({ workflowId, reason: sm.action.reason, startedAtMs: startedAt });
    } else if (sm.action?.type === "SUCCESS_DONE") {
      await finalizeSuccess({ workflowId, startedAtMs: startedAt });
    }
  }

  async function issueStepCommand({ workflowId, stepIndex }) {
    const step = workflowDef.steps[stepIndex];
    if (!step) return;

    const command = {
      event_id: ids.newUuid(),
      type: step.action.type,
      workflow_id: workflowId,
      step_name: step.name,
      workflow_name: workflowDef.name,
      ts: new Date().toISOString()
    };

    await outbox.enqueue({
      id: ids.newUuid(),
      workflowId,
      topic: step.action.topic,
      key: workflowId,
      value: command,
      headers: { event_id: command.event_id, type: command.type, workflow_id: workflowId, step_name: step.name }
    });

    await timeouts.scheduleStepTimeout({
      workflowId,
      stepName: step.name,
      actionType: step.action.type
    });
  }

  async function retryStep(workflowId, stepName, meta) {
    const idx = workflowDef.steps.findIndex((s) => s.name === stepName);
    if (idx < 0) return;
    const step = workflowDef.steps[idx];
    const command = {
      event_id: meta?.retry_event_id || ids.newUuid(),
      type: step.action.type,
      workflow_id: workflowId,
      step_name: step.name,
      workflow_name: workflowDef.name,
      ts: new Date().toISOString(),
      retry: { reason: meta?.reason || "retry" }
    };
    await outbox.enqueue({
      id: ids.newUuid(),
      workflowId,
      topic: step.action.topic,
      key: workflowId,
      value: command,
      headers: { event_id: command.event_id, type: command.type, workflow_id: workflowId, step_name: step.name }
    });
  }

  async function issueCompensation({ workflowId, stepIndex }) {
    const step = workflowDef.steps[stepIndex];
    if (!step?.compensation) return;

    const command = {
      event_id: ids.newUuid(),
      type: step.compensation.type,
      workflow_id: workflowId,
      step_name: step.name,
      workflow_name: workflowDef.name,
      ts: new Date().toISOString()
    };

    await outbox.enqueue({
      id: ids.newUuid(),
      workflowId,
      topic: step.compensation.topic,
      key: workflowId,
      value: command,
      headers: { event_id: command.event_id, type: command.type, workflow_id: workflowId, step_name: step.name }
    });
  }

  async function finalizeSuccess({ workflowId, startedAtMs }) {
    await db.query("update workflows set status = $2, updated_at = now(), completed_at = now() where id = $1", [
      workflowId,
      WORKFLOW_STATUS.COMPLETED
    ]);
    await redis.del(cacheKey(workflowId));
    workflowLatency.observe({ workflow_name: workflowDef.name, status: "success" }, (Date.now() - startedAtMs) / 1000);
  }

  async function finalizeFailure({ workflowId, reason, startedAtMs }) {
    await db.query("update workflows set status = $2, updated_at = now(), completed_at = now() where id = $1", [
      workflowId,
      WORKFLOW_STATUS.FAILED
    ]);
    await redis.del(cacheKey(workflowId));
    workflowFailures.inc({ workflow_name: workflowDef.name, step_name: reason?.step || "unknown", reason: reason?.type || "failure" });
    workflowLatency.observe({ workflow_name: workflowDef.name, status: "failed" }, (Date.now() - startedAtMs) / 1000);
  }

  async function recoverUnfinishedWorkflows() {
    const { rows } = await db.query(
      "select id from workflows where status in ($1,$2,$3) order by created_at asc limit 5000",
      [WORKFLOW_STATUS.STARTED, WORKFLOW_STATUS.STEP_COMPLETED, WORKFLOW_STATUS.COMPENSATING]
    );
    for (const r of rows) {
      await rebuildAndResume(r.id);
    }
  }

  async function rebuildAndResume(workflowId) {
    const wf = await loadWorkflow(db, workflowId);
    if (!wf) return;

    const { rows: ev } = await db.query(
      "select event_type, step_name, payload, ts from workflow_events where workflow_id = $1 order by ts asc",
      [workflowId]
    );

    let state = { status: WORKFLOW_STATUS.STARTED, currentStepIndex: 0, completedSteps: new Set(), compensating: false };
    for (const e of ev) {
      const sm = applyEvent({ workflowDef, workflow: wf, eventType: e.event_type, stepName: e.step_name, payload: e.payload });
      if (sm.changed) {
        // best-effort: keep latest
        state = sm.snapshot;
      }
    }

    // Resume: if we are mid-step and no terminal event has been seen, re-issue step command via outbox.
    if (wf.status === WORKFLOW_STATUS.STARTED || wf.status === WORKFLOW_STATUS.STEP_COMPLETED) {
      const idx = state.currentStepIndex ?? 0;
      await issueStepCommand({ workflowId, stepIndex: idx });
    }

    if (wf.status === WORKFLOW_STATUS.COMPENSATING) {
      const idx = state.currentStepIndex ?? 0;
      await issueCompensation({ workflowId, stepIndex: idx });
    }
  }

  return { start, startWorkflow, getWorkflow, getWorkflowLight, retryStep };
}

async function loadWorkflow(db, workflowId) {
  const { rows } = await db.query("select * from workflows where id = $1", [workflowId]);
  return rows[0] || null;
}

async function persistWorkflowState(db, workflowId, status, currentStepName) {
  await db.query("update workflows set status = $2, current_step = $3, updated_at = now() where id = $1", [
    workflowId,
    status,
    currentStepName
  ]);
}

async function insertEvent(db, e) {
  await db.query(
    "insert into workflow_events(id, workflow_id, step_name, event_type, payload) values ($1,$2,$3,$4,$5::jsonb)",
    [e.id, e.workflow_id, e.step_name, e.event_type, JSON.stringify(e.payload || {})]
  );
}

async function tryInsertEventOnce(db, e) {
  const res = await db.query(
    "insert into workflow_events(id, workflow_id, step_name, event_type, payload) values ($1,$2,$3,$4,$5::jsonb) on conflict (id) do nothing",
    [e.id, e.workflow_id, e.step_name, e.event_type, JSON.stringify(e.payload || {})]
  );
  return res.rowCount === 1;
}

module.exports = { createSagaOrchestrator, TOPICS };

