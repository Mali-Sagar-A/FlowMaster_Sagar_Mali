const { WORKFLOW_STATUS } = require("./constants");

function stepIndexByName(workflowDef, stepName) {
  return workflowDef.steps.findIndex((s) => s.name === stepName);
}

function applyEvent({ workflowDef, workflow, eventType, stepName, payload }) {
  const snapshot = {
    status: workflow.status,
    currentStepIndex: workflow.current_step ? stepIndexByName(workflowDef, workflow.current_step) : 0,
    currentStepName: workflow.current_step || workflowDef.steps[0]?.name || null,
    // best-effort snapshot for recovery; not persisted in DB
    completedSteps: new Set(),
    compensating: workflow.status === WORKFLOW_STATUS.COMPENSATING
  };

  let changed = false;
  let action = null;

  const stepIdx = stepName ? stepIndexByName(workflowDef, stepName) : -1;

  // Success events
  if (stepIdx >= 0) {
    const step = workflowDef.steps[stepIdx];
    if (eventType === step.success_event.type) {
      changed = true;
      snapshot.completedSteps.add(step.name);
      const nextIdx = stepIdx + 1;
      if (nextIdx >= workflowDef.steps.length) {
        snapshot.status = WORKFLOW_STATUS.COMPLETED;
        action = { type: "SUCCESS_DONE" };
      } else {
        snapshot.status = WORKFLOW_STATUS.STEP_COMPLETED;
        snapshot.currentStepIndex = nextIdx;
        snapshot.currentStepName = workflowDef.steps[nextIdx].name;
        action = { type: "ISSUE_STEP", stepIndex: nextIdx };
      }
    }

    if (eventType === step.failure_event.type) {
      changed = true;
      const lastCompletedIdx = stepIdx - 1;
      if (lastCompletedIdx < 0) {
        // First step failed; nothing to compensate.
        snapshot.status = WORKFLOW_STATUS.FAILED;
        action = { type: "COMPENSATE_DONE", reason: { type: eventType, step: step.name, payload } };
      } else {
        snapshot.status = WORKFLOW_STATUS.COMPENSATING;
        snapshot.compensating = true;
        snapshot.currentStepIndex = lastCompletedIdx;
        snapshot.currentStepName = workflowDef.steps[lastCompletedIdx]?.name || null;
        action = { type: "COMPENSATE", stepIndex: lastCompletedIdx };
        action.reason = { type: eventType, step: step.name, payload };
      }
    }
  }

  // Compensation success: step has been reverted; move to previous executed step
  if (workflow.status === WORKFLOW_STATUS.COMPENSATING && stepIdx >= 0) {
    const step = workflowDef.steps[stepIdx];
    const compensatedType = `compensation_${step.name}_done`;
    if (eventType === compensatedType) {
      changed = true;
      const prevIdx = stepIdx - 1;
      if (prevIdx < 0) {
        snapshot.status = WORKFLOW_STATUS.FAILED;
        action = { type: "COMPENSATE_DONE", reason: payload?.reason || { type: "failed" } };
      } else {
        snapshot.currentStepIndex = prevIdx;
        snapshot.currentStepName = workflowDef.steps[prevIdx].name;
        action = { type: "COMPENSATE", stepIndex: prevIdx };
      }
    }
  }

  return {
    changed,
    status: snapshot.status,
    currentStepName: snapshot.currentStepName,
    action,
    snapshot
  };
}

module.exports = { applyEvent };

