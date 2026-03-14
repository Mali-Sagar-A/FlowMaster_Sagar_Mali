const express = require("express");

function workflowsRouter({ orchestrator }) {
  const router = express.Router();

  router.post("/", async (req, res, next) => {
    try {
      const { applicant } = req.body || {};
      const result = await orchestrator.startWorkflow({
        workflowName: "loan_approval",
        input: { applicant: applicant || {} }
      });
      res.status(202).json(result);
    } catch (err) {
      next(err);
    }
  });

  router.get("/:id", async (req, res, next) => {
    try {
      const wf = await orchestrator.getWorkflow(req.params.id);
      if (!wf) return res.status(404).json({ error: "not_found" });
      res.json(wf);
    } catch (err) {
      next(err);
    }
  });

  return router;
}

module.exports = { workflowsRouter };

