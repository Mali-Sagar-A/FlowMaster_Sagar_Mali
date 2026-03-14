const fs = require("fs/promises");
const yaml = require("js-yaml");
const { logger } = require("@flowmaster/shared");

async function loadWorkflowDefinition(path) {
  const p = path || "../workflow.yaml";
  const content = await fs.readFile(p, "utf8");
  const doc = yaml.load(content);
  if (!doc || !doc.workflow || !doc.workflow.name || !Array.isArray(doc.workflow.steps)) {
    throw new Error("Invalid workflow YAML: expected workflow.name and workflow.steps");
  }
  logger.info({ workflow: doc.workflow.name, version: doc.workflow.version }, "loaded workflow definition");
  return doc.workflow;
}

module.exports = { loadWorkflowDefinition };

