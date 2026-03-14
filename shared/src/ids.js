const { randomUUID } = require("crypto");

function newUuid() {
  return randomUUID();
}

// Non-UUID identifiers for logs, job ids, etc. Do NOT store in uuid DB columns.
function newId(prefix) {
  const id = randomUUID();
  return prefix ? `${prefix}_${id}` : id;
}

module.exports = { newUuid, newId };

