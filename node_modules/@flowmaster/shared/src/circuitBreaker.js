class CircuitBreaker {
  constructor({
    name,
    failureThreshold = 5,
    successThreshold = 2,
    halfOpenAfterMs = 15000
  }) {
    this.name = name || "breaker";
    this.failureThreshold = failureThreshold;
    this.successThreshold = successThreshold;
    this.halfOpenAfterMs = halfOpenAfterMs;

    this.state = "CLOSED"; // CLOSED | OPEN | HALF_OPEN
    this.failures = 0;
    this.successes = 0;
    this.openedAt = 0;
  }

  canRequest(now = Date.now()) {
    if (this.state === "CLOSED") return true;
    if (this.state === "OPEN") {
      if (now - this.openedAt >= this.halfOpenAfterMs) {
        this.state = "HALF_OPEN";
        this.successes = 0;
        return true;
      }
      return false;
    }
    // HALF_OPEN
    return true;
  }

  onSuccess() {
    if (this.state === "HALF_OPEN") {
      this.successes += 1;
      if (this.successes >= this.successThreshold) {
        this.state = "CLOSED";
        this.failures = 0;
        this.successes = 0;
      }
      return;
    }
    this.failures = 0;
  }

  onFailure(now = Date.now()) {
    if (this.state === "HALF_OPEN") {
      this.state = "OPEN";
      this.openedAt = now;
      this.failures = this.failureThreshold;
      this.successes = 0;
      return;
    }
    this.failures += 1;
    if (this.failures >= this.failureThreshold) {
      this.state = "OPEN";
      this.openedAt = now;
    }
  }

  async exec(fn) {
    if (!this.canRequest()) {
      const err = new Error(`Circuit breaker open: ${this.name}`);
      err.code = "E_CIRCUIT_OPEN";
      throw err;
    }
    try {
      const res = await fn();
      this.onSuccess();
      return res;
    } catch (e) {
      this.onFailure();
      throw e;
    }
  }
}

module.exports = { CircuitBreaker };

