import { setTimeout as sleep } from "node:timers/promises";

const MAX_TRIES = 4;
const TRANSIENT_CONFLICTS = ["queue_creating", "queue_busy", "dedup_in_flight"];

export class SpoolerError extends Error {
  constructor(message, { status, kind, details, retryAfter, cause } = {}) {
    super(message, { cause });
    this.name = "SpoolerError";
    this.status = status; // undefined when no answer arrived
    this.kind = kind;
    this.details = details;
    this.retryAfter = retryAfter; // seconds
  }
}

// Spooler answers these before it changes anything, so a repeat is always safe.
const changedNothing = (e) =>
  e.status === 429 || e.status === 503 || (e.status === 409 && TRANSIENT_CONFLICTS.includes(e.kind));
// After these, the change may or may not have happened.
const mayHaveChanged = (e) => !e.status || [500, 502, 504].includes(e.status);

const backoff = (attempt) => Math.min(10_000, 250 * 2 ** attempt) * (0.5 + Math.random() / 2);

export class Spooler {
  #key;
  #base;
  #timeout;

  constructor(key, { spool = "default", url = "https://api.spooler.sh/v1", timeout = 10_000 } = {}) {
    if (!key) throw new TypeError("Spooler needs an API key");
    this.#key = key;
    this.#base = `${url}/spools/${encodeURIComponent(spool)}`;
    this.#timeout = timeout;
  }

  /** Throws a SpoolerError with kind "queue_exists" when the queue is already there. */
  async createQueue(queue, settings = {}) {
    const response = await this.#request("PUT", this.#queue(queue), {
      body: JSON.stringify(settings),
      headers: { "content-type": "application/json" },
    });
    return JSON.parse(response.body);
  }

  /** Returns the message id. Without a dedupKey, an unclear failure is thrown and not retried, as a repeat could send twice. */
  async send(queue, body, { delaySeconds, dedupKey } = {}) {
    const response = await this.#request("POST", `${this.#queue(queue)}/send`, {
      body,
      headers: {
        "content-type": "application/octet-stream",
        "spooler-delay-seconds": delaySeconds,
        "spooler-dedup-string": dedupKey,
      },
      repeatable: dedupKey !== undefined,
    });
    return response.headers.get("spooler-message-id");
  }

  /** Waits for a message. Returns null when none arrives in time. */
  async receive(queue, { waitSeconds = 20 } = {}) {
    const { status, headers, body } = await this.#request("POST", `${this.#queue(queue)}/recv?waitSeconds=${waitSeconds}`, {
      timeout: this.#timeout + waitSeconds * 1000,
    });
    if (status === 204) return null;
    return {
      id: headers.get("spooler-message-id"),
      body,
      retries: Number(headers.get("spooler-message-retries")),
      createdAt: new Date(headers.get("spooler-message-created-at")),
      lease: headers.get("spooler-lease"),
      leaseMs: leaseMs(headers),
    };
  }

  /** Done: removes the message. */
  ack(message) {
    return this.#settle("ack", message);
  }

  /** Did not work: delivers it again and counts a retry. */
  nack(message) {
    return this.#settle("nack", message);
  }

  /** Not the message's fault: delivers it again without counting a retry. */
  release(message, { delaySeconds } = {}) {
    return this.#settle("release", message, { "spooler-delay-seconds": delaySeconds });
  }

  /** Can never work: marks it failed now. */
  fail(message) {
    return this.#settle("fail", message);
  }

  /** Restarts the lease timer. Returns the new time left in ms, or undefined when the lease never expires. */
  async renew(message) {
    return leaseMs((await this.#settle("renew", message)).headers);
  }

  /**
   * Handles messages one at a time until `signal` aborts; call it several times to handle more at once.
   * The lease is renewed while the handler runs. The message is acked when it returns and nacked when it throws.
   */
  async work(queue, handler, { signal, waitSeconds, onError = console.error } = {}) {
    for (let failures = 0; !signal?.aborted; ) {
      let message;
      try {
        message = await this.receive(queue, { waitSeconds });
        failures = 0;
      } catch (error) {
        if (!changedNothing(error) && !mayHaveChanged(error)) throw error; // a bad key or a missing queue will not fix itself
        onError(error);
        await sleep(backoff(failures++), undefined, { signal }).catch(() => {});
        continue;
      }
      if (!message) continue;
      try {
        // Stopped while waiting: hand the message to another worker.
        if (signal?.aborted) await this.release(message);
        else await this.#handle(message, handler, onError);
      } catch (error) {
        onError(error); // not settled, so Spooler delivers it again when the lease runs out
      }
    }
  }

  async #handle(message, handler, onError) {
    const lost = new AbortController();
    const finished = new AbortController();
    const renewing = this.#keepLease(message, lost, finished.signal, onError);
    let failure;
    try {
      await handler(message, { signal: lost.signal });
    } catch (error) {
      failure = { error };
    }
    finished.abort();
    await renewing;
    if (failure) onError(failure.error);
    if (lost.signal.aborted) return; // someone else has it now
    await (failure ? this.nack(message) : this.ack(message));
  }

  async #keepLease(message, lost, finished, onError) {
    let left = message.leaseMs;
    while (left !== undefined) {
      try {
        await sleep(left / 3, undefined, { signal: finished });
      } catch {
        return;
      }
      try {
        left = await this.renew(message);
      } catch (error) {
        onError(error);
        if (error.status === 410) return lost.abort(error);
        left = Math.max(left / 3, 1000);
      }
    }
  }

  #queue(name) {
    return `/queues/${encodeURIComponent(name)}`;
  }

  #settle(action, message, headers) {
    return this.#request("POST", `/${action}`, {
      headers: { ...headers, "spooler-lease": message.lease },
      repeatable: true,
    });
  }

  async #request(method, path, { repeatable = false, ...options }) {
    for (let attempt = 0; ; attempt++) {
      try {
        return await this.#once(method, path, options);
      } catch (error) {
        const retry = changedNothing(error) || (repeatable && mayHaveChanged(error));
        if (!retry || attempt + 1 >= MAX_TRIES) throw error;
        await sleep(Math.max(backoff(attempt), (error.retryAfter ?? 0) * 1000));
      }
    }
  }

  async #once(method, path, { headers = {}, body, timeout = this.#timeout }) {
    const given = Object.entries(headers).filter(([, value]) => value !== undefined);
    let response, answer;
    try {
      response = await fetch(this.#base + path, {
        method,
        body,
        headers: { ...Object.fromEntries(given), authorization: `Bearer ${this.#key}` },
        signal: AbortSignal.timeout(timeout),
      });
      answer = Buffer.from(await response.arrayBuffer());
    } catch (cause) {
      throw new SpoolerError(`No answer from Spooler: ${cause.message}`, { cause });
    }
    if (response.ok) return { status: response.status, headers: response.headers, body: answer };
    let error = {};
    try {
      error = JSON.parse(answer);
    } catch {
      // A gateway can answer without JSON; the status still counts.
    }
    throw new SpoolerError(error.message ?? `Spooler answered ${response.status}`, {
      status: response.status,
      kind: error.kind,
      details: error.details,
      retryAfter: Number(response.headers.get("retry-after")) || undefined,
    });
  }
}

// Measured against the server's own clock where possible, so a wrong local clock does not matter.
function leaseMs(headers) {
  const expires = headers.get("spooler-lease-expires-at");
  if (!expires) return undefined;
  return Math.max(0, Date.parse(expires) - (Date.parse(headers.get("date")) || Date.now()));
}
