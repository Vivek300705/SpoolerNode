// Runs against a real Spooler server: docker run --rm -p 127.0.0.1:8080:8080 spoolersh/memspoolerd
import test from "node:test";
import assert from "node:assert/strict";
import { setTimeout as sleep } from "node:timers/promises";
import { Spooler } from "./index.js";

const url = process.env.SPOOLER_API;
const opts = { skip: !url && "set SPOOLER_API to run", timeout: 60_000 };
const spooler = new Spooler("local", { url });
let n = 0;
const queue = async (settings) => {
  const name = `t${Date.now()}-${n++}`;
  assert.equal((await spooler.createQueue(name, settings)).name, name);
  return name;
};
// Runs a worker until `count` messages were handled.
const workUntil = async (q, count, handler, extra) => {
  const stop = new AbortController();
  let handled = 0;
  await spooler.work(q, async (m, c) => {
    if (++handled === count) stop.abort();
    return handler(m, c);
  }, { signal: stop.signal, waitSeconds: 1, onError() {}, ...extra });
};

test("send, receive and ack, with bytes unchanged", opts, async () => {
  const q = await queue();
  const bytes = Buffer.from([0, 255, 10, 13, 128]);
  const id = await spooler.send(q, bytes);
  const message = await spooler.receive(q, { waitSeconds: 2 });
  assert.equal(message.id, id);
  assert.deepEqual(message.body, bytes);
  assert.equal(message.retries, 0);
  assert.ok(Math.abs(message.createdAt - Date.now()) < 60_000);
  assert.ok(message.leaseMs > 250_000 && message.leaseMs <= 301_000, String(message.leaseMs));
  await spooler.ack(message);
  assert.equal(await spooler.receive(q, { waitSeconds: 0 }), null);
  await assert.rejects(spooler.ack(message), { status: 410, kind: "stale_token" });
});

test("nack counts a retry, release does not, fail stops delivery", opts, async () => {
  const q = await queue();
  await spooler.send(q, "x");
  await spooler.nack(await spooler.receive(q, { waitSeconds: 2 }));
  let message = await spooler.receive(q, { waitSeconds: 2 });
  assert.equal(message.retries, 1);
  await spooler.release(message, { delaySeconds: 1 });
  assert.equal(await spooler.receive(q, { waitSeconds: 0 }), null);
  message = await spooler.receive(q, { waitSeconds: 5 });
  assert.equal(message.retries, 1);
  await spooler.fail(message);
  assert.equal(await spooler.receive(q, { waitSeconds: 0 }), null);
});

test("a dedup key sends once, and delay holds a message back", opts, async () => {
  const q = await queue({ dedupWindowSeconds: 60 });
  const first = await spooler.send(q, "x", { dedupKey: "order-1" });
  assert.equal(await spooler.send(q, "x", { dedupKey: "order-1" }), first);
  await spooler.ack(await spooler.receive(q, { waitSeconds: 2 }));
  await spooler.send(q, "later", { delaySeconds: 1 });
  assert.equal(await spooler.receive(q, { waitSeconds: 0 }), null);
  assert.equal(String((await spooler.receive(q, { waitSeconds: 5 })).body), "later");
});

test("a worker acks what works and retries what throws", opts, async () => {
  const q = await queue();
  await spooler.send(q, "a");
  const seen = [];
  await workUntil(q, 2, (m) => {
    seen.push([String(m.body), m.retries]);
    if (m.retries === 0) throw new Error("first try fails");
  });
  assert.deepEqual(seen, [["a", 0], ["a", 1]]);
  assert.equal(await spooler.receive(q, { waitSeconds: 0 }), null);
});

test("a worker keeps the lease while a slow handler runs", opts, async () => {
  const q = await queue({ leaseTimeoutSeconds: 3 });
  await spooler.send(q, "slow");
  await workUntil(q, 1, async () => {
    await sleep(7000);
    assert.equal(await spooler.receive(q, { waitSeconds: 0 }), null);
  });
  assert.equal(await spooler.receive(q, { waitSeconds: 4 }), null);
});

test("a handler is told when it loses the lease", opts, async () => {
  const q = await queue({ leaseTimeoutSeconds: 3 });
  await spooler.send(q, "x");
  let aborted;
  await workUntil(q, 1, async (message, { signal }) => {
    await spooler.release(message);
    await sleep(5000, undefined, { signal }).catch(() => {});
    aborted = signal.aborted;
  });
  assert.equal(aborted, true);
  assert.equal((await spooler.receive(q, { waitSeconds: 2 })).retries, 0);
});

test("a stopped worker hands back a message that arrives late", opts, async () => {
  const q = await queue();
  const stop = new AbortController();
  const working = spooler.work(q, () => assert.fail("should not run"), { signal: stop.signal, waitSeconds: 5 });
  await sleep(300);
  stop.abort();
  await spooler.send(q, "x");
  await working;
  assert.equal((await spooler.receive(q, { waitSeconds: 2 })).retries, 0);
});

test("a missing queue is a clear error", opts, async () => {
  await assert.rejects(spooler.receive("nope", { waitSeconds: 0 }), { status: 404, kind: "queue_not_found", details: { queue: "nope" } });
  const q = await queue();
  await assert.rejects(spooler.createQueue(q), { kind: "queue_exists" });
});
