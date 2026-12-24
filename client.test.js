// How the client reacts to answers the local Spooler image never gives. The server here is a stand-in.
import test from "node:test";
import assert from "node:assert/strict";
import http from "node:http";
import { Spooler } from "./index.js";

const start = async (t, answers) => {
  const requests = [];
  const server = http.createServer(async (req, res) => {
    for await (const _ of req);
    requests.push({ url: req.url, headers: req.headers, at: Date.now() });
    const { status = 204, headers = {}, body, hangUp } = answers.shift() ?? {};
    if (hangUp) return req.socket.destroy();
    res.writeHead(status, headers).end(typeof body === "object" ? JSON.stringify(body) : body);
  });
  await new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
  t.after(() => { server.closeAllConnections(); server.close(); });
  return { requests, spooler: new Spooler("key", { url: `http://127.0.0.1:${server.address().port}/v1` }) };
};
const sent = { status: 201, headers: { "spooler-message-id": "1-1" } };
const leased = (ms) => ({
  status: 200, body: "hi",
  headers: { "spooler-lease": "L", "spooler-message-id": "1-1", "spooler-message-retries": "0", "spooler-lease-expires-at": new Date(Date.now() + ms).toISOString() },
});

test("429 and 503 are retried, waiting as long as Retry-After", async (t) => {
  const { spooler, requests } = await start(t, [{ status: 429, headers: { "retry-after": "1" }, body: { kind: "rate_limited" } }, { status: 503 }, sent]);
  assert.equal(await spooler.send("q", "x"), "1-1");
  assert.equal(requests.length, 3);
  assert.ok(requests[1].at - requests[0].at >= 990);
});

for (const [name, answer] of [["a dropped connection", { hangUp: true }], ["a 500", { status: 500, body: { kind: "operation_unconfirmed" } }], ["a 502 page", { status: 502, body: "<html>" }]]) {
  test(`after ${name}, a send is only repeated with a dedup key`, async (t) => {
    const { spooler, requests } = await start(t, [answer, { ...answer }, sent]);
    await assert.rejects(spooler.send("q", "x"), { name: "SpoolerError", status: answer.status });
    assert.equal(requests.length, 1);
    assert.equal(await spooler.send("q", "x", { dedupKey: "order-1" }), "1-1");
    assert.deepEqual(requests.slice(1).map((r) => r.headers["spooler-dedup-string"]), ["order-1", "order-1"]);
  });
}

test("a worker survives an outage but stops on a bad key", async (t) => {
  const { spooler, requests } = await start(t, [{ hangUp: true }, leased(60_000), {}, { status: 401, body: { kind: "unauthenticated", message: "no" } }]);
  const errors = [], seen = [];
  await assert.rejects(spooler.work("q", (m) => seen.push(String(m.body)), { onError: (e) => errors.push(e) }), { status: 401 });
  assert.deepEqual(seen, ["hi"]);
  assert.equal(errors.length, 1);
  assert.deepEqual(requests.map((r) => r.url.split("/").pop().split("?")[0]), ["recv", "recv", "ack", "recv"]);
});

test("a key is required and never shown in errors", async (t) => {
  assert.throws(() => new Spooler(), TypeError);
  const { spooler } = await start(t, [{ status: 401, body: { kind: "unauthenticated", message: "no" } }]);
  await assert.rejects(spooler.receive("q"), (e) => !JSON.stringify([e.message, e.stack, { ...e }]).includes("Bearer"));
});
