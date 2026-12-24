# Spooler for Node (unofficial sample)

A small client and worker for the [Spooler](https://spooler.sh) message queue. Built from the public docs by Vivek Kumar Sulaniya. Not affiliated with Spooler.

One file, no dependencies, TypeScript types included. Node 20 or later.

```
npm install github:Vivek300705/SpoolerNode
```

```js
import { Spooler } from "spooler-node";

const spooler = new Spooler(process.env.SPOOLER_KEY);

await spooler.send("emails", JSON.stringify({ to: "ana@example.com" }));

const stop = new AbortController();
process.once("SIGTERM", () => stop.abort());

await spooler.work("emails", async (message, { signal }) => {
  await sendEmail(JSON.parse(message.body), { signal });
}, { signal: stop.signal });
```

## The worker

`work` handles one message at a time. Call it several times to handle more at once.

- The message is acked when your function returns, and nacked when it throws.
- The lease is renewed while your function runs, so slow jobs are not delivered twice.
- If the lease is lost, `signal` aborts so your function can stop.
- After `stop.abort()` it finishes the current message. If it is waiting for one, that wait can take up to `waitSeconds` (20 by default), so set it lower than your host's shutdown limit.
- A dropped connection or outage goes to `onError` and the worker carries on. A bad key or missing queue ends it with an error.

Spooler can deliver a message more than once, so make your function safe to repeat.

## Retries

Answers that changed nothing (429, 503 and short conflicts) are retried, waiting as long as `Retry-After`.

After a dropped connection or a 500, 502 or 504, a send may already have gone through. It is repeated only if you pass a `dedupKey`, on a queue with `dedupWindowSeconds` set:

```js
await spooler.send("emails", body, { dedupKey: "order-12345" });
```

## Other methods

`createQueue`, `receive`, `ack`, `nack`, `release`, `fail` and `renew`. Errors are `SpoolerError`, with `status`, `kind`, `details` and `retryAfter`.

Not included: ack-and-send, handles (inspect, recover, discard), and listing or changing queues.

## Tests

`npm test` checks error handling against a stand-in. To also run the tests against Spooler's own local server:

```
docker run --rm -p 127.0.0.1:8080:8080 spoolersh/memspoolerd
SPOOLER_API=http://127.0.0.1:8080/v1 npm test
```
