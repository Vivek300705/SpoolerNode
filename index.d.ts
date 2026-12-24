export interface Options {
  /** Default "default". */
  spool?: string;
  /** Use "http://127.0.0.1:8080/v1" for the local memspoolerd image. */
  url?: string;
  /** Milliseconds to wait for an answer, on top of any waitSeconds. Default 10000. */
  timeout?: number;
}

export interface QueueSettings {
  leaseTimeoutSeconds?: number;
  maxRetries?: number;
  dedupWindowSeconds?: number;
  retentionSeconds?: number;
  recvRateLimit?: { intervalMicros: number; burst: number };
}

export interface Message {
  id: string;
  body: Buffer;
  /** Deliveries before this one that counted as a retry. */
  retries: number;
  createdAt: Date;
  lease: string;
  /** Milliseconds left when it was received; undefined when the lease never expires. */
  leaseMs?: number;
}

export class SpoolerError extends Error {
  /** Undefined when no answer arrived. */
  status?: number;
  kind?: string;
  details?: any;
  /** Seconds. */
  retryAfter?: number;
}

export class Spooler {
  constructor(key: string, options?: Options);
  createQueue(queue: string, settings?: QueueSettings): Promise<{ name: string; uid: string; [field: string]: unknown }>;
  send(queue: string, body: string | Uint8Array, options?: { delaySeconds?: number; dedupKey?: string }): Promise<string>;
  receive(queue: string, options?: { waitSeconds?: number }): Promise<Message | null>;
  ack(message: Pick<Message, "lease">): Promise<unknown>;
  nack(message: Pick<Message, "lease">): Promise<unknown>;
  release(message: Pick<Message, "lease">, options?: { delaySeconds?: number }): Promise<unknown>;
  fail(message: Pick<Message, "lease">): Promise<unknown>;
  renew(message: Pick<Message, "lease">): Promise<number | undefined>;
  work(
    queue: string,
    /** `signal` aborts when the lease is lost: stop, as another worker may have the message. */
    handler: (message: Message, context: { signal: AbortSignal }) => unknown,
    options?: { signal?: AbortSignal; waitSeconds?: number; onError?: (error: unknown) => void },
  ): Promise<void>;
}
