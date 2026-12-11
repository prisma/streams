/**
 * Opt-in coalescing producer behind `Queue.batcher()`: buffers concurrent
 * `send()` calls for up to `maxWaitMs` (or until `maxBatch` / `maxBytes` is
 * reached) and submits them through `POST /v1/queues/{name}/messages:batch`.
 *
 * Each `send()` resolves with its exact `SendResult`. Because `messages:batch`
 * is atomic on the server, a batch refusal or transport error rejects every
 * caller whose message rode in that batch.
 */

import { StreamsError } from "./index.js";
import type { SendItem, SendOptions, SendResult } from "./queue.js";

const DEFAULT_MAX_WAIT_MS = 10;
const DEFAULT_MAX_BATCH = 100;
const SERVER_MAX_BATCH = 1_000;
const DEFAULT_MAX_BYTES = 512 * 1024;
const DEFAULT_MAX_IN_FLIGHT = 4;
const DEFAULT_MAX_QUEUED = 10_000;

export interface BatcherOptions {
  /** Flush buffered messages after this wait in ms (default 10; 0 flushes on next tick). */
  maxWaitMs?: number;
  /** Flush immediately once this many messages are buffered (default 100, clamped to 1..=1,000). */
  maxBatch?: number;
  /** Flush immediately before exceeding this approximate JSON byte size (default 512 KiB). */
  maxBytes?: number;
  /** Maximum concurrent in-flight `sendBatch` requests (default 4, >= 1). */
  maxInFlight?: number;
  /** Maximum buffered messages waiting to be dispatched before `send()` rejects (default 10,000). */
  maxQueued?: number;
}

export interface QueueBatcher<T> {
  /** Buffer one message and resolve with its exact `SendResult` once its batch commits. */
  send(body: T | Uint8Array, options?: SendOptions): Promise<SendResult>;
  /** Dispatch all buffered messages immediately and wait for every in-flight batch to settle. */
  flush(): Promise<void>;
  /** Stop accepting new sends, flush remaining buffered messages, and await all in-flight batches. */
  close(): Promise<void>;
  /** Number of messages currently buffered (not yet dispatched in a `sendBatch` request). */
  readonly pending: number;
}

interface Entry<T> {
  item: SendItem<T>;
  bytes: number;
  resolve: (result: SendResult) => void;
  reject: (error: unknown) => void;
}

function positiveInt(value: number | undefined, fallback: number, name: string, max?: number): number {
  if (value === undefined) return fallback;
  if (!Number.isFinite(value) || value < 1) {
    throw new RangeError(`${name} must be a positive number`);
  }
  const n = Math.floor(value);
  return max === undefined ? n : Math.min(n, max);
}

function nonNegativeMs(value: number | undefined, fallback: number, name: string): number {
  if (value === undefined) return fallback;
  if (!Number.isFinite(value) || value < 0) {
    throw new RangeError(`${name} must be a non-negative number`);
  }
  return Math.round(value);
}

function estimateBytes<T>(item: SendItem<T>): number {
  let bytes = 64;
  if (item.body instanceof Uint8Array) {
    bytes += Math.ceil(item.body.byteLength / 3) * 4;
  } else {
    const json = JSON.stringify(item.body);
    bytes += json === undefined ? 4 : json.length;
  }
  if (item.key !== undefined) bytes += item.key.length + 12;
  if (item.dedupKey !== undefined) bytes += item.dedupKey.length + 16;
  if (item.contentType !== undefined) bytes += item.contentType.length + 20;
  if (item.headers !== undefined) {
    for (const [k, v] of Object.entries(item.headers)) bytes += k.length + v.length + 8;
  }
  return bytes;
}

class Batcher<T> implements QueueBatcher<T> {
  private readonly maxWaitMs: number;
  private readonly maxBatch: number;
  private readonly maxBytes: number;
  private readonly maxInFlight: number;
  private readonly maxQueued: number;
  private buffer: Entry<T>[] = [];
  private bufferBytes = 0;
  private timer?: ReturnType<typeof setTimeout>;
  private readonly flights = new Set<Promise<void>>();
  private closed = false;

  constructor(
    private readonly sendBatch: (items: SendItem<T>[]) => Promise<SendResult[]>,
    options: BatcherOptions,
  ) {
    this.maxWaitMs = nonNegativeMs(options.maxWaitMs, DEFAULT_MAX_WAIT_MS, "maxWaitMs");
    this.maxBatch = positiveInt(options.maxBatch, DEFAULT_MAX_BATCH, "maxBatch", SERVER_MAX_BATCH);
    this.maxBytes = positiveInt(options.maxBytes, DEFAULT_MAX_BYTES, "maxBytes");
    this.maxInFlight = positiveInt(options.maxInFlight, DEFAULT_MAX_IN_FLIGHT, "maxInFlight");
    this.maxQueued = positiveInt(options.maxQueued, DEFAULT_MAX_QUEUED, "maxQueued");
  }

  get pending(): number {
    return this.buffer.length;
  }

  send(body: T | Uint8Array, options: SendOptions = {}): Promise<SendResult> {
    if (this.closed) {
      return Promise.reject(new StreamsError(0, "batcher_closed", "queue batcher is closed", false));
    }
    if (this.buffer.length >= this.maxQueued) {
      return Promise.reject(
        new StreamsError(
          0,
          "batcher_queue_full",
          `queue batcher buffer reached maxQueued (${this.maxQueued})`,
          true,
        ),
      );
    }
    const item: SendItem<T> = { ...options, body };
    let bytes: number;
    try {
      bytes = estimateBytes(item);
    } catch (error) {
      return Promise.reject(error);
    }

    // If adding this item would exceed maxBytes and earlier items are already
    // waiting, dispatch the earlier items first so we keep batches bounded.
    if (this.buffer.length > 0 && this.bufferBytes + bytes > this.maxBytes) {
      this.pump(true);
    }

    return new Promise<SendResult>((resolve, reject) => {
      this.buffer.push({ item, bytes, resolve, reject });
      this.bufferBytes += bytes;
      if (this.buffer.length >= this.maxBatch || this.bufferBytes >= this.maxBytes) {
        this.pump(true);
      } else {
        this.armTimer();
      }
    });
  }

  async flush(): Promise<void> {
    this.clearTimer();
    this.pump(true);
    while (this.buffer.length > 0 || this.flights.size > 0) {
      if (this.flights.size > 0) {
        await Promise.allSettled([...this.flights]);
      }
      if (this.buffer.length > 0) {
        this.pump(true);
      }
    }
  }

  async close(): Promise<void> {
    this.closed = true;
    await this.flush();
  }

  private armTimer(): void {
    if (this.timer !== undefined || this.buffer.length === 0) return;
    this.timer = setTimeout(() => {
      this.timer = undefined;
      this.pump(true);
    }, this.maxWaitMs);
  }

  private clearTimer(): void {
    if (this.timer !== undefined) {
      clearTimeout(this.timer);
      this.timer = undefined;
    }
  }

  private takeBatch(force: boolean): Entry<T>[] | undefined {
    if (this.buffer.length === 0) return undefined;
    if (!force && this.buffer.length < this.maxBatch && this.bufferBytes < this.maxBytes) {
      return undefined;
    }
    let count = 0;
    let bytes = 0;
    while (count < this.buffer.length && count < this.maxBatch) {
      const next = this.buffer[count].bytes;
      if (count > 0 && bytes + next > this.maxBytes) break;
      bytes += next;
      count++;
    }
    const batch = this.buffer.splice(0, count);
    this.bufferBytes = Math.max(0, this.bufferBytes - bytes);
    if (this.buffer.length === 0) {
      this.bufferBytes = 0;
      this.clearTimer();
    }
    return batch;
  }

  private pump(force: boolean): void {
    while (this.flights.size < this.maxInFlight && this.buffer.length > 0) {
      const batch = this.takeBatch(force);
      if (batch === undefined) break;
      const flight = this.deliver(batch);
      this.flights.add(flight);
      void flight.finally(() => {
        this.flights.delete(flight);
        if (this.buffer.length > 0) {
          this.pump(this.closed || this.timer === undefined);
          if (this.buffer.length > 0 && !this.closed) this.armTimer();
        }
      });
    }
  }

  private async deliver(batch: Entry<T>[]): Promise<void> {
    let results: SendResult[];
    try {
      results = await this.sendBatch(batch.map((e) => e.item));
    } catch (error) {
      for (const entry of batch) entry.reject(error);
      return;
    }
    if (results.length !== batch.length) {
      const err = new StreamsError(
        0,
        "invalid_batch_response",
        `expected ${batch.length} sendBatch results, got ${results.length}`,
        false,
      );
      for (const entry of batch) entry.reject(err);
      return;
    }
    for (let i = 0; i < batch.length; i++) {
      batch[i].resolve(results[i]);
    }
  }
}

export function createBatcher<T>(
  sendBatch: (items: SendItem<T>[]) => Promise<SendResult[]>,
  options: BatcherOptions = {},
): QueueBatcher<T> {
  return new Batcher(sendBatch, options);
}
