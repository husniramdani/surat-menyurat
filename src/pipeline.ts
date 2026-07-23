import * as fs from "node:fs";
import * as readline from "node:readline";
import { Checkpoint } from "./checkpoint.js";
import { RateLimiter } from "./rate-limiter.js";
import { Batch, Recipient, Stats, Transport, TransientError } from "./types.js";
import { sleep } from "./transport.js";

export interface PipelineOptions {
  inputFile: string;
  transport: Transport;
  batchSize: number;
  concurrency: number;
  maxAttempts: number;
  checkpoint: Checkpoint;
  /** Total recipients in the input (pre-counted so the UI gets a real ETA). */
  expectedTotal: number;
  /**
   * Bounds request STARTS per second — the account's quota. The semaphore
   * bounds work-in-progress; without this gate, effective rate is just
   * concurrency ÷ provider latency, and 429-retry becomes the flow control.
   */
  rateLimiter?: RateLimiter;
  /**
   * Ceiling on cumulative time a single batch may spend waiting out 429s
   * (default 60s). 429s don't consume the attempt budget — see the
   * comment in processBatch — so this is the livelock guard.
   */
  maxRateLimitWaitMs?: number;
  /** Permanently rejected recipients are appended here for later inspection. */
  rejectLogFile: string;
  onProgress?: (stats: Stats) => void;
  /**
   * Called once per durably-completed batch with its completion latency:
   * dispatch → checkpoint, including rate-limit waits, all attempts, and
   * backoffs. This is the latency that matters operationally — the p99 a
   * saturated system degrades first.
   */
  onBatchComplete?: (latencyMs: number) => void;
}

/**
 * The engine. Reads recipients as a stream (the 1M-row file is never in
 * memory), chunks them into batches, and pushes batches through the
 * transport with bounded concurrency, retry-with-backoff, and a durable
 * checkpoint after each success.
 *
 * Concurrency model: this is an I/O-bound workload, so one Node process and
 * one event loop is the right tool — the semaphore bounds how many batches
 * are in flight, which is what actually protects the provider's rate limit.
 * Threads would add complexity and zero throughput.
 */
export async function runPipeline(opts: PipelineOptions): Promise<Stats> {
  const stats: Stats = {
    totalRecipients: opts.expectedTotal,
    sent: 0,
    rejected: 0,
    retries: 0,
    rateLimited: 0,
    skippedRecipients: 0,
    batchesCompleted: opts.checkpoint.count,
    batchesSkipped: 0,
    inFlight: 0,
    startedAt: Date.now(),
    finishedAt: null,
  };
  const notify = () => opts.onProgress?.(stats);

  const rejectLog = fs.createWriteStream(opts.rejectLogFile, { flags: "a" });
  const semaphore = new Semaphore(opts.concurrency);
  const inFlight = new Set<Promise<void>>();
  let firstError: unknown = null;

  const maxRateLimitWaitMs = opts.maxRateLimitWaitMs ?? 60_000;

  const processBatch = async (batch: Batch): Promise<void> => {
    const startedAt = Date.now();
    // Two failure classes, two budgets:
    //
    //   5xx / network → ATTEMPT budget (maxAttempts, exponential backoff +
    //   full jitter). These are faults; five of them in a row means
    //   something is broken and retrying harder won't fix it.
    //
    //   429 → TIME budget (maxRateLimitWaitMs, waiting Retry-After). A 429
    //   isn't a fault — it's congestion — and congestion is waited out, not
    //   errored out. Counting 429s against a 5-attempt budget sized for ~1%
    //   transient noise made an unlucky batch a single point of failure
    //   under quota pressure (observed in practice: a full-scale run with
    //   no --rate aborted at 18% when one batch lost five consecutive
    //   window races). The counter-argument — that failing fast surfaces a
    //   misconfigured client — is real, which is why the time budget is a
    //   ceiling and not infinite: a batch starved past it still fails
    //   loudly, checkpointed and resumable, with a message naming the fix.
    let attempt = 1;
    let rateLimitWaitedMs = 0;
    for (;;) {
      try {
        // One token per request START — retries included, because a retry is
        // a request too. Taken after the semaphore slot, so a batch never
        // holds a token while waiting for concurrency.
        await opts.rateLimiter?.take();
        const result = await opts.transport.sendBatch(batch);
        stats.sent += result.accepted;
        stats.rejected += result.rejected.length;
        for (const r of result.rejected) {
          rejectLog.write(`${r.email},${r.name}\n`);
        }
        // Durably record success BEFORE reporting it. If we crash between
        // the send and this line, the batch is re-sent on resume — that
        // window is the "at-least-once" part of the design, and it is one
        // batch wide, not 600k wide. (True exactly-once would need an
        // idempotency key the provider deduplicates on; noted in README.)
        opts.checkpoint.markDone(batch.index);
        stats.batchesCompleted++;
        opts.onBatchComplete?.(Date.now() - startedAt);
        notify();
        return;
      } catch (err) {
        if (!(err instanceof TransientError)) throw err; // permanent — surface it

        if (err.rateLimit) {
          // Congestion path: wait Retry-After (their number beats our
          // guess), small jitter so waiters don't re-align on the window.
          const wait =
            err.retryAfterMs !== undefined
              ? err.retryAfterMs + Math.random() * 100
              : 1000 * (0.5 + Math.random());
          rateLimitWaitedMs += wait;
          if (rateLimitWaitedMs > maxRateLimitWaitMs) {
            throw new Error(
              `batch ${batch.index} starved by rate limiting: waited ` +
                `${Math.round(rateLimitWaitedMs / 1000)}s (ceiling ${maxRateLimitWaitMs / 1000}s). ` +
                `The provider's quota is far below configured demand — set --rate at or below the quota.`,
            );
          }
          stats.retries++;
          stats.rateLimited++;
          notify();
          await sleep(wait);
          continue; // attempt NOT incremented — congestion isn't a fault
        }

        // Fault path: exponential backoff + full jitter. Jitter matters:
        // with 20 workers backing off in lockstep, a synchronized retry
        // stampede would just trip the provider again.
        if (attempt >= opts.maxAttempts) throw err; // out of attempts — surface it
        stats.retries++;
        notify();
        const backoff =
          err.retryAfterMs !== undefined
            ? err.retryAfterMs + Math.random() * 100
            : Math.min(30_000, 250 * 2 ** (attempt - 1)) * (0.5 + Math.random());
        attempt++;
        await sleep(backoff);
      }
    }
  };

  const launch = async (batch: Batch): Promise<void> => {
    await semaphore.acquire();
    stats.inFlight++;
    notify();
    const task = processBatch(batch)
      .catch((err) => {
        firstError ??= err;
      })
      .finally(() => {
        stats.inFlight--;
        semaphore.release();
        inFlight.delete(task);
      });
    inFlight.add(task);
  };

  // Stream → batch → dispatch. Backpressure comes from the semaphore:
  // when `concurrency` batches are in flight, this loop pauses at
  // `await launch(...)`, which in turn pauses the file read. Memory stays
  // flat at O(concurrency × batchSize) regardless of input size.
  let current: Recipient[] = [];
  let batchIndex = 0;
  for await (const recipient of streamRecipients(opts.inputFile)) {
    current.push(recipient);
    if (current.length === opts.batchSize) {
      await dispatch({ index: batchIndex++, recipients: current });
      current = [];
    }
    if (firstError) break;
  }
  if (current.length > 0 && !firstError) {
    await dispatch({ index: batchIndex++, recipients: current });
  }

  await Promise.all(inFlight);
  // Await the flush: returning before rejected.log hits disk would hand the
  // caller a completion signal while the reject ledger is still partial.
  // (Caught by tests/pipeline.test.ts.)
  await new Promise<void>((resolve) => rejectLog.end(resolve));
  stats.finishedAt = Date.now();
  notify();
  if (firstError) throw firstError;
  return stats;

  async function dispatch(batch: Batch): Promise<void> {
    if (opts.checkpoint.has(batch.index)) {
      stats.batchesSkipped++;
      stats.sent += batch.recipients.length; // delivered in a prior run
      stats.skippedRecipients += batch.recipients.length;
      notify();
      return;
    }
    await launch(batch);
  }
}

/**
 * Async-iterate recipients out of a CSV without ever holding the file in
 * memory. Handles the header row and skips blank/malformed lines rather
 * than aborting a million-send campaign over one bad row (bad rows land in
 * the reject path of real systems; here we count on the generator being
 * well-formed and simply skip).
 */
export async function* streamRecipients(file: string): AsyncGenerator<Recipient> {
  const rl = readline.createInterface({
    input: fs.createReadStream(file, { encoding: "utf8" }),
    crlfDelay: Infinity,
  });
  let first = true;
  for await (const line of rl) {
    if (first) {
      first = false;
      if (line.toLowerCase().startsWith("email,")) continue; // header
    }
    if (!line) continue;
    const comma = line.indexOf(",");
    if (comma <= 0) continue;
    yield { email: line.slice(0, comma), name: line.slice(comma + 1) };
  }
}

/** Minimal counting semaphore — the entire concurrency machinery of the system. */
export class Semaphore {
  private waiters: Array<() => void> = [];
  constructor(private permits: number) {}

  acquire(): Promise<void> {
    if (this.permits > 0) {
      this.permits--;
      return Promise.resolve();
    }
    return new Promise((resolve) => this.waiters.push(resolve));
  }

  release(): void {
    const next = this.waiters.shift();
    if (next) next();
    else this.permits++;
  }
}
