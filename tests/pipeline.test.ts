import { test } from "node:test";
import assert from "node:assert/strict";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import { Checkpoint } from "../src/checkpoint.js";
import { runPipeline, Semaphore } from "../src/pipeline.js";
import { Batch, BatchResult, Stats, Transport, TransientError } from "../src/types.js";

/* ---------- helpers ---------- */

function makeCsv(dir: string, n: number): string {
  const p = path.join(dir, "recipients.csv");
  const lines = ["email,name"];
  for (let i = 0; i < n; i++) lines.push(`u${i}@example.com,User ${i}`);
  fs.writeFileSync(p, lines.join("\n") + "\n");
  return p;
}

interface RunResult {
  stats: Stats;
  checkpoint: Checkpoint;
  rejectLogFile: string;
}

async function run(
  transport: Transport,
  { n = 300, batchSize = 100, concurrency = 4, maxAttempts = 5, maxRateLimitWaitMs = 60_000 } = {},
): Promise<RunResult> {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "pipe-test-"));
  const input = makeCsv(dir, n);
  const checkpoint = await Checkpoint.open(path.join(dir, "c.checkpoint"), input, batchSize);
  const rejectLogFile = path.join(dir, "rejected.log");
  try {
    const stats = await runPipeline({
      inputFile: input,
      transport,
      batchSize,
      concurrency,
      maxAttempts,
      maxRateLimitWaitMs,
      checkpoint,
      rejectLogFile,
      expectedTotal: n,
    });
    return { stats, checkpoint, rejectLogFile };
  } finally {
    checkpoint.close();
  }
}

const accept = (batch: Batch): BatchResult => ({ accepted: batch.recipients.length, rejected: [] });

/* ---------- semaphore ---------- */

test("Semaphore: never exceeds its permit count, completes all work", async () => {
  const sem = new Semaphore(2);
  let active = 0;
  let peak = 0;
  let done = 0;
  await Promise.all(
    Array.from({ length: 10 }, async () => {
      await sem.acquire();
      active++;
      peak = Math.max(peak, active);
      await new Promise((r) => setTimeout(r, 10));
      active--;
      done++;
      sem.release();
    }),
  );
  assert.equal(peak, 2, "more tasks ran concurrently than permits");
  assert.equal(done, 10);
});

test("pipeline holds the concurrency bound end to end", async () => {
  let active = 0;
  let peak = 0;
  const transport: Transport = {
    name: "peak-tracker",
    async sendBatch(batch) {
      active++;
      peak = Math.max(peak, active);
      await new Promise((r) => setTimeout(r, 15));
      active--;
      return accept(batch);
    },
  };
  const { stats } = await run(transport, { n: 1200, batchSize: 100, concurrency: 3 });
  assert.equal(peak, 3);
  assert.equal(stats.sent, 1200);
});

/* ---------- retry classification ---------- */

test("transient failure is retried and eventually checkpointed", async () => {
  const attempts = new Map<number, number>();
  const transport: Transport = {
    name: "flaky-once",
    async sendBatch(batch) {
      const seen = (attempts.get(batch.index) ?? 0) + 1;
      attempts.set(batch.index, seen);
      if (batch.index === 1 && seen === 1) throw new TransientError("simulated 503");
      return accept(batch);
    },
  };
  const { stats, checkpoint } = await run(transport, { n: 300, batchSize: 100 });
  assert.equal(stats.retries, 1);
  assert.equal(stats.sent, 300);
  assert.equal(attempts.get(1), 2);
  assert.ok(checkpoint.has(1), "retried batch must still reach the checkpoint");
});

test("Retry-After is honoured over exponential backoff", async () => {
  // Default backoff for attempt 1 is 250ms × [0.5, 1.5) ⇒ ≥125ms.
  // A Retry-After of 1ms (+ ≤100ms jitter) must retry well before that.
  const gaps: number[] = [];
  const lastAttempt = new Map<number, number>();
  const transport: Transport = {
    name: "retry-after",
    async sendBatch(batch) {
      const now = Date.now();
      const prev = lastAttempt.get(batch.index);
      lastAttempt.set(batch.index, now);
      if (prev === undefined) {
        throw new TransientError("429", { retryAfterMs: 1, rateLimit: true });
      }
      gaps.push(now - prev);
      return accept(batch);
    },
  };
  const { stats } = await run(transport, { n: 300, batchSize: 100 });
  assert.equal(stats.retries, 3);
  assert.equal(stats.rateLimited, 3);
  assert.equal(gaps.length, 3);
  for (const gap of gaps) {
    assert.ok(gap < 120, `retry waited ${gap}ms — Retry-After(1ms) was ignored`);
  }
});

test("terminal error aborts the campaign and is never checkpointed", async () => {
  const transport: Transport = {
    name: "terminal",
    async sendBatch(batch) {
      if (batch.index === 1) throw new Error("400 malformed request");
      return accept(batch);
    },
  };
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "pipe-test-"));
  const input = makeCsv(dir, 300);
  const checkpoint = await Checkpoint.open(path.join(dir, "c.checkpoint"), input, 100);
  await assert.rejects(
    runPipeline({
      inputFile: input,
      transport,
      batchSize: 100,
      concurrency: 2,
      maxAttempts: 5,
      checkpoint,
      rejectLogFile: path.join(dir, "rejected.log"),
      expectedTotal: 300,
    }),
    /400 malformed request/,
  );
  assert.ok(!checkpoint.has(1), "failed batch must not be recorded as done");
  checkpoint.close();
});

test("transient failures stop retrying at maxAttempts and surface", async () => {
  const attempts = new Map<number, number>();
  const transport: Transport = {
    name: "always-transient",
    async sendBatch(batch) {
      attempts.set(batch.index, (attempts.get(batch.index) ?? 0) + 1);
      throw new TransientError("permanently rate limited", { retryAfterMs: 1 });
    },
  };
  await assert.rejects(
    run(transport, { n: 100, batchSize: 100, concurrency: 1, maxAttempts: 3 }),
    /permanently rate limited/,
  );
  assert.equal(attempts.get(0), 3, "must attempt exactly maxAttempts times");
});

test("429s don't consume the attempt budget, but hit the time ceiling", async () => {
  // Always-429 transport with waits ≤101ms and a 300ms ceiling: the batch
  // must survive MORE attempts than maxAttempts=2 allows for faults
  // (proving 429s are on the time budget), then still fail loudly.
  let calls = 0;
  const transport: Transport = {
    name: "starved",
    async sendBatch() {
      calls++;
      throw new TransientError("429", { retryAfterMs: 1, rateLimit: true });
    },
  };
  await assert.rejects(
    run(transport, { n: 100, batchSize: 100, concurrency: 1, maxAttempts: 2, maxRateLimitWaitMs: 300 }),
    /starved by rate limiting/,
  );
  assert.ok(calls > 2, `only ${calls} calls — 429s were charged against the attempt budget`);
});

test("per-recipient permanent rejects are logged, not retried", async () => {
  const attempts = new Map<number, number>();
  const transport: Transport = {
    name: "rejecting",
    async sendBatch(batch) {
      attempts.set(batch.index, (attempts.get(batch.index) ?? 0) + 1);
      const rejected = batch.recipients.filter((_, i) => i === 0); // first of each batch
      return { accepted: batch.recipients.length - rejected.length, rejected };
    },
  };
  const { stats, rejectLogFile } = await run(transport, { n: 300, batchSize: 100 });
  assert.equal(stats.rejected, 3);
  assert.equal(stats.sent, 297);
  assert.equal(stats.retries, 0, "rejects must not trigger retries");
  for (const n of attempts.values()) assert.equal(n, 1);
  const logged = fs.readFileSync(rejectLogFile, "utf8").trim().split("\n");
  assert.equal(logged.length, 3);
  assert.ok(logged[0]!.includes("@example.com"));
});
