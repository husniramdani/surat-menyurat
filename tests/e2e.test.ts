import { test } from "node:test";
import assert from "node:assert/strict";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import { Checkpoint } from "../src/checkpoint.js";
import { runPipeline } from "../src/pipeline.js";
import { Batch, BatchResult, Transport, TransientError } from "../src/types.js";

/**
 * The property every campaign must satisfy: each recipient is accounted for
 * EXACTLY once — accepted or permanently rejected, never both, never twice,
 * never dropped. Verified across transient failures, and across a terminal
 * abort followed by a resume.
 */

const N = 5000;
const BATCH = 100; // 50 batches

function makeCsv(dir: string): { input: string; all: Set<string> } {
  const input = path.join(dir, "recipients.csv");
  const all = new Set<string>();
  const lines = ["email,name"];
  for (let i = 0; i < N; i++) {
    const email = `u${i}@example.com`;
    all.add(email);
    lines.push(`${email},User ${i}`);
  }
  fs.writeFileSync(input, lines.join("\n") + "\n");
  return { input, all };
}

test("every recipient is accounted for exactly once (transients + rejects)", async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "e2e-"));
  const { input, all } = makeCsv(dir);

  const accepted = new Set<string>();
  const transport: Transport = {
    name: "deterministic",
    async sendBatch(batch: Batch): Promise<BatchResult> {
      // Deterministic transient failures on first sight of batches 7 and 23.
      if ((batch.index === 7 || batch.index === 23) && !seen.has(batch.index)) {
        seen.add(batch.index);
        throw new TransientError("503", batch.index === 7 ? { retryAfterMs: 1 } : {});
      }
      // Deterministic permanent rejects: every 617th recipient.
      const rejected = batch.recipients.filter((r) => Number(r.email.slice(1).split("@")[0]) % 617 === 0);
      for (const r of batch.recipients) {
        if (rejected.includes(r)) continue;
        assert.ok(!accepted.has(r.email), `duplicate send to ${r.email}`);
        accepted.add(r.email);
      }
      return { accepted: batch.recipients.length - rejected.length, rejected };
    },
  };
  const seen = new Set<number>();

  const checkpoint = await Checkpoint.open(path.join(dir, "c.checkpoint"), input, BATCH);
  const rejectLogFile = path.join(dir, "rejected.log");
  const stats = await runPipeline({
    inputFile: input,
    transport,
    batchSize: BATCH,
    concurrency: 4,
    maxAttempts: 5,
    checkpoint,
    rejectLogFile,
    expectedTotal: N,
  });
  checkpoint.close();

  const rejectedEmails = new Set(
    fs.readFileSync(rejectLogFile, "utf8").trim().split("\n").filter(Boolean)
      .map((l) => l.split(",")[0]!),
  );

  // Exactly once: accepted ∪ rejected = all, accepted ∩ rejected = ∅.
  assert.equal(accepted.size + rejectedEmails.size, N);
  for (const e of rejectedEmails) assert.ok(!accepted.has(e), `${e} both accepted and rejected`);
  for (const e of all) {
    assert.ok(accepted.has(e) || rejectedEmails.has(e), `${e} dropped silently`);
  }
  assert.equal(stats.sent, accepted.size);
  assert.equal(stats.rejected, rejectedEmails.size);
  assert.equal(stats.retries, 2);
  assert.equal(stats.batchesCompleted, N / BATCH);
});

test("terminal abort + resume: no duplicates, no gaps across the two runs", async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "e2e-resume-"));
  const { input, all } = makeCsv(dir);
  const checkpointPath = path.join(dir, "c.checkpoint");

  // Run 1: succeed for 20 batches, then hard-fail the campaign.
  const run1Accepted = new Set<string>();
  let completed = 0;
  const failing: Transport = {
    name: "fails-midway",
    async sendBatch(batch: Batch): Promise<BatchResult> {
      if (completed >= 20) throw new Error("terminal: provider credentials revoked");
      completed++;
      for (const r of batch.recipients) run1Accepted.add(r.email);
      return { accepted: batch.recipients.length, rejected: [] };
    },
  };
  const cp1 = await Checkpoint.open(checkpointPath, input, BATCH);
  await assert.rejects(
    runPipeline({
      inputFile: input,
      transport: failing,
      batchSize: BATCH,
      concurrency: 4,
      maxAttempts: 5,
      checkpoint: cp1,
      rejectLogFile: path.join(dir, "r1.log"),
      expectedTotal: N,
    }),
    /credentials revoked/,
  );
  cp1.close();
  assert.ok(run1Accepted.size > 0, "run 1 should have sent something before dying");
  assert.ok(run1Accepted.size < N, "run 1 must not have finished");

  // Run 2: resume with a healthy transport.
  const run2Accepted = new Set<string>();
  const healthy: Transport = {
    name: "healthy",
    async sendBatch(batch: Batch): Promise<BatchResult> {
      for (const r of batch.recipients) {
        assert.ok(!run2Accepted.has(r.email), `duplicate within run 2: ${r.email}`);
        run2Accepted.add(r.email);
      }
      return { accepted: batch.recipients.length, rejected: [] };
    },
  };
  const cp2 = await Checkpoint.open(checkpointPath, input, BATCH);
  assert.ok(cp2.count >= 20, "checkpoint must carry run 1's completed batches");
  await runPipeline({
    inputFile: input,
    transport: healthy,
    batchSize: BATCH,
    concurrency: 4,
    maxAttempts: 5,
    checkpoint: cp2,
    rejectLogFile: path.join(dir, "r2.log"),
    expectedTotal: N,
  });
  cp2.close();

  // Exactly once ACROSS runs: disjoint, and the union covers everyone.
  for (const e of run2Accepted) {
    assert.ok(!run1Accepted.has(e), `${e} was sent in both runs — duplicate promo email`);
  }
  assert.equal(run1Accepted.size + run2Accepted.size, N);
  for (const e of all) {
    assert.ok(run1Accepted.has(e) || run2Accepted.has(e), `${e} never sent`);
  }

  // And the checkpoint itself holds every batch exactly once.
  const lines = fs.readFileSync(checkpointPath, "utf8").trim().split("\n").slice(1);
  assert.equal(new Set(lines).size, lines.length, "duplicate checkpoint entries");
  assert.equal(lines.length, N / BATCH);
});
