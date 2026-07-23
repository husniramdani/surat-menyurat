/**
 * Concurrency sweep across two regimes:
 *
 *   A. Unlimited — no provider quota. Finds the CLIENT's ceiling: where does
 *      throughput stop scaling with concurrency, and what breaks first?
 *   B. Quota (--sim-quota 50 req/s, no client limiter). Pushes concurrency
 *      past saturation to observe what self-inflicted 429s do to tail
 *      latency while throughput sits pinned at the quota.
 *
 * Per config: wall clock, throughput, batch-completion latency p50/p95/p99
 * (dispatch → durable checkpoint, retries and backoffs included), retries,
 * and 429 count. Emits a markdown table and sweep-results.json.
 *
 *   pnpm sweep [--input sweep.csv]
 */
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import { Checkpoint } from "../src/checkpoint.js";
import { runPipeline, streamRecipients } from "../src/pipeline.js";
import { DryRunTransport } from "../src/transport.js";

const argIdx = process.argv.indexOf("--input");
const INPUT = argIdx > -1 ? process.argv[argIdx + 1]! : "sweep.csv";

const CONCURRENCIES = [1, 5, 10, 20, 40, 80];
const QUOTA = 50; // req/s for regime B

interface Row {
  regime: "unlimited" | "quota50";
  concurrency: number;
  wallS: number;
  emailsPerSec: number;
  p50: number;
  p95: number;
  p99: number;
  retries: number;
  rateLimited: number;
}

const pct = (sorted: number[], q: number): number =>
  sorted[Math.min(sorted.length - 1, Math.floor(q * sorted.length))]!;

async function runOne(
  regime: Row["regime"],
  concurrency: number,
  expectedTotal: number,
): Promise<Row> {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "sweep-"));
  const checkpoint = await Checkpoint.open(path.join(dir, "c.checkpoint"), INPUT, 1000);
  const latencies: number[] = [];
  const transport = new DryRunTransport(
    regime === "quota50" ? { quotaPerSec: QUOTA } : {},
  );
  const t0 = Date.now();
  const stats = await runPipeline({
    inputFile: INPUT,
    transport,
    batchSize: 1000,
    concurrency,
    maxAttempts: 10, // sweep should observe degradation, not die of it
    checkpoint,
    rejectLogFile: path.join(dir, "rejected.log"),
    expectedTotal,
    onBatchComplete: (ms) => latencies.push(ms),
  });
  const wallS = (Date.now() - t0) / 1000;
  checkpoint.close();
  fs.rmSync(dir, { recursive: true, force: true });

  latencies.sort((a, b) => a - b);
  return {
    regime,
    concurrency,
    wallS: Number(wallS.toFixed(1)),
    emailsPerSec: Math.round(stats.sent / wallS),
    p50: pct(latencies, 0.5),
    p95: pct(latencies, 0.95),
    p99: pct(latencies, 0.99),
    retries: stats.retries,
    rateLimited: stats.rateLimited,
  };
}

async function main(): Promise<void> {
  let expectedTotal = 0;
  for await (const _ of streamRecipients(INPUT)) expectedTotal++;
  console.log(`Sweep input: ${expectedTotal.toLocaleString()} recipients (${INPUT})\n`);

  const rows: Row[] = [];
  for (const regime of ["unlimited", "quota50"] as const) {
    for (const c of CONCURRENCIES) {
      if (regime === "quota50" && c === 1) continue; // 1×~130ms can't even reach 10 req/s
      const row = await runOne(regime, c, expectedTotal);
      rows.push(row);
      console.log(
        `${regime.padEnd(10)} c=${String(c).padStart(2)}  ` +
          `${row.wallS}s  ${row.emailsPerSec.toLocaleString()}/s  ` +
          `p50=${row.p50}ms p95=${row.p95}ms p99=${row.p99}ms  ` +
          `retries=${row.retries} 429s=${row.rateLimited}`,
      );
    }
  }

  fs.writeFileSync("sweep-results.json", JSON.stringify(rows, null, 2));

  console.log("\n| Regime | Concurrency | Wall | Emails/s | p50 | p95 | p99 | Retries | 429s |");
  console.log("|---|---:|---:|---:|---:|---:|---:|---:|---:|");
  for (const r of rows) {
    console.log(
      `| ${r.regime} | ${r.concurrency} | ${r.wallS}s | ${r.emailsPerSec.toLocaleString()} | ` +
        `${r.p50} | ${r.p95} | ${r.p99} | ${r.retries} | ${r.rateLimited} |`,
    );
  }
  console.log("\nWrote sweep-results.json");
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
