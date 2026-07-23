import { parseArgs } from "node:util";
import { Checkpoint } from "./checkpoint.js";
import { runPipeline, streamRecipients } from "./pipeline.js";
import { RateLimiter } from "./rate-limiter.js";
import { StatusServer } from "./status-server.js";
import { DryRunTransport, EspTransport } from "./transport.js";
import { Stats, Transport } from "./types.js";

const { values: args } = parseArgs({
  options: {
    input: { type: "string", default: "recipients.csv" },
    transport: { type: "string", default: "dry-run" }, // dry-run | esp
    "batch-size": { type: "string", default: "1000" },
    concurrency: { type: "string", default: "20" },
    rate: { type: "string" }, // requests/sec — set to your provisioned quota
    "sim-quota": { type: "string" }, // dry-run only: simulate a provider quota (req/s)
    "max-attempts": { type: "string", default: "5" },
    checkpoint: { type: "string", default: "campaign.checkpoint" },
    "reject-log": { type: "string", default: "rejected.log" },
    port: { type: "string", default: "3210" },
    "no-server": { type: "boolean", default: false },
    // Dry-run knobs (see DryRunTransport for what they simulate):
    "crash-after": { type: "string" },
    latency: { type: "string", default: "80" },
  },
});

const batchSize = int(args["batch-size"], "batch-size");
const concurrency = int(args.concurrency, "concurrency");

async function main(): Promise<void> {
  // Pre-count recipients (a cheap streaming pass, ~1s for 1M rows) so
  // progress and ETA are real numbers instead of a moving target.
  let expectedTotal = 0;
  for await (const _ of streamRecipients(args.input!)) expectedTotal++;

  const checkpoint = await Checkpoint.open(args.checkpoint!, args.input!, batchSize);
  if (checkpoint.count > 0) {
    console.log(
      `Resuming: ${checkpoint.count} of ${Math.ceil(expectedTotal / batchSize)} batches ` +
        `already sent in a previous run — they will be skipped.`,
    );
  }

  // A real campaign without an explicit rate is a 429 storm waiting to
  // happen: 20 in flight × ~130ms ≈ 154 req/s regardless of what the
  // account permits, with the retry budget doing steady-state flow control.
  // Refuse, rather than default to "hammer the provider".
  if (args.transport === "esp" && !args.rate) {
    throw new Error(
      "--transport esp requires --rate (set it at or below your provisioned quota, " +
        "e.g. --rate 10). Without it, throughput is concurrency ÷ latency — a number " +
        "your provider controls, not your account limit.",
    );
  }

  const transport: Transport =
    args.transport === "esp"
      ? new EspTransport(requireEnv("ESP_API_KEY"))
      : new DryRunTransport({
          baseLatencyMs: int(args.latency!, "latency"),
          crashAfter: args["crash-after"] ? int(args["crash-after"], "crash-after") : undefined,
          quotaPerSec: args["sim-quota"] ? int(args["sim-quota"], "sim-quota") : undefined,
        });

  // Rate limiter: bounds request starts/sec to the account's quota. Burst is
  // capped at the concurrency bound — no reason to start more at once than we
  // are willing to have in flight.
  const rateLimiter = args.rate
    ? new RateLimiter(int(args.rate, "rate"), Math.min(concurrency, int(args.rate, "rate")))
    : undefined;

  const server = args["no-server"] ? null : new StatusServer(int(args.port!, "port"));
  if (server) {
    await server.start();
    console.log(`Live status: http://localhost:${args.port}`);
  }

  console.log(
    `Sending to ${expectedTotal.toLocaleString()} recipients ` +
      `(transport=${transport.name}, batch=${batchSize}, concurrency=${concurrency}, ` +
      `rate=${args.rate ? args.rate + " req/s" : "unlimited"})\n`,
  );

  // Throttle UI updates: the pipeline reports on every batch; we forward at
  // most ~10 frames/second to the terminal and the SSE clients.
  let lastPush = 0;
  const onProgress = (stats: Stats) => {
    const now = Date.now();
    if (now - lastPush < 100 && !stats.finishedAt) return;
    lastPush = now;
    server?.push(stats);
    printProgress(stats);
  };

  const stats = await runPipeline({
    inputFile: args.input!,
    transport,
    batchSize,
    concurrency,
    maxAttempts: int(args["max-attempts"]!, "max-attempts"),
    checkpoint,
    rejectLogFile: args["reject-log"]!,
    expectedTotal,
    rateLimiter,
    onProgress,
  });

  checkpoint.close();
  const secs = ((stats.finishedAt! - stats.startedAt) / 1000).toFixed(1);
  process.stdout.write("\n\n");
  console.log(`Done in ${secs}s`);
  console.log(`  sent:      ${stats.sent.toLocaleString()}`);
  console.log(`  rejected:  ${stats.rejected.toLocaleString()} (see ${args["reject-log"]})`);
  console.log(`  retries:   ${stats.retries} (${stats.rateLimited} were 429s — wasted round trips)`);
  console.log(`  batches:   ${stats.batchesCompleted} completed, ${stats.batchesSkipped} skipped (resume)`);
  // Rate over recipients actually sent THIS run: counting checkpoint-skipped
  // batches would inflate the figure (~222k/s on a resume) and invite the
  // false conclusion that resuming is faster than sending. It isn't —
  // skips are near-free lookups, not throughput.
  const sentThisRun = stats.sent - stats.skippedRecipients;
  console.log(`  rate:      ${Math.round(sentThisRun / Number(secs)).toLocaleString()} emails/s (sent this run)`);
  if (stats.skippedRecipients > 0) {
    console.log(
      `  resume:    ${stats.skippedRecipients.toLocaleString()} recipients skipped via checkpoint (near-free lookups)`,
    );
  }

  if (server) {
    console.log("\nStatus page stays up for review — Ctrl-C to exit.");
  }
}

function printProgress(s: Stats): void {
  const processed = s.sent + s.rejected;
  const pct = s.totalRecipients ? ((processed / s.totalRecipients) * 100).toFixed(1) : "?";
  const rate = Math.round(
    (processed - s.skippedRecipients) / Math.max(0.001, (Date.now() - s.startedAt) / 1000),
  );
  process.stdout.write(
    `\r${pct}%  sent=${s.sent.toLocaleString()}  rejected=${s.rejected}  ` +
      `retries=${s.retries}  429s=${s.rateLimited}  inflight=${s.inFlight}  ${rate.toLocaleString()}/s   `,
  );
}

function int(v: string | undefined, flag: string): number {
  const n = Number(v);
  if (!Number.isInteger(n) || n < 0) throw new Error(`--${flag} must be a non-negative integer`);
  return n;
}

function requireEnv(name: string): string {
  const v = process.env[name];
  if (!v) throw new Error(`${name} must be set to use the real ESP transport`);
  return v;
}

main().catch((err) => {
  console.error("\nCampaign failed:", err instanceof Error ? err.message : err);
  console.error("Progress is checkpointed — rerun the same command to resume.");
  process.exit(1);
});
