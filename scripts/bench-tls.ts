/**
 * Transfer-validity bench: does the dry-run's "event loop is idle while
 * waiting" flatter the fsync/serialization conclusions?
 *
 * This runs the REAL EspTransport — real TLS handshakes, real per-batch
 * encryption of ~112KB bodies, real HTTP parsing on up to 20 connections —
 * against a local HTTPS server that delays each response by the same
 * jittered ~130ms the dry run simulates. The server runs in a SEPARATE
 * process so its decrypt/parse work doesn't contaminate the client loop
 * being measured.
 *
 *   pnpm exec tsx scripts/bench-tls.ts [--checkpoint PATH] [--input recipients.csv]
 *
 * Compare a run with the checkpoint on disk vs on tmpfs (/dev/shm) to
 * repeat the fsync A/B under genuine crypto load.
 */
import { execSync, spawn } from "node:child_process";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import { Checkpoint } from "../src/checkpoint.js";
import { runPipeline, streamRecipients } from "../src/pipeline.js";
import { EspTransport } from "../src/transport.js";

// Bench-only: the local server uses an ephemeral self-signed cert.
process.env.NODE_TLS_REJECT_UNAUTHORIZED = "0";

const arg = (name: string, dflt: string): string => {
  const i = process.argv.indexOf(`--${name}`);
  return i > -1 && process.argv[i + 1] ? process.argv[i + 1]! : dflt;
};
const input = arg("input", "recipients.csv");
const checkpointPath = arg("checkpoint", "bench-tls.checkpoint");
const PORT = 8443;

const SERVER_JS = String.raw`
const https = require("https");
const fs = require("fs");
const [,, keyPath, certPath, port] = process.argv;
const srv = https.createServer(
  { key: fs.readFileSync(keyPath), cert: fs.readFileSync(certPath) },
  (req, res) => {
    // Drain (and thereby actually decrypt) the request body, then respond
    // after the same jittered latency the dry-run transport simulates.
    req.on("data", () => {});
    req.on("end", () => {
      const delay = 130 * (0.7 + Math.random() * 0.6);
      setTimeout(() => {
        res.writeHead(202, { "content-type": "application/json" });
        res.end("{}");
      }, delay);
    });
  },
);
srv.listen(Number(port), "127.0.0.1", () => console.log("ready"));
`;

async function main(): Promise<void> {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "bench-tls-"));
  const key = path.join(dir, "key.pem");
  const cert = path.join(dir, "cert.pem");
  execSync(
    `openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes ` +
      `-keyout ${key} -out ${cert} -days 2 -subj "/CN=localhost" 2>/dev/null`,
  );
  const serverFile = path.join(dir, "server.cjs");
  fs.writeFileSync(serverFile, SERVER_JS);

  const server = spawn(process.execPath, [serverFile, key, cert, String(PORT)], {
    stdio: ["ignore", "pipe", "inherit"],
  });
  await new Promise<void>((resolve) => server.stdout.on("data", () => resolve()));

  let expectedTotal = 0;
  for await (const _ of streamRecipients(input)) expectedTotal++;

  fs.rmSync(checkpointPath, { force: true });
  const checkpoint = await Checkpoint.open(checkpointPath, input, 1000);
  const transport = new EspTransport("bench-key", `https://127.0.0.1:${PORT}/v3/mail/send`);

  console.log(
    `TLS bench: ${expectedTotal.toLocaleString()} recipients over real HTTPS ` +
      `(checkpoint: ${checkpointPath})`,
  );
  const t0 = Date.now();
  const stats = await runPipeline({
    inputFile: input,
    transport,
    batchSize: 1000,
    concurrency: 20,
    maxAttempts: 5,
    checkpoint,
    rejectLogFile: path.join(dir, "rejected.log"),
    expectedTotal,
  });
  const secs = (Date.now() - t0) / 1000;
  checkpoint.close();
  server.kill();
  fs.rmSync(checkpointPath, { force: true });
  fs.rmSync(dir, { recursive: true, force: true });

  console.log(
    `done in ${secs.toFixed(1)}s · sent ${stats.sent.toLocaleString()} · ` +
      `${Math.round(stats.sent / secs).toLocaleString()} emails/s · retries ${stats.retries}`,
  );
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
