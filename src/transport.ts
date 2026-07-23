import { Batch, BatchResult, Recipient, Transport, TransientError } from "./types.js";

/* ------------------------------------------------------------------ */
/* Dry-run transport: simulates a bulk ESP endpoint so the full 1M    */
/* run can be demonstrated (and benchmarked) without a real provider. */
/* ------------------------------------------------------------------ */

export interface DryRunOptions {
  /** Fixed cost of one API round-trip in ms (default 80). */
  baseLatencyMs?: number;
  /** Extra latency per recipient in the batch, ms (default 0.05 → +50ms per 1000). */
  perRecipientMs?: number;
  /** Probability that a whole batch fails transiently, like a 503 (default 0.01). */
  transientFailureRate?: number;
  /**
   * Simulated provider-side quota in requests/sec (default: none). Requests
   * beyond it get a 429 with a Retry-After — which is how a real ESP behaves,
   * and what makes the client-side rate limiter demonstrable.
   */
  quotaPerSec?: number;
  /** Probability that an individual recipient is permanently rejected (default 0.001). */
  permanentRejectRate?: number;
  /** Hard-crash the process once this many sends have been simulated (demo of resume). */
  crashAfter?: number;
}

export class DryRunTransport implements Transport {
  readonly name = "dry-run";
  private simulatedSends = 0;
  private requestTimestamps: number[] = []; // sliding 1s window for the simulated quota
  private readonly opts: Required<Omit<DryRunOptions, "crashAfter" | "quotaPerSec">> & {
    crashAfter?: number;
    quotaPerSec?: number;
  };

  constructor(opts: DryRunOptions = {}) {
    this.opts = {
      baseLatencyMs: opts.baseLatencyMs ?? 80,
      perRecipientMs: opts.perRecipientMs ?? 0.05,
      transientFailureRate: opts.transientFailureRate ?? 0.01,
      permanentRejectRate: opts.permanentRejectRate ?? 0.001,
      crashAfter: opts.crashAfter,
      quotaPerSec: opts.quotaPerSec,
    };
  }

  async sendBatch(batch: Batch): Promise<BatchResult> {
    const { baseLatencyMs, perRecipientMs, transientFailureRate, permanentRejectRate, crashAfter } =
      this.opts;

    // Simulated provider-side quota: reject the request the moment it arrives
    // (a real limiter doesn't do your work first), with a Retry-After telling
    // the client when the window frees up.
    if (this.opts.quotaPerSec !== undefined) {
      const now = Date.now();
      this.requestTimestamps = this.requestTimestamps.filter((t) => now - t < 1000);
      if (this.requestTimestamps.length >= this.opts.quotaPerSec) {
        const retryAfterMs = 1000 - (now - this.requestTimestamps[0]!);
        throw new TransientError("simulated 429 Too Many Requests", {
          retryAfterMs,
          rateLimit: true,
        });
      }
      this.requestTimestamps.push(now);
    }

    // Simulate network + provider processing time, with ±30% jitter.
    const latency =
      (baseLatencyMs + batch.recipients.length * perRecipientMs) * (0.7 + Math.random() * 0.6);
    await sleep(latency);

    // Simulate provider hiccups (5xx, dropped connection): the whole request
    // fails, nothing was sent, the pipeline should back off and retry.
    if (Math.random() < transientFailureRate) {
      throw new TransientError("simulated 503 Service Unavailable");
    }

    // Simulate per-recipient permanent rejections (malformed address, suppression list).
    const rejected: Recipient[] = [];
    let accepted = 0;
    for (const r of batch.recipients) {
      if (Math.random() < permanentRejectRate) rejected.push(r);
      else accepted++;
    }

    // Do the REAL client-side work the ESP path does — build the full
    // request body (1,000 personalization entries) and serialize it — then
    // discard the result. This keeps the benchmark honest: the dry-run
    // number includes every cost the real transport pays except the wire.
    // (Measured: ~0.5ms per batch, ~0.5s per 1M campaign.)
    JSON.stringify(buildEspBody(batch));

    // Render the message for one recipient per batch — a smoke test that the
    // local template function executes. Rendering all 1,000 would simulate
    // work the real path never does: the ESP performs the merge server-side,
    // so the fully-rendered message never exists client-side.
    const sample = batch.recipients[0];
    if (sample) renderMessage(sample);

    this.simulatedSends += accepted;
    if (crashAfter !== undefined && this.simulatedSends >= crashAfter) {
      // Deliberately brutal: no cleanup, no flush. This is the point —
      // the checkpoint must survive a real crash, not a graceful shutdown.
      console.error(`\n[dry-run] simulating hard crash after ~${this.simulatedSends} sends`);
      process.exit(137);
    }

    return { accepted, rejected };
  }
}

/** The personalization itself — trivial CPU-wise, which is rather the point. */
export function renderMessage(r: Recipient): { subject: string; text: string } {
  return {
    subject: `A little something for you, ${r.name}`,
    text: `Hi ${r.name},\n\nWe're running a promotion we think you'll like...\n`,
  };
}

/* ------------------------------------------------------------------ */
/* ESP transport: shaped like a real bulk provider (SendGrid v3-style */
/* personalizations). Not exercised in the demo — it exists to show   */
/* exactly where the real call goes and that the pipeline is agnostic.*/
/* ------------------------------------------------------------------ */

/**
 * One request body carries the whole batch: a shared template plus one
 * "personalization" entry per recipient. The provider does the fan-out AND
 * the merge — note nothing here is a rendered message. Shared by the real
 * transport (to send) and the dry-run (to keep the benchmark's client-side
 * costs honest).
 */
export function buildEspBody(batch: Batch): object {
  return {
    from: { email: "promo@example.com", name: "Example Promotions" },
    subject: "A little something for you, {{name}}",
    content: [
      {
        type: "text/plain",
        // CAN-SPAM requires a working unsubscribe mechanism and the sender's
        // physical postal address in every commercial message. The
        // {{unsubscribe_url}} value is injected by the ESP's subscription
        // tracking (a per-recipient signed token — never the raw address in
        // a URL). A real integration also enables the List-Unsubscribe and
        // List-Unsubscribe-Post headers: one-click unsubscribe is mandatory
        // under Gmail/Yahoo bulk-sender rules.
        value:
          "Hi {{name}},\n\nWe're running a promotion...\n\n—\n" +
          "Unsubscribe: {{unsubscribe_url}}\n" +
          "Example Promotions, 123 Example St, Example City",
      },
    ],
    personalizations: batch.recipients.map((r) => ({
      to: [{ email: r.email, name: r.name }],
      substitutions: { name: r.name },
    })),
  };
}

export class EspTransport implements Transport {
  readonly name = "esp";

  constructor(
    private readonly apiKey: string,
    private readonly endpoint = "https://api.sendgrid.example/v3/mail/send",
  ) {}

  async sendBatch(batch: Batch): Promise<BatchResult> {
    const body = buildEspBody(batch);

    const res = await fetch(this.endpoint, {
      method: "POST",
      headers: { authorization: `Bearer ${this.apiKey}`, "content-type": "application/json" },
      body: JSON.stringify(body),
    });

    if (res.status === 429 || res.status >= 500) {
      // Retryable: rate limit or provider-side failure. Honour Retry-After if
      // present — the provider knows its own quota window better than our
      // exponential guess does. The header is either delta-seconds or an HTTP date.
      const header = res.headers.get("retry-after");
      let retryAfterMs: number | undefined;
      if (header) {
        const secs = Number(header);
        retryAfterMs = Number.isFinite(secs)
          ? secs * 1000
          : Math.max(0, new Date(header).getTime() - Date.now()) || undefined;
      }
      throw new TransientError(`ESP responded ${res.status}`, {
        retryAfterMs,
        rateLimit: res.status === 429,
      });
    }
    if (!res.ok) {
      // 4xx other than 429: our request is malformed — retrying is pointless.
      // Fail loudly rather than silently dropping a batch. Truncate the
      // provider's response body: error bodies can echo the request
      // (recipient emails/names), and this string ends up in terminal
      // output and logs — bounded, PII-light errors only.
      const detail = (await res.text()).slice(0, 200);
      throw new Error(`ESP rejected batch ${batch.index}: ${res.status} ${detail}`);
    }
    return { accepted: batch.recipients.length, rejected: [] };
  }
}

export function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}
