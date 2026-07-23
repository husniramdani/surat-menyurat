/** A single recipient parsed from the input CSV. */
export interface Recipient {
  email: string;
  name: string;
}

/** A batch of recipients, identified by a deterministic index in the input stream. */
export interface Batch {
  /** 0-based batch number. Deterministic for a given (input file, batchSize). */
  index: number;
  recipients: Recipient[];
}

/**
 * Result of attempting to send one batch.
 * A batch either succeeds as a whole (possibly with some per-recipient
 * permanent rejections, e.g. malformed addresses) or throws a TransientError,
 * in which case the caller retries the entire batch.
 */
export interface BatchResult {
  /** Recipients accepted by the provider. */
  accepted: number;
  /** Recipients permanently rejected (bad address etc.) — never retried. */
  rejected: Recipient[];
}

/**
 * The one seam in the system. The pipeline knows nothing about HTTP, SMTP,
 * SendGrid or simulations — it hands a Transport a batch and interprets the
 * outcome. Swapping DryRunTransport for EspTransport is a one-line change.
 */
export interface Transport {
  readonly name: string;
  sendBatch(batch: Batch): Promise<BatchResult>;
}

/** Throw this from a Transport for errors that are worth retrying (429, 5xx, network). */
export class TransientError extends Error {
  /**
   * When the provider said how long to wait (Retry-After), that beats our
   * blind exponential guess — they know their own quota window.
   */
  readonly retryAfterMs?: number;
  /** True when this was a 429 — tracked separately, because each one is a wasted request. */
  readonly rateLimit: boolean;

  constructor(message: string, opts: { retryAfterMs?: number; rateLimit?: boolean } = {}) {
    super(message);
    this.name = "TransientError";
    this.retryAfterMs = opts.retryAfterMs;
    this.rateLimit = opts.rateLimit ?? false;
  }
}

/** Live counters the pipeline maintains; the status server streams these. */
export interface Stats {
  totalRecipients: number; // known after the input has been fully streamed (0 = still counting)
  sent: number;
  rejected: number;
  retries: number;
  rateLimited: number; // 429s received (each one is a wasted round trip)
  /**
   * Recipients counted into `sent` that were NOT sent this run — their
   * batches were skipped via the checkpoint. Kept separate so rate
   * calculations can report real send throughput instead of an inflated
   * figure (skips are near-free lookups, not pipeline speed).
   */
  skippedRecipients: number;
  batchesCompleted: number;
  batchesSkipped: number; // resumed from checkpoint
  inFlight: number;
  startedAt: number;
  finishedAt: number | null;
}
