/**
 * Token-bucket rate limiter — the second gate, and a different one than the
 * semaphore. The semaphore bounds WORK IN PROGRESS (memory, sockets); this
 * bounds REQUEST STARTS PER SECOND (the provider's quota). With only the
 * semaphore, effective rate = concurrency / latency — a number set by the
 * provider's latency, not by the account's quota, which leaves 429-retry
 * acting as flow control: wasteful round trips, sawtooth throughput, and a
 * retry budget (designed for ~1% transient noise) doing steady-state duty.
 *
 * Tokens refill continuously at `ratePerSec`, capped at `burst`. Callers
 * `take()` one token per request start — including retries, since a retry
 * is a request too.
 */
export class RateLimiter {
  private tokens: number;
  private lastRefill = Date.now();
  private waiters: Array<() => void> = [];
  private timer: NodeJS.Timeout | null = null;

  constructor(
    private readonly ratePerSec: number,
    private readonly burst: number,
  ) {
    if (ratePerSec <= 0) throw new Error("ratePerSec must be > 0");
    // Start EMPTY: a provider's quota window is typically sliding, so a full
    // bucket at t=0 means "burst past the quota before the first refill" —
    // exactly the 429s this gate exists to prevent. Burst capacity is for
    // riding out stalls mid-run, not for a cold-start spike.
    this.tokens = 0;
  }

  take(): Promise<void> {
    return new Promise((resolve) => {
      this.waiters.push(resolve);
      this.drain();
    });
  }

  private drain(): void {
    const now = Date.now();
    this.tokens = Math.min(
      this.burst,
      this.tokens + ((now - this.lastRefill) / 1000) * this.ratePerSec,
    );
    this.lastRefill = now;

    while (this.waiters.length > 0 && this.tokens >= 1) {
      this.tokens -= 1;
      this.waiters.shift()!();
    }

    // Someone is still waiting: wake up exactly when the next token lands.
    if (this.waiters.length > 0 && this.timer === null) {
      const msUntilToken = ((1 - this.tokens) / this.ratePerSec) * 1000;
      this.timer = setTimeout(() => {
        this.timer = null;
        this.drain();
      }, Math.max(5, msUntilToken));
      this.timer.unref?.();
    }
  }
}
