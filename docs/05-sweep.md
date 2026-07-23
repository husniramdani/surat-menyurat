# 5 — Concurrency Sweep: the Client Ceiling and the Cost of Ignoring Your Quota

Two regimes, one 200,000-recipient input (200 batches), one run per config,
`maxAttempts` raised to 10 so the sweep observes degradation instead of
dying of it. Latency = batch completion latency: dispatch → durable
checkpoint, including rate-limit waits, all attempts, and backoffs.
Reproduce with `pnpm generate 200000 sweep.csv && pnpm sweep`.

## Regime A — unlimited: where is the client's ceiling?

No provider quota; concurrency is the only variable.

| Concurrency | Wall | Emails/s | p50 | p95 | p99 | Retries |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 27.3s | 7,321 | 136 | 168 | 172 | 1 |
| 5 | 5.6s | 35,932 | 133 | 167 | 516 | 3 |
| 10 | 3.1s | 64,197 | 133 | 186 | 482 | 2 |
| 20 | 1.4s | 143,844 | 129 | 168 | 174 | 1 |
| 40 | 1.2s | 172,245 | 139 | 174 | 476 | 6 |
| 80 | 0.6s | 334,139 | 134 | 177 | 490 | 2 |

Readings:

- **Scaling is near-ideal through c=20** (143.8k/s measured vs ~148k/s
  theoretical = 97% efficiency), then efficiency falls: c=40 achieves 58%
  of its theoretical rate, c=80 about 56%. p50 stays flat at ~134ms
  throughout — the slots aren't getting slower, they're going *unfilled*.
  The constraint at high concurrency is the dispatch side: parsing 1,000
  CSV lines per batch launch plus the per-batch loop work (~1.5ms of
  build/stringify/fsync) caps how fast slots can be refilled. **The client
  ceiling on this machine is ~330k emails/s, and it's the input reader and
  per-batch CPU — not the network path, and not worth optimizing while any
  real quota sits orders of magnitude below it.**
- **The ceiling's *signature* is machine-dependent; its *identity* isn't.**
  The same sweep on a laptop-class machine hit the ceiling at ~140k
  emails/s with the opposite tell: p50 *rising* (143 → 261ms) as
  concurrency climbed — there, per-batch loop work queues on the event
  loop, rather than slots going unfilled. Two machines, two signatures
  (starved dispatch vs. contended loop), one diagnosis: the ceiling is
  client CPU. Expect your numbers, and which symptom you see first, to
  vary with hardware; the conclusion — it's never the network path —
  doesn't.
- **p99 in this regime is not congestion** — the ~480–516ms p99 values are
  exactly the ~1% simulated 503s wearing their one backoff (250ms × jitter
  on top of a ~134ms send). Rows where the RNG produced almost no failures
  (c=1, c=20) show p99 ≈ p95 ≈ 170ms. Tail latency here measures the retry
  policy, not the pipeline.
- Caveat: at c=80 the whole run is 2.5 waves of batches, so ramp-up/tail
  effects are a meaningful share of the 0.6s wall clock. The ceiling number
  is indicative, not precise.

## Regime B — 50 req/s provider quota, no client limiter

The 429-retry-as-flow-control scenario, deliberately: concurrency pushed
past saturation (saturation ≈ c=7 at ~135ms latency) with no `--rate` gate.

| Concurrency | Wall | Emails/s | p50 | p95 | p99 | 429s |
|---:|---:|---:|---:|---:|---:|---:|
| 5 | 5.8s | 34,573 | 135 | 171 | 550 | 0 |
| 10 | 4.1s | 48,160 | 141 | 531 | 633 | 45 |
| 20 | 4.2s | 47,683 | 149 | 893 | 1,042 | 75 |
| 40 | 4.8s | 41,689 | 922 | 1,066 | 2,039 | 134 |
| 80 | 3.3s | 61,097 | 1,017 | 2,901 | 3,086 | 222 |

The prediction — throughput flattens at the quota, p99 degrades above it
as self-inflicted 429s pile up retry work — is what the data shows, with
two refinements worth naming:

- **Throughput pins at the quota** (~48k/s against a 50k/s ceiling) from
  c=10 onward. Extra concurrency buys zero throughput: c=20 and c=40 move
  the same mail as c=10 while quadrupling wasted round trips. The c=80 row
  reading *above* quota (61k/s) is a short-run artifact: the provider's
  sliding window admits an initial burst of 50 free requests at t=0, which
  amortizes over only 3.3s of run — sustained rate is still quota-bound.
- **It's not only p99 that degrades — the *median* collapses.** p99 climbs
  monotonically (550 → 633 → 1,042 → 2,039 → 3,086ms), but the sharper
  signal is p50: ~140ms through c=20, then ~1,000ms at c=40+. Past a point,
  429-retry isn't a tail phenomenon — the *typical* batch spends most of
  its life sleeping through Retry-After waits. Median latency ~7×, zero
  throughput gained, 429 count scaling linearly with excess concurrency.
- 429s track excess demand almost exactly: demand at c=40 is ~296 req/s
  against 50 allowed, and 134 of 200 batches ate at least one rejection.

## The operational moral

Concurrency past saturation is pure downside under a quota: same
throughput, ~7× median latency, linearly growing waste. The two-gates
design (doc 2) makes the good configuration expressible: set `--rate` to
the quota and concurrency to just above `rate × latency`, and both regimes'
pathologies disappear — which is also why `--transport esp` refuses to run
without `--rate`.
