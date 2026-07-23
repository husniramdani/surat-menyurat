# 4 — Performance: Measurements, the Real Bottleneck, and the Path to Production

## Measured results

All numbers from real runs of the delivered code (dry-run transport
simulating an 80ms-base-latency bulk API with ±30% jitter, ~1% transient
failure rate, ~0.1% per-recipient permanent rejects; batch 1,000;
concurrency 20; Node 22).

**Full campaign — 1,000,000 recipients:**

| Metric | Value |
|--------|------:|
| Wall clock | **7.4s** |
| Throughput (steady state) | **~140,000 emails/s** |
| Throughput (whole-run average) | ~135,000 emails/s |
| Requests made | 1,000 (+14 retries) |
| Transient failures retried | 14 |
| Permanent rejects logged | 1,019 (~0.1%, by design of the simulator) |
| Peak memory shape | O(concurrency × batchSize) ≈ 20k recipient objects |

**Crash + resume — `--crash-after 400000`, then rerun:**

| Metric | Value |
|--------|------:|
| Run 1: batches checkpointed before hard crash | 400 |
| Run 2: batches skipped via checkpoint | 400 |
| Run 2: batches sent | 600 |
| Run 2: wall clock | 4.6s |
| Duplicate batch indices in final checkpoint | **0** (1,000 unique) |

**Throughput ramp.** Cumulative throughput climbs from ~8k/s in the first
100ms to ~140k/s within the first second, then holds flat to the end. The
ramp is the pipeline filling its 20 in-flight slots; the plateau is the
steady state where a new batch launches the instant any slot frees. The
visible dips in the run log line up with retry backoffs — a slot sitting
idle for 250–500ms while a batch waits out its jittered delay.

## Why these specific numbers

The arithmetic is worth showing because it demonstrates the system behaves
as designed, not accidentally:

- Each batch costs ~130ms simulated (80ms base + 50ms for 1,000 recipients,
  ±30% jitter).
- 20 slots × (1 batch / 0.13s) × 1,000 recipients ≈ **154k emails/s**
  theoretical ceiling.
- Measured steady state ~140k/s ≈ 91% of ceiling; the gap is jitter
  variance, retry pauses, and checkpoint fsyncs. Nothing is mysteriously
  slow, which is the point of doing the arithmetic.

Scaling knobs, and what they'd actually do:

| Knob | Effect | Limit it runs into |
|------|--------|--------------------|
| `--concurrency` ↑ | More work in flight (memory/sockets) | provider rate limit (429s) if `--rate` unset |
| `--rate` | Pins request starts/sec to the account quota | the quota itself — by design |
| `--batch-size` ↑ | Fewer requests, better amortization | provider's per-request cap (1,000 for SendGrid-style) |
| `--latency` ↓ (dry-run) | Models a faster provider | nothing client-side — proves the client isn't the limit |

**Rate limiter vs. 429-retry as flow control — measured.** 200k recipients
against a simulated provider quota of 50 req/s (sliding window, instant
429 + Retry-After):

| | Wall clock | 429s (wasted round trips) | Total requests |
|---|---:|---:|---:|
| No `--rate` (semaphore only) | 4.2s | 75 | 276 |
| `--rate 50` (token bucket) | 4.2s | 3 | 203 |

Wall clock is identical because both runs are quota-bound — the provider
admits 50 batches/s either way. What the limiter buys is everything else:
27% fewer requests for the same work, a retry path that stays exceptional
instead of steady-state (75 429s across 200 batches means routinely burning
attempts from a 5-attempt budget sized for ~1% transient noise), and a
client that looks like a well-behaved integration instead of a stampeder.
The residual 3 are boundary races from running at exactly 100% of quota;
provisioning `--rate` at ~95% of quota removes them.

At full 1M scale, an earlier version of this code demonstrated stakes
higher than waste: with 429s charged against the 5-attempt budget, the
no-limiter arm **aborted outright** — observed on a second machine at
18.3%, when one batch lost five consecutive quota-window races (starved
batches all wake at the same window boundary, so ~20 contenders race for
it every second; across 1,000 batches, someone eventually loses five
straight). That observation drove a design change: 429s now wait out
congestion on a per-batch *time* budget (60s ceiling, the livelock guard)
and never consume attempts, which are reserved for genuine faults —
doc 3 has the two-budget taxonomy. A misconfigured no-`--rate` run now
grinds to completion at the quota instead of dying, and the abort remains
only for true starvation, where it still fails loudly, checkpointed, with
the fix named in the error. The lesson stands either way: without a rate
gate, the retry machinery becomes your flow control — the only question
is which failure mode it picks.

## Client-side serialization — the real per-recipient work, measured

The dry-run transport deliberately skips per-recipient work the real
transport doesn't do (see the comment in `DryRunTransport`) — but the real
transport *does* do some: building 1,000 personalization objects per batch
and `JSON.stringify`-ing the request body. So the dry run now does exactly
that — it builds and serializes the real request body via the same
`buildEspBody()` the ESP transport sends, and discards the result. The
headline benchmark therefore includes every client-side cost of the real
path except the wire itself. Measured in isolation (micro-benchmark: 1,000
iterations = one full campaign, Node 22):

| | Per batch | Whole 1M campaign |
|---|---:|---:|
| Request body size | ~112 KB | ~115 MB uploaded |
| Object construction | 0.07 ms | ~0.07 s CPU |
| Construction + stringify | 0.49 ms | **~0.5 s CPU** |

Half a second of CPU per million emails, arriving in 0.5ms slices that
never meaningfully block the event loop — two orders of magnitude below
the I/O budget (20 slots × 7.4s ≈ 148 slot-seconds). Note also what the
template-plus-substitutions format is doing for the wire: shipping 1M
fully-rendered ~1–2KB bodies would be 1–2GB of upload; shipping one
template per batch plus bare variables is ~115MB, a ~10–15× compression.
Server-side templating isn't just delegation of work — it's a smaller
payload for the same campaign.

One detail this explains: the message template is only *rendered* once per
batch in the dry run (a smoke test that the personalization path executes).
That's fidelity, not corner-cutting — in the real path the fully-rendered
message for a given recipient never exists client-side at all; the ESP
performs the merge during fan-out.

With serialization included, the re-baselined benchmark (5 runs, current
code, checkpoint on disk) is **6.9–7.2s, mean 7.06s** — against the original
reference run's 7.4s. The ±0.3s run-to-run spread (the simulated latency is
±30% per batch) is larger than the ~0.5s of added real work is visible
within: the real client-side costs sit inside the noise floor of the I/O
they ride alongside. Single-run comparisons below this resolution are
meaningless, which is why every A/B in this document reports multiple runs
and the spread.

## The fsync ledger — holding the checkpoint to the same standard

The checkpoint fsyncs after every batch: 1,000 synchronous disk syncs on
the event loop, inside a concurrent pipeline. Doc 2 uses ~10ms as the
threshold where a synchronous block on the event loop starts to matter, so
this deserves its own measurement rather than an exemption. Micro-benchmark
of 1,000 append+fsync cycles on the same filesystem:

| | Value |
|---|---:|
| Median | 0.87 ms |
| Average | 1.0 ms |
| p99 | 1.7 ms |
| Worst observed | 22.8 ms |
| **Total blocked-loop time per campaign** | **~1.0 s** |

Two separate questions hide in "is that fine":

**Per-block latency:** median and p99 are 5–10× under the threshold; the
one 22.8ms outlier breaches it, roughly once per campaign. Verdict: passes,
with a known rare exception.

**Aggregate wall-clock cost:** ~1.0s of blocked loop sounds like ~14% of a
7s run — but blocked-loop time only becomes wall-clock time when the block
collides with an event that was due (a send completing, a timer firing).
At ~270 events/s, a 1ms block collides ~27% of the time, and the delay per
collision is under 1ms — expected cost under ~0.3s. Measured A/B, 5 full
1M campaigns per arm: checkpoint on disk **6.9–7.2s (mean 7.06)**, on
tmpfs where fsync is ~free **6.8–7.3s (mean 6.98)**. The 0.08s difference
of means is far inside the per-arm spread — against the mock transport,
the fsync cost is unresolvable.

**Does that conclusion transfer past the mock?** Two things differ against
a real provider, and they pull in opposite directions. The mock's waits
are `setTimeout` — the loop is idle between events, which *understates*
collisions; a real transport does TLS encryption and HTTP parsing on the
loop for every batch, raising utilization. But the mock also runs at ~143
batches/s, where a real rate-limited account might run ~10/s — spreading
the same 1,000 fsyncs over 100+ seconds, which *overstates* collisions by
an order of magnitude. Rather than argue about which wins:
`scripts/bench-tls.ts` runs the real `EspTransport` — real handshakes,
real per-batch encryption of ~112KB bodies, real HTTP parsing across 20
connections — against a local HTTPS server (separate process, so its work
doesn't contaminate the measured loop) that delays responses by the same
jittered ~130ms. Full 1M campaign, 3 runs per arm:

| Checkpoint | Wall clock | Mean |
|---|---|---:|
| Disk (fsync real) | 7.3 / 7.3 / 7.4 s | 7.33 s |
| tmpfs (fsync ~free) | 6.9 / 7.0 / 7.1 s | 7.00 s |

Under genuine crypto load the ranges stop overlapping: fsync alone costs
+0.08s (noise), TLS alone +0.02s (noise), but both together +0.35s — a
real if modest interaction term (a busier loop converts more of fsync's
blocked time into wall clock), and at a real account's ~10 batches/s both
factors shrink together, so the conclusion transfers to production
comfortably.

**Where this stops being fine:** the arithmetic above is local-NVMe
arithmetic. On network-attached storage, fsync routinely costs 5–20ms —
then every append breaches the threshold, the aggregate becomes 5–20s of
blocked loop, and the fix is group commit: fsync every N batches or every
T ms, accepting a duplicate window of N batches instead of one. That's the
production knob, and it's a one-line change in `markDone`. (Making the
fsync async instead doesn't reduce device time, but it would unblock the
loop — the simpler first move if profiling ever shows collisions.)

## Where the bottleneck really is

The dry-run numbers exist to prove a negative: **the client is not the
limit.** One Node process pushes 140k emails/s through the full pipeline —
parsing, batching, retrying, fsyncing — without saturating a single core.

Against a real ESP, the same code runs into, in order:

1. **Your provisioned sending quota.** ESPs meter outbound volume per
   account. SES famously starts at low double digits per second and must be
   raised by request; SendGrid tiers by plan. At a provisioned 10k emails/s,
   the 1M campaign takes 100 seconds and *no client-side change moves that
   number.*
2. **Per-connection rate shaping** at the provider's edge — solved by the
   same concurrency knob, tuned down rather than up.
3. Only then, hypothetically, client-side limits — which the dry-run
   demonstrates are two orders of magnitude away.

This is the defining property of the batch-API approach: it is the only one
whose bottleneck is the *unavoidable* one. The fix for "not fast enough" is
a quota-increase ticket to the provider, not more code. Sequential sending
hits latency accounting first; individual concurrent sending hits per-request
overhead and rate limiting first; raw SMTP hits reputation first. All of
those are artificial ceilings that better engineering removes — this design
removes all of them, leaving only the one that's contractual.

## What production hardening would add

In rough priority order, none of it changing the core architecture:

1. **Suppression-list check before send.** Unsubscribes and prior bounces
   must be excluded — in most jurisdictions this is law (CAN-SPAM, GDPR),
   not polish. Belongs as a filter stage in the stream, before batching.
2. **Idempotency keys per batch** (`campaignId:batchIndex`) passed to the
   provider, upgrading at-least-once to effectively-exactly-once and closing
   the one-batch duplicate window (doc 3).
3. **Bounce/complaint webhooks** feeding back into the recipient store, so
   the next campaign's list is cleaner than this one's.
4. **Warm-up scheduling** for a fresh sending domain/IP — providers ramp new
   senders; the campaign engine should shape volume to that curve
   (a time-varying concurrency bound slots into the existing semaphore).
5. **Rate self-tuning (AIMD)** — the static `--rate` + `Retry-After` handling
   is in place; the next step is treating 429s as congestion signals,
   TCP-style: cut the bucket's rate multiplicatively, probe upward
   additively. That turns "file a ticket to learn your quota" into
   "converge on it."
6. **At true multi-campaign scale:** promote the checkpoint file to a shared
   queue (SQS/BullMQ) so multiple hosts can consume one campaign — approach 5
   from doc 1, adopted exactly when its operational cost buys something.

## Reproducing every number

```bash
pnpm install
pnpm generate                      # 1M synthetic recipients (~40MB CSV)
pnpm send                          # full run; live page at :3210
pnpm send --crash-after 400000     # hard-crash mid-campaign
pnpm send                          # resume; observe 400 skipped
tail -n +2 campaign.checkpoint | sort -n | uniq -d | wc -l   # 0 = no dupes

# rate limiter vs 429-retry as flow control
pnpm send --sim-quota 50
pnpm send --sim-quota 50 --rate 50

# fsync A/B (run several of each — single runs can't resolve sub-noise effects)
pnpm send --no-server                                   # checkpoint on disk
pnpm send --no-server --checkpoint /dev/shm/b.ckpt      # checkpoint on tmpfs

# real TLS + HTTP through the real EspTransport, local delayed server
pnpm exec tsx scripts/bench-tls.ts
pnpm exec tsx scripts/bench-tls.ts --checkpoint /dev/shm/tls.ckpt
```
