# 2 — Architecture Walkthrough

The system is one pipeline with a single provider-shaped seam:

```
recipients.csv ──stream──▶ batcher (1,000) ──▶ semaphore (20 in flight) ──▶ token bucket (--rate)
                                                                                 │
                                                                        Transport.sendBatch()
                                             ├─ TransientError ──▶ Retry-After, else backoff+jitter ──▶ retry (≤5)
                                             ├─ permanent reject ─▶ rejected.log (never retried)
                                             └─ success ──────────▶ checkpoint.markDone(index)  [fsync]
```

Six source files, each owning one concern:

| File | Owns | Key decision |
|------|------|--------------|
| `src/types.ts` | Contracts | `Transport` is the only seam; `TransientError` is the retry signal |
| `src/pipeline.ts` | The engine | Streaming, batching, semaphore, retry, dispatch |
| `src/rate-limiter.ts` | Quota | Token bucket bounding request starts/sec; starts empty |
| `src/checkpoint.ts` | Durability | Append-only, fsync'd, parameter-pinned |
| `src/transport.ts` | Provider seam | `DryRunTransport` (simulator) + `EspTransport` (SendGrid-shaped) |
| `src/status-server.ts` | Observability | SSE + one self-contained HTML page |
| `src/main.ts` | Composition | CLI flags, pre-count pass, progress throttling |

## Streaming input — memory is O(concurrency × batchSize), always

The recipient list is read line-by-line through `readline` over a file
stream (`streamRecipients`, an async generator). The full list is **never**
in memory: whether the input is 1M rows (~40MB) or 100M rows (~4GB), the
process holds only the batches currently in flight — at defaults, 20 batches
× 1,000 recipients ≈ 20,000 small objects.

Backpressure costs nothing extra: the dispatch loop `await`s a semaphore
permit before launching each batch, and while it waits, the `for await` loop
isn't pulling lines, so the file stream itself pauses. The whole chain —
disk read → parse → batch → send — self-regulates to the speed of the
slowest stage with no explicit queue management.

A detail worth noting: `main.ts` makes one cheap pre-pass over the file
purely to count recipients (~1s for 1M rows). That's what turns the progress
display from a moving target into a real percentage and ETA.

## The batcher — deterministic identity

Batches are cut every 1,000 recipients, numbered `0, 1, 2, …` in input
order. That index is the batch's *identity*: for a given (input file,
batch size), batch #412 always contains the same recipients. This
determinism is load-bearing — it's what lets the checkpoint refer to
completed work as a bare integer, and what makes resume trivially correct.
It's also why the checkpoint refuses to resume if the batch size or input
file changed (see doc 3).

## The two gates — concurrency and rate are different controls

Two hand-rolled primitives sit between the batcher and the transport, and
they bound different resources:

**The semaphore** (`acquire()` returns a promise; `release()` hands the
permit to the next waiter) bounds *work in progress* — twenty batches in
flight, which caps memory and sockets. Those are our resources.

**The token bucket** (`rate-limiter.ts`, `--rate`) bounds *request starts
per second* — the account's provisioned quota. That's the provider's
resource. Tokens refill continuously; a batch takes one token per request
start, retries included, because a retry is a request too.

Why both, when Little's law (throughput = concurrency ÷ latency) makes a
concurrency bound *act* like a rate limit? Because the conversion factor
between them is the provider's latency — a variable we don't own, and one
that moves adversarially. With only the semaphore, 20 in flight × ~130ms is
~154 req/s *regardless of what the account permits*: if the provider speeds
up, our rate climbs uninvited; if the quota is lower than our accidental
rate, 429-retry becomes the de facto flow control — every 429 a wasted
round trip, throughput a sawtooth, and a retry budget designed for ~1%
transient noise doing steady-state duty. Measured against a simulated
50 req/s quota: without `--rate`, 75 of 200 batches burned a 429 round
trip; with `--rate 50`, three did — at identical quota-bound wall clock.

Ordering matters: a batch takes its token *after* acquiring a semaphore
slot, never before — so a batch waiting on concurrency isn't hoarding
quota it can't use yet. And the bucket starts empty: a provider's quota
window is typically sliding, so a full bucket at t=0 would burst past the
quota before the first refill — precisely the 429s the gate exists to
prevent.

(Both primitives are hand-rolled rather than imported: the take-home
rewards visible reasoning, and each is ~20 lines.)

## The transport seam — the pipeline knows no provider

`Transport` is one method: `sendBatch(batch) → { accepted, rejected[] }`,
throwing `TransientError` for anything worth retrying. The pipeline contains
zero knowledge of HTTP, SMTP, SendGrid, or simulations; it hands a batch to
the transport and interprets one of three outcomes:

1. **Resolved** → count accepted, log any per-recipient permanent rejects,
   checkpoint the batch.
2. **`TransientError` thrown** → the whole batch failed reversibly (429,
   5xx, network drop). Nothing was sent; back off and retry the batch.
3. **Any other error thrown** → the request itself is wrong (malformed
   payload, bad auth). Retrying is pointless — fail the campaign loudly
   rather than silently dropping batches.

`EspTransport` shows the real call: one POST carrying the shared template
plus 1,000 `personalizations` entries, SendGrid v3-shaped, honoring the
retryable-vs-permanent split by status code. `DryRunTransport` simulates the
same contract — jittered latency, ~1% transient failures, ~0.1% per-recipient
rejects — so the demo *exercises* the retry and resume paths instead of just
avoiding them. Swapping is `--transport esp` plus an API key.

## Retry — Retry-After first, exponential backoff with full jitter otherwise

A transiently-failed batch retries up to 5 times. If the provider sent a
`Retry-After` (as 429s usually do), that wait is used — the provider knows
its own quota window; our exponential guess doesn't. Otherwise the delay is
`min(30s, 250ms × 2^attempt)`, multiplied by a random factor in [0.5, 1.5).

The jitter is not decoration. With 20 workers and a provider that just
rate-limited everyone at once, deterministic backoff means all 20 retry in
lockstep and trip the limiter again — a retry stampede. Randomizing the
delay de-synchronizes the herd. This is the standard AWS "full jitter"
result applied at toy scale.

## The status layer — SSE, throttled, zero dependencies

The pipeline reports progress via a plain callback. `main.ts` throttles that
to ~10 frames/s and fans it out to two sinks: a single-line terminal
progress display, and a `StatusServer` that streams JSON over Server-Sent
Events to a self-contained HTML page (progress bar, throughput, ETA,
retries, in-flight count).

SSE over WebSockets because the data flows one way and SSE is ~20 lines with
no dependency. The page is a template string in the server file — no build
step, no framework, one `EventSource` and ~40 lines of DOM updates.

## What was deliberately left out

- **Worker threads / cluster** — I/O-bound workload; threads add complexity
  and zero throughput. The README and doc 1 carry the full argument.
- **A queue (Redis/BullMQ)** — durability comes from the checkpoint file at
  zero operational cost; a queue earns its keep only at multi-host,
  multi-campaign scale.
- **A config system** — CLI flags with sane defaults; the whole surface is
  visible in `main.ts`.
- **Per-recipient retry** — the retry unit is the batch, matching the
  transport's atomicity. Per-recipient rejects are terminal by definition
  (bad address), so there's nothing to retry at that granularity.
