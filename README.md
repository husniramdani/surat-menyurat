# campaign-sender

Send one promotional email to 1,000,000 recipients, personalized per
recipient, as fast as reasonably possible — **without ever sending anyone
two copies**. One Node/TypeScript process, ~500 lines, zero runtime
dependencies, 14 tests. The interesting part is the reasoning; this README
is the map, `docs/` has the depth.

```bash
pnpm install
pnpm generate     # 1M synthetic recipients (~40MB CSV)
pnpm send         # dry-run campaign, live status at http://localhost:3210
pnpm test         # checkpoint durability, retry classification, exactly-once E2E
```

Using Claude Code? Run **`/guide-me`** for an interactive tour — it walks
you through setup, the crash-resume demo, and the reading path step by step.

## How it works

```
recipients.csv ──stream──▶ batches of 1,000 ──▶ semaphore (20 in flight) ──▶ token bucket (--rate)
                                                                                  │
                                                                        Transport.sendBatch()
                                              ├─ 429 → wait Retry-After (time budget — congestion isn't a fault)
                                              ├─ 5xx/network → backoff + jitter (≤5 attempts)
                                              ├─ permanent reject → rejected.log, never retried
                                              └─ success → batch index appended to checkpoint (fsync)
```

The input is streamed, never loaded (memory is flat at ~20k rows whether
the list is 1M or 100M). Personalization is server-side: the ESP gets one
template plus per-recipient variables and does the merge during fan-out.
The `Transport` interface is the only provider seam — a simulator
(`dry-run`) and a SendGrid-shaped `esp` implementation plug into the same
pipeline.

## The argument, in four claims

**1. This is an I/O orchestration problem, not a compute problem.**
Interpolating a million names is milliseconds; worker threads optimize the
wrong layer. The whole game is: how few network operations, how many in
flight, and what happens when one fails. → `docs/01`

**2. Batching collapses the problem twice.** Requests: 1M → ~1,000 (one
bulk request carries 1,000 personalizations). Bytes: ~1–2GB → ~115MB
measured — templates + bare variables instead of a million rendered
bodies, a ~10–15× wire compression **no other design recovers**. The
second collapse is the underrated one. → `docs/01`, `docs/04`

**3. Concurrency and rate are different controls.** The semaphore bounds
work in flight (our memory/sockets); the token bucket bounds request
starts/sec (the provider's quota). With only a concurrency bound,
effective rate = concurrency ÷ *provider latency* — a number they control
— and 429-retry becomes your flow control. Measured: 75 wasted round trips
→ 3 at identical wall clock. `--transport esp` refuses to run without
`--rate`. → `docs/02`

**4. Duplicates are worse than slowness, so the semantics are explicit:
at-least-once with a one-batch duplicate window.** Batch indices are
deterministic; each success is fsync'd to an append-only checkpoint
*after* the provider accepts and *before* anything else observes it. A
crash at email #600,000 re-sends at most one batch per in-flight slot,
never 600,000. Kill it mid-run and watch:
`pnpm send --crash-after 400000 && pnpm send`. → `docs/03`

## What the tests caught (worth reading before trusting any of this)

The test suite found **two real bugs** in code whose numbers had already
been reported:

- **A torn checkpoint tail corrupted the *next* append.** Garbage without
  a trailing newline (crash mid-write) fused with the following batch
  index into one unparseable line — silently losing that batch's
  completion record. The earlier crash-resume demos ran clean, but this
  failure was live in them: one differently-timed crash and a batch record
  would have vanished (failing safe — a re-send, not a loss — but
  unrecorded). The checkpoint now seals torn tails on open.
  → `tests/checkpoint.test.ts`
- **`runPipeline` returned before `rejected.log` finished flushing**, so a
  caller reading the reject ledger at completion could see a partial file.
  Now awaited. → `tests/pipeline.test.ts`

Coverage: checkpoint (resume-skip, torn line, parameter-mismatch refusal),
retry classification (transient vs terminal, Retry-After honored over
backoff, maxAttempts surfaced), semaphore bound, and two end-to-end runs
asserting **every recipient is accounted for exactly once** — including a
terminal abort resumed across two runs with disjoint sends and full
coverage.

## Measured

| | |
|---|---|
| Full 1M campaign (dry-run, 80ms simulated bulk API) | **6.9–7.2s** (5 runs), ~140k emails/s |
| Client-side serialization (real body build + stringify, included in above) | ~0.5s per campaign |
| fsync (1,000 appends, measured ledger in `docs/04`) | ~1ms each; wall-clock cost below noise |
| Client ceiling (concurrency sweep, unlimited) | ~330k emails/s — the CSV reader + per-batch CPU, not the network |
| Under a 50 req/s quota, concurrency pushed past saturation | throughput pins at quota; **median** latency ~140ms → ~1,000ms; p99 → 3.1s; 429s scale linearly |

That last row is the operational moral: past saturation, extra concurrency
buys zero throughput and collapses the *median*, not just the tail — the
typical batch spends its life sleeping through Retry-After waits.
→ `docs/05`

## Security & compliance (read before pointing this at real people)

Fixed in review: status server now loopback-only; provider error bodies
truncated before logging (they echo PII); the template now carries an
unsubscribe link + postal address (CAN-SPAM), with one-click
List-Unsubscribe noted for the ESP integration. **Would fail an audit
as-is and is deliberately out of scope**: suppression-list checking before
send, consent records, and a retention policy for `rejected.log` and the
input CSV (both hold plaintext PII; the checkpoint deliberately holds
none). Full findings, including what's correctly scoped out. → `docs/06`

## Assumptions & scope

A lawfully-obtained list with consent managed upstream; a bulk ESP as the
delivery mechanism (raw SMTP at this scale is an IP-reputation trap —
`docs/01`); single process, single campaign (a queue earns its keep at
multi-host scale — the checkpoint gives the durability without the infra);
exactly-once left honest as at-least-once + a provider idempotency key
away (`docs/03`).

## Where the depth lives

| | |
|---|---|
| `docs/01-problem-and-approaches.md` | Five approaches, each with its real bottleneck; the decision |
| `docs/02-architecture.md` | Component walkthrough; the two gates; what was left out and why |
| `docs/03-reliability.md` | Checkpoint design, crash-resume, honest delivery semantics |
| `docs/04-performance.md` | Every number measured: serialization, the fsync ledger, TLS transfer test |
| `docs/05-sweep.md` | Concurrency sweep: client ceiling + the quota-wall pathology |
| `docs/06-security.md` | Audit findings: fixed / would-fail / scoped-out-but-stated |
| `docs/visual/*.html` | Architecture & benchmark visualizations (self-contained, light/dark) |
| `scripts/` | Recipient generator, two-regime sweep, real-TLS bench harness |

## CLI

```
pnpm send [--input recipients.csv] [--transport dry-run|esp]   # --rate REQUIRED for esp
          [--batch-size 1000] [--concurrency 20] [--rate REQ_PER_SEC]
          [--max-attempts 5] [--checkpoint campaign.checkpoint]
          [--reject-log rejected.log] [--port 3210] [--no-server]
          [--latency 80] [--crash-after N] [--sim-quota REQ_PER_SEC]   # dry-run knobs

pnpm sweep                            # two-regime concurrency sweep
pnpm exec tsx scripts/bench-tls.ts    # real TLS+HTTP through EspTransport, local server

# demos
pnpm send --crash-after 400000 && pnpm send        # crash mid-campaign, resume without duplicates
pnpm send --sim-quota 50 && pnpm send --sim-quota 50 --rate 50   # 429-storm vs token bucket
```
