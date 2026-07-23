# 3 — Reliability: Checkpointing, Resume, and Honest Delivery Semantics

The speed story in docs 1–2 is only half the design. This half answers a
harsher question: **what happens when the process dies at email #600,000?**

The unacceptable answer is "run it again" — that re-sends 600,000 duplicates.
Duplicate promotional email is the worst failure mode this system has:
it's visible to every affected customer, it triggers unsubscribes and spam
reports, and it damages the sending domain's reputation. Slow is
recoverable; duplicates are not.

## The failure taxonomy

Every send attempt lands in exactly one of three buckets, and each bucket
has one correct response:

| Outcome | Examples | Response |
|---------|----------|----------|
| **Success** | 2xx from provider | Record durably, move on |
| **Congestion** | 429 rate limit | Wait `Retry-After` on a **time budget** (60s ceiling per batch) — attempts are not consumed |
| **Transient fault** | 5xx, network drop, timeout | Retry with backoff + jitter, up to 5 **attempts** |
| **Permanent failure** | Malformed address, suppression-listed recipient | Log to `rejected.log`, never retry |

The classification lives at the transport boundary (`TransientError` vs.
anything else), because only the transport knows what a provider's status
codes mean. One more case sits above the table: a *non-retryable request
error* (malformed payload, bad credentials). That fails the whole campaign
loudly — if the request is wrong, every batch will fail identically, and
silently dropping batches would be the one thing worse than duplicates.

## The checkpoint — an append-only log of completed batches

`campaign.checkpoint` is a text file: one header line pinning the run's
parameters, then one line per durably-completed batch index.

```
# campaign-checkpoint v1 input=recipients.csv batchSize=1000
0
3
1
…
```

Design decisions, each earning its place:

**Append-only, never rewritten.** A single short append is effectively
atomic on POSIX filesystems, and a file that's only ever appended to can't
be half-updated. There is no "save state" step to get wrong.

**fsync on every append.** An append that sits in the OS page cache when the
machine dies is an append that didn't happen — and here that means a batch
gets re-sent. One fsync per batch is ~1,000 fsyncs per campaign, measured at
~1ms each on local disk (median 0.87ms, p99 1.7ms) with wall-clock impact
below run-to-run noise — the full accounting, including when this stops
being cheap and group commit becomes the right trade, is in doc 4, "The
fsync ledger". Durability is the entire purpose of this file; buffering it
would be self-defeating.

**Torn-write tolerance.** If the process dies mid-append, the last line may
be partial ("41" of "412\n"). On load, any line that isn't exactly an
integer is discarded. The worst case is that batch #412 re-sends — see the
semantics section below for why that's the accepted trade.

**Parameter pinning.** Batch #412's contents are only well-defined for a
specific (input file, batch size). The header records both, and `open()`
refuses to resume against a mismatch. Without this check, resuming with
`--batch-size 500` would silently mis-align every index and skip the wrong
recipients — the kind of bug that's invisible until customers complain.
Refusing loudly beats guessing.

**Why batch indices and not email addresses?** Recording each sent address
would make the checkpoint ~40MB and require a set membership test per
recipient. Batch indices exploit the determinism established in doc 2: 1,000
integers describe a million sends. The unit of resume equals the unit of
send, which equals the unit of retry — one granularity everywhere.

## The ordering that makes it correct

```
1. transport.sendBatch(batch)   → provider accepted
2. checkpoint.markDone(index)   → fsync'd to disk
3. counters / UI update
```

The checkpoint line is written **after** the provider accepts and **before**
anything else observes success. The two possible crash positions:

- **Crash between 1 and 2:** the batch was sent but not recorded → it
  re-sends on resume. Window: one batch (≤1,000 emails), at most one per
  in-flight slot.
- **Crash anywhere else:** no inconsistency at all.

Writing the checkpoint *before* sending would invert the failure into
"recorded but never sent" — silently dropped recipients, undetectable
afterward. Between "up to one batch might duplicate" and "up to one batch
might silently vanish," duplication is the right side: it's bounded, visible,
and doesn't lie about coverage.

## The semantics, stated honestly

This system is **at-least-once with a one-batch duplicate window**. It is
not exactly-once, and no client-side system can be: exactly-once requires
the *receiver's* cooperation. The path to it is an idempotency key per batch
(e.g., `campaignId:batchIndex`) that the provider deduplicates on — the
`Transport` interface has an obvious home for it, and several ESPs support
exactly this. What the design guarantees by construction is that the
duplicate window is **one batch wide per in-flight slot, never "everything
since the campaign started."**

## Resume, demonstrated

The dry-run transport has a `--crash-after N` flag that calls
`process.exit(137)` mid-flight — deliberately brutal: no cleanup handlers, no
flushing, the moral equivalent of `kill -9`. The checkpoint must survive
*that*, not a polite shutdown.

Measured sequence from the delivered code:

```
$ pnpm send --crash-after 400000
  … 38.8%  sent=387,595 …
  [dry-run] simulating hard crash after ~400583 sends   (exit 137)
  → checkpoint holds 400 completed batch indices

$ pnpm send
  Resuming: 400 of 1000 batches already sent — they will be skipped.
  Done in 4.6s: 1000 batches total, 400 skipped, 600 sent this run
  → checkpoint holds exactly 1,000 indices, zero duplicates (verified by sort|uniq -d)
```

## Retry policy in detail

- **Two budgets, because 429 is not a fault.** A 429 is congestion — the
  correct response is to wait it out, not to error out. 429s therefore wait
  the provider's `Retry-After` (their number beats our exponential guess)
  on a per-batch **time budget** (60s cumulative ceiling) and never consume
  attempts. The ceiling is the livelock guard: a batch starved past it
  still fails loudly, with a message naming the fix (`--rate` at or below
  quota). This split was earned empirically — an early version charged
  429s against the attempt budget, and a full-scale run without `--rate`
  aborted at 18% when one unlucky batch lost five consecutive quota-window
  races (doc 4). With the rate limiter configured, this whole path is
  exceptional rather than steady-state — which is the point (doc 2, "The
  two gates").
- **Faults get backoff:** 5xx/network failures retry with
  `min(30s, 250ms × 2^(attempt−1))` — 250ms, 500ms, 1s, 2s …
- **Full jitter:** multiply by a random factor in [0.5, 1.5). Twenty workers
  failing at the same instant must not retry at the same instant, or they
  stampede the provider in lockstep forever.
- **Cap at 5 attempts (faults only):** a batch failing five times across
  ~4s of backoff is no longer "transient"; surfacing the error beats
  retrying into a wall. The campaign stops, the checkpoint holds everything
  completed so far, and the rerun resumes from exactly there — the failure
  path and the crash path are the same path, which is why it's trustworthy.
