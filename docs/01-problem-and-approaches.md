# 1 — The Problem, and Five Ways to Solve It

> Send the same promotional email to 1,000,000 recipients, personalized with
> each recipient's name, as fast as reasonably possible.

## Framing: what kind of problem is this?

Before comparing approaches it's worth pinning down what the workload actually
is, because the wrong framing leads straight to the wrong optimization.

**It is not a compute problem.** The personalization — interpolating a name
into a subject line and a body — costs nanoseconds per message. Doing it a
million times is milliseconds of total CPU. Any design that reaches for worker
threads, `cluster`, or multiple processes is optimizing a layer that was never
the constraint.

**It is not a bandwidth problem.** A promotional email is 1–2KB of text.
The whole campaign is ~1–2GB of payload spread over minutes — a fraction of
what a single connection can carry.

**It is an I/O orchestration problem.** One million sends means some very
large number of network operations against a party we don't control, who will
throttle us, occasionally fail, and occasionally reject an address. The
engineering questions that actually matter are:

1. How many network operations do we need? (Fewer is faster.)
2. How many can be in flight at once without getting throttled?
3. What happens when one fails — and how do we avoid re-sending what already
   went out?

Node's single event loop is the right tool for exactly this: it keeps
thousands of I/O operations in flight from one thread. Concurrency here means
*overlapping waits*, not parallel computation.

---

## Approach 1 — The sequential loop (baseline)

```
for each recipient:
    await send(recipient)
```

**Bottleneck: round-trip latency, paid serially.** Every send costs one full
network round trip (~100–300ms), and each waits for the previous. At 150ms
per send: 150ms × 1,000,000 ≈ **42 hours**.

- ✅ Trivially correct; impossible to trip a rate limit; ordering is obvious.
- ❌ Unusable. The network sits idle ~99.9% of the time — we pay for latency
  a million times and never overlap a single wait.

Its value is as the number every other approach is measured against.

## Approach 2 — Bounded concurrency, individual sends

Same per-recipient send, but keep N requests in flight at once behind a
semaphore. At concurrency 100 and 150ms latency: ~660 sends/s ≈ **25 minutes**.

**Bottleneck: the provider's rate limit and connection caps.** Long before you
saturate your own network, the provider starts answering `429 Too Many
Requests`. Note that a concurrency bound is the *wrong tool* for respecting
that limit — it caps work in flight, and the resulting request rate is
concurrency ÷ latency, a number the provider's latency sets, not your
account's quota. Any serious version of this approach needs a rate limiter
as a second, separate control (doc 2, "The two gates").

- ✅ ~100× faster than baseline for ~30 lines of code. Provider-agnostic —
  works over any per-message API or SMTP.
- ❌ 1,000,000 requests is the *maximum possible* request count for this job.
  Every request carries duplicated headers, auth, and connection overhead.
- ❌ Needs real retry/backoff and failure bucketing or it's fragile at scale.

## Approach 3 — Bulk API with server-side templating ★ chosen

Email service providers are built for precisely this shape of work: one
request carries a shared template (`"Hi {{name}}..."`) plus a list of
recipients with their substitution variables. SendGrid accepts up to 1,000
personalizations per request; Mailgun 1,000 recipient-variables; SES's bulk
endpoint 50. The provider performs the fan-out on their infrastructure.

1,000,000 emails collapses from 1,000,000 requests to **~1,000 requests**.
Run those with modest concurrency (20 in flight) and the client-side work is
over in seconds.

**Bottleneck: your account's provisioned sending quota at the ESP.** This is
the honest bottleneck — the one that exists no matter what you build, because
it's the provider metering how fast mail leaves their systems. Every other
approach hits an *artificial* bottleneck (your own request overhead, your own
latency accounting) before reaching this real one.

- ✅ Minimum possible request count; provider handles delivery, retries at the
  SMTP hop, bounce tracking.
- ✅ Per-batch failure semantics are tractable: a batch either succeeded,
  failed transiently (retry it), or contained some permanently-bad addresses
  (log them, move on).
- ❌ Couples the transport layer to a provider's API shape — mitigated by
  putting the provider behind a small interface (see doc 2).
- ❌ Template language lives in the request, so the personalization logic is
  partly the provider's concern.

## Approach 4 — Raw SMTP with pooled connections

Open a pool of SMTP connections, pipeline messages down them, amortize the
handshake. Interesting mostly because it's a trap.

**Bottleneck: IP reputation.** The moment you deliver directly to recipient
mail servers, you are a bulk mailer with an unwarmed IP. Gmail and Outlook
will greylist, tarpit, and then blackhole you. Deliverability — not
throughput — is why ESPs exist; they maintain warmed IP pools, feedback loops
with mailbox providers, and suppression handling. Direct SMTP at 1M scale is
only viable against a mail server you own (i.e., a test sink).

- ✅ No third party; useful against a local Mailpit/MailHog for testing.
- ❌ In production, the fastest possible way to burn a sending domain.

## Approach 5 — Queue + workers (Redis/BullMQ, SQS)

Producer streams the recipient list into a durable queue; a fleet of workers
consumes with rate shaping; failures are re-queued with backoff.

**Bottleneck: same as approach 3** — the ESP quota — plus operational cost:
now there's a Redis to run, monitor, and recover.

- ✅ The right architecture at sustained, multi-campaign, multi-host scale:
  durability, horizontal scaling, per-queue rate shaping, observability.
- ❌ For a single campaign from a single process, the infrastructure buys
  nothing the checkpoint file doesn't (see doc 3) — and the brief said
  *keep it small*.

**The idea worth stealing** from this approach is durability: *a crash at
email #600,000 must not re-send 600,000 duplicates.* Duplicate promotional
email is a worse failure than a slow campaign — it's the difference between
"the campaign took an extra hour" and "600,000 customers got spammed twice
and some of them unsubscribed." Approach 3 plus an append-only checkpoint
file captures this guarantee with zero infrastructure.

---

## Decision matrix

| # | Approach | Requests for 1M | Wall-clock (est.) | Real bottleneck | Verdict |
|---|----------|----------------:|------------------:|-----------------|---------|
| 1 | Sequential loop | 1,000,000 | ~42 h | Serial round-trip latency | Baseline only |
| 2 | Bounded concurrency, individual | 1,000,000 | ~25 min | Provider rate limits (429s) | Good; max request count |
| 3 | **Bulk API + batching** | **~1,000** | **seconds–minutes** | **Provisioned ESP quota** | **★ Chosen** |
| 4 | Raw SMTP, pooled | ~1,000,000 msgs | n/a | IP reputation | A trap outside test rigs |
| 5 | Queue + workers | ~1,000 | seconds–minutes | ESP quota + ops burden | Right at bigger scale |

**Chosen: approach 3, hardened with approach 5's durability idea.** Streaming
input, batches of 1,000, twenty batches in flight, exponential backoff with
jitter on transient failures, and an fsync'd append-only checkpoint so a
restart resumes instead of re-sending. The next document walks through how
each piece is built.
