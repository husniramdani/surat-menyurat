# 6 — Security & Compliance Review

A pass over the whole project as a security engineer would read it: where
credentials live, where PII lands, what gets logged, and what the law
requires of bulk promotional email. Findings are separated into **fixed in
this pass**, **would fail an audit if shipped as-is** (real work, out of
scope for a take-home, but named), and **correctly scoped out — stated so
nobody mistakes silence for ignorance**.

## Fixed in this pass

**Status server bound to all interfaces.** `listen(port)` binds `0.0.0.0` —
an unauthenticated HTTP endpoint broadcasting campaign progress to the whole
network segment. No PII crosses it (aggregate counters only), but
operational data about a marketing campaign is not a LAN broadcast. Now
bound to `127.0.0.1`.

**Provider error bodies echoed unbounded into logs.** The non-retryable-4xx
path threw `await res.text()` verbatim — ESP error bodies routinely echo the
offending request, which contains recipient emails and names, and that
string lands in terminal output and anything capturing it. Now truncated to
200 chars.

**No unsubscribe mechanism in the message.** The template had neither an
unsubscribe link nor a postal address — each independently a CAN-SPAM
violation, and one-click unsubscribe (`List-Unsubscribe` /
`List-Unsubscribe-Post` headers) has been mandatory for bulk senders to
Gmail/Yahoo since 2024. The template now carries `{{unsubscribe_url}}`
(injected by the ESP's subscription tracking as a per-recipient *signed
token* — never the raw address in a URL, which would put PII in URL logs
everywhere) and a postal address line; the headers are the ESP
integration's job and are noted in the code comment.

**Synthetic-data artifacts kept out of version control.** `.gitignore`
covers `recipients.csv`, `sweep.csv`, checkpoints, and `rejected.log` — the
files that would contain real PII in production use.

## Would fail an audit if shipped as-is (named, not built)

**No suppression-list check before send.** The pipeline sends to every row
in the input. Production must filter against unsubscribes, prior hard
bounces, and complaint feedback *before* batching — sending to a suppressed
address is a legal violation per message (CAN-SPAM: up to five-figure
penalties per email), not a deliverability nit. Already listed as
production item #1 in doc 4; it belongs in any audit response as the top
gap. Natural home: a filter stage in the recipient stream.

**No consent record.** Nothing in the system knows *why* it is allowed to
email these people. GDPR/PECR require provable opt-in consent for marketing
email in the EU/UK; the list is assumed lawful. An audit asks "show me the
consent record for row 412,007" — this system cannot answer, and the answer
belongs in the list-management system upstream, with the campaign engine
recording which consent snapshot it ran against.

**No retention story for the PII the run creates.** `rejected.log` holds
plaintext emails+names and appends across campaigns indefinitely (append is
deliberate — resume must not clobber run 1's rejects — but nothing ever
expires it). The input CSV itself is a 40MB PII file with no lifecycle.
GDPR data-minimization wants: encrypt at rest or restrict to a controlled
volume, delete or re-derive after the campaign closes, and document the
retention window. Note the checkpoint file is *deliberately clean* — bare
batch indices, zero PII — so the crash-recovery artifact can be retained
freely; that separation is a design feature worth keeping.

**Secrets via bare env var.** `ESP_API_KEY` in the environment is fine for
a demo and common in production, but an audit will ask for: a secrets
manager (not shell history / CI logs), rotation, and least-privilege API
keys (SendGrid supports send-only scoped keys). Child processes inherit the
environment — the bench harness spawns one — so a compromised dependency in
any child sees the key.

## Correctly scoped out — but stated

- **Sender authentication (SPF/DKIM/DMARC)** — domain-level configuration
  at the ESP, prerequisite for deliverability; no code in this repo can or
  should do it.
- **Data-processor agreement** — shipping 1M names+emails to an ESP is a
  PII disclosure to a processor; GDPR requires a DPA with that provider.
  Contractual, not code.
- **Checkpoint tamper-resistance** — the checkpoint trusts its own file; an
  attacker with disk write access could force re-sends (deleting lines) or
  suppress sends (adding them). Disk-level compromise defeats every other
  control here too, so integrity-signing the checkpoint buys little; noted
  for completeness.
- **Bench harness disables TLS verification** (`bench-tls.ts` sets
  `NODE_TLS_REJECT_UNAUTHORIZED=0`, process-wide) — acceptable only because
  the script talks exclusively to a hardcoded `127.0.0.1` endpoint with an
  ephemeral self-signed cert and makes no other network calls. Never copy
  that line into anything that touches a real network.
- **The status page carries no PII by construction** — counters, rates, and
  an ETA; nothing recipient-level ever crosses the SSE stream. Kept that
  way on purpose; loopback-only binding is defense in depth on top.
