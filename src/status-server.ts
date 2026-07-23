import * as http from "node:http";
import { Stats } from "./types.js";

/**
 * Tiny live-status page. One HTTP server, two routes:
 *   GET /        → self-contained HTML (no build step, no framework)
 *   GET /events  → Server-Sent Events stream of the pipeline's Stats
 *
 * SSE over WebSockets because the data flows one way and SSE is ~20 lines
 * with zero dependencies. Updates are throttled by the caller (main.ts)
 * so a 1M-send run doesn't emit a million events.
 */
export class StatusServer {
  private clients = new Set<http.ServerResponse>();
  private server: http.Server;
  private latest: Stats | null = null;

  constructor(private readonly port: number) {
    this.server = http.createServer((req, res) => {
      if (req.url === "/events") {
        res.writeHead(200, {
          "content-type": "text/event-stream",
          "cache-control": "no-cache",
          connection: "keep-alive",
        });
        this.clients.add(res);
        if (this.latest) res.write(`data: ${JSON.stringify(this.latest)}\n\n`);
        req.on("close", () => this.clients.delete(res));
      } else {
        res.writeHead(200, { "content-type": "text/html; charset=utf-8" });
        res.end(PAGE);
      }
    });
  }

  start(): Promise<void> {
    // Loopback only. The page carries no PII, but an unauthenticated
    // progress endpoint for a marketing campaign is not something to
    // broadcast on every interface — which is what listen(port) alone does.
    return new Promise((resolve) =>
      this.server.listen(this.port, "127.0.0.1", resolve as () => void),
    );
  }

  push(stats: Stats): void {
    this.latest = stats;
    const frame = `data: ${JSON.stringify(stats)}\n\n`;
    for (const c of this.clients) c.write(frame);
  }

  stop(): void {
    for (const c of this.clients) c.end();
    this.server.close();
  }
}

/**
 * The page follows the campaign-sender visual-docs design system
 * (warm paper neutrals, stat tiles, tabular numerals, status glyphs,
 * light/dark via prefers-color-scheme). Tokens are inlined because the
 * page must stay a single self-contained string — no build step.
 */
const PAGE = /* html */ `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Campaign status</title>
<style>
  /* tokens — campaign-sender visual docs design system */
  :root {
    color-scheme: light;
    --paper: #f9f9f7; --surface: #fcfcfb;
    --ink: #0b0b0b; --ink-2: #52514e; --muted: #898781;
    --grid: #e1e0d9; --baseline: #c3c2b7; --border: rgba(11,11,11,0.10);
    --series-1: #2a78d6; --series-1-wash: rgba(42,120,214,0.10);
    --good: #0ca30c; --good-text: #006300; --warning: #fab219; --critical: #d03b3b;
    --font-sans: system-ui, -apple-system, "Segoe UI", sans-serif;
    --font-mono: ui-monospace, SFMono-Regular, Menlo, monospace;
    --ease-out: cubic-bezier(0.23, 1, 0.32, 1);
  }
  @media (prefers-color-scheme: dark) {
    :root {
      color-scheme: dark;
      --paper: #0d0d0d; --surface: #1a1a19;
      --ink: #ffffff; --ink-2: #c3c2b7; --muted: #898781;
      --grid: #2c2c2a; --baseline: #383835; --border: rgba(255,255,255,0.10);
      --series-1: #3987e5; --series-1-wash: rgba(57,135,229,0.14);
      --good-text: #0ca30c;
    }
  }

  * { box-sizing: border-box; }
  body { margin: 0; background: var(--paper); color: var(--ink);
         font: 15px/1.6 var(--font-sans); }
  main { max-width: 880px; margin: 0 auto; padding: 56px 24px 96px; }
  code { font-family: var(--font-mono); font-size: 0.92em; }

  header, section, footer { opacity: 0; transform: translateY(8px);
    animation: enter 300ms var(--ease-out) forwards; }
  section:nth-of-type(1) { animation-delay: 60ms; }
  section:nth-of-type(2) { animation-delay: 120ms; }
  section:nth-of-type(3) { animation-delay: 180ms; }
  footer { animation-delay: 240ms; }
  @keyframes enter { to { opacity: 1; transform: translateY(0); } }
  @media (prefers-reduced-motion: reduce) {
    header, section, footer { animation: none; opacity: 1; transform: none; }
  }

  .crumb { font-size: 13px; color: var(--muted); margin-bottom: 14px;
           font-family: var(--font-mono); }
  h1 { font-size: 26px; font-weight: 650; letter-spacing: -0.01em; margin: 0 0 4px; }
  .note { margin: 0; color: var(--ink-2); max-width: 64ch; }

  /* progress */
  .progress { margin-top: 24px; }
  .bar { height: 10px; background: var(--grid); border-radius: 4px; overflow: hidden; }
  .fill { height: 100%; width: 0%; background: var(--series-1); border-radius: 4px;
          transition: width 300ms var(--ease-out); }
  .fill.is-done { background: var(--good); }
  .pct { margin-top: 6px; font-size: 13px; color: var(--muted);
         font-variant-numeric: tabular-nums; text-align: right; }
  .pct .done { color: var(--good-text); font-weight: 600; }

  /* headline tiles */
  .tiles { display: grid; grid-template-columns: repeat(auto-fit, minmax(180px, 1fr));
           gap: 12px; margin-top: 24px; }
  .tile { background: var(--surface); border: 1px solid var(--border);
          border-radius: 12px; padding: 18px 20px 16px; }
  .tile .label { font-size: 13px; color: var(--ink-2); }
  .tile .value { font-size: 30px; font-weight: 600; letter-spacing: -0.01em;
                 font-variant-numeric: tabular-nums; color: var(--ink);
                 margin-top: 2px; line-height: 1.1; }
  .tile .sub { font-size: 12.5px; color: var(--muted); margin-top: 2px; }

  /* detail card */
  .card { background: var(--surface); border: 1px solid var(--border);
          border-radius: 12px; padding: 8px 24px; margin-top: 24px; }
  .row { display: flex; justify-content: space-between; align-items: baseline;
         gap: 18px; padding: 11px 0; }
  .row + .row { border-top: 1px solid var(--grid); }
  .row .k { color: var(--ink-2); }
  .row .k .glyph { display: inline-block; width: 1.2em; }
  .glyph.good { color: var(--good-text); }
  .glyph.warn { color: var(--warning); }
  .glyph.bad  { color: var(--critical); }
  .row .hint { font-size: 12.5px; color: var(--muted); }
  .row .v { font-variant-numeric: tabular-nums; font-weight: 500; color: var(--ink);
            white-space: nowrap; }

  footer { margin-top: 56px; font-size: 13px; color: var(--muted); }
</style>
</head>
<body>
<main>
  <header>
    <div class="crumb">campaign-sender · live status</div>
    <h1>Campaign status</h1>
    <p class="note">One streaming pass over the recipient file — counters arrive from the
      pipeline over server-sent events.</p>
  </header>

  <section class="progress">
    <div class="bar"><div class="fill" id="fill"></div></div>
    <div class="pct" id="pct">waiting for pipeline…</div>
  </section>

  <section class="tiles" aria-label="Headline metrics">
    <div class="tile">
      <div class="label">Sent</div>
      <div class="value" id="sent">0</div>
      <div class="sub" id="sentSub">–</div>
    </div>
    <div class="tile">
      <div class="label">Throughput</div>
      <div class="value" id="rate">–</div>
      <div class="sub">emails/s · excludes checkpoint skips</div>
    </div>
    <div class="tile">
      <div class="label">ETA</div>
      <div class="value" id="eta">–</div>
      <div class="sub" id="etaSub">–</div>
    </div>
  </section>

  <section>
    <div class="card">
      <div class="row">
        <span class="k"><span class="glyph bad">✕</span>Rejected (permanent)
          <span class="hint">— bad address · never retried</span></span>
        <span class="v" id="rejected">0</span>
      </div>
      <div class="row">
        <span class="k"><span class="glyph warn">↻</span>Batch retries
          <span class="hint">— transient · whole batch re-sent</span></span>
        <span class="v" id="retries">0</span>
      </div>
      <div class="row">
        <span class="k"><span class="glyph warn">↻</span>Rate limited (429)
          <span class="hint">— each one a wasted round trip</span></span>
        <span class="v" id="ratelimited">0</span>
      </div>
      <div class="row">
        <span class="k"><span class="glyph good">✓</span>Batches done / skipped
          <span class="hint">— skips resumed from <code>campaign.checkpoint</code></span></span>
        <span class="v" id="batches">0 / 0</span>
      </div>
      <div class="row">
        <span class="k"><span class="glyph"></span>Checkpoint-skipped recipients
          <span class="hint">— counted sent, not re-sent this run</span></span>
        <span class="v" id="skipped">0</span>
      </div>
      <div class="row">
        <span class="k"><span class="glyph"></span>In flight</span>
        <span class="v" id="inflight">0</span>
      </div>
    </div>
  </section>

  <footer>campaign-sender · rejects land in <code>rejected.log</code> · progress survives in <code>campaign.checkpoint</code></footer>
</main>
<script>
  var $ = function (id) { return document.getElementById(id); };
  var fmt = function (n) { return n.toLocaleString("en-US"); };
  var fmtEta = function (sec) {
    if (sec < 90) return Math.round(sec) + "s";
    return Math.floor(sec / 60) + "m " + Math.round(sec % 60) + "s";
  };
  new EventSource("/events").onmessage = function (ev) {
    var s = JSON.parse(ev.data);
    var processed = s.sent + s.rejected;
    var total = s.totalRecipients;
    var elapsed = ((s.finishedAt != null ? s.finishedAt : Date.now()) - s.startedAt) / 1000;
    // Exclude checkpoint-skipped recipients: skips are lookups, not sends.
    var rate = elapsed > 0 ? (processed - (s.skippedRecipients || 0)) / elapsed : 0;
    $("sent").textContent = fmt(s.sent);
    $("sentSub").textContent = total > 0 ? "of " + fmt(total) + " recipients" : "input still streaming";
    $("rejected").textContent = fmt(s.rejected);
    $("retries").textContent = fmt(s.retries);
    $("ratelimited").textContent = fmt(s.rateLimited || 0);
    $("batches").textContent = fmt(s.batchesCompleted) + " / " + fmt(s.batchesSkipped);
    $("skipped").textContent = fmt(s.skippedRecipients || 0);
    $("inflight").textContent = s.inFlight;
    $("rate").textContent = fmt(Math.round(rate));
    $("etaSub").textContent = "elapsed " + elapsed.toFixed(1) + "s";
    if (total > 0) {
      var pct = Math.min(100, (processed / total) * 100);
      $("fill").style.width = pct + "%";
      if (s.finishedAt != null) {
        $("fill").className = "fill is-done";
        $("pct").innerHTML = '<span class="done">✓ complete</span> — ' +
          fmt(processed) + " processed in " + elapsed.toFixed(1) + "s";
        $("eta").textContent = "done";
      } else {
        $("pct").textContent = pct.toFixed(1) + "% of " + fmt(total);
        $("eta").textContent = rate > 0 ? fmtEta((total - processed) / rate) : "–";
      }
    }
  };
</script>
</body>
</html>`;
