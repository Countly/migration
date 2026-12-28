/**
 * Countly-branded operator console for the ledger engine.
 *
 * Three tabs:
 *  - Overview: live state (counters, chunk map, failed chunks, DLQ, coercions)
 *    plus one-click actions with receipts.
 *  - Guide: the migration runbook as a guided checklist — automated phases
 *    report their own status (preflight, index, dry run, progress, sign-off
 *    gates); manual phases are persistent checkboxes (localStorage) so a
 *    self-hosted customer can walk the whole cutover themselves.
 *  - Help: the incident-response scenarios from docs/RUNBOOK.md, each with
 *    the relevant action inline.
 *
 * Data source: the chunk ledger + DLQ (MongoDB) + in-process engine stats.
 * No Redis. Brand tokens sampled from countly.com.
 */

import type { FastifyInstance } from 'fastify';
import type { ChunkOrchestrator } from '../runtime/chunk-orchestrator.ts';
import type { LedgerStore } from '../state/ledger-store.ts';
import type { DlqStore } from '../state/dlq-store.ts';
import type { Config } from '../config/schema.ts';

export interface LedgerVizDeps {
  orchestrator: ChunkOrchestrator;
  ledger: LedgerStore;
  dlq: DlqStore;
  config: Config;
}

export function registerLedgerVizRoutes(app: FastifyInstance, deps: LedgerVizDeps): void {
  const runId = () => deps.config.ledger.dryRun ? `${deps.config.ledger.runId}-dry` : deps.config.ledger.runId;

  app.get('/api/chunks', async () => {
    // Summary is O(collections); full chunk details only while they're small
    // enough to render (a 10TB run can have tens of thousands of chunks).
    const summary = await deps.ledger.summarize(runId());
    const estTotal = await deps.ledger.sumEstimates(runId()).catch(() => null);
    const truncated = summary.total > 2_000;
    if (!truncated) {
      const chunks = await deps.ledger.listAll(runId());
      return { runId: runId(), summary, chunks, truncated, estTotal };
    }
    // Row-aligned window over the claim-order tape: the map's cursor stays
    // visually anchored and the view slides LINE BY LINE (field feedback:
    // cells vanishing one by one made the map unreadable).
    const COLS = 48, ROWS_BEFORE = 3, ROWS_TOTAL = 12;
    const frontier = await deps.ledger.findFrontier(runId());
    let start = 0;
    if (frontier) {
      const pos = await deps.ledger.countTapeBefore(runId(), frontier as { collection: string; idx: number });
      start = Math.max(0, (Math.floor(pos / COLS) - ROWS_BEFORE) * COLS);
    } else {
      start = Math.max(0, (Math.ceil(summary.total / COLS) - ROWS_TOTAL) * COLS); // all done: show the tail
    }
    const chunks = await deps.ledger.tapeSlice(runId(), start, COLS * ROWS_TOTAL);
    const failedChunks = await deps.ledger.listFailed(runId());
    return {
      runId: runId(), summary, chunks, truncated, estTotal,
      tape: { start, cols: COLS, total: summary.total, frontierId: frontier?._id ?? null },
      failedChunks,
    };
  });

  // Counts + grouped errors are aggregations — cheap at thousands, real
  // work at a hundred million. Cache 15s so the 2s poll stays harmless.
  let dlqAggCache: { at: number; byStatus: Record<string, number>; topErrors: unknown[]; storage: { dlqBytes: number; dlqDocs: number; diskFreePct: number | null } | null } | null = null;
  app.get<{ Querystring: { offset?: string } }>('/api/dlq', async (req) => {
    const offset = Math.max(0, parseInt(req.query.offset ?? '0', 10) || 0);
    const pending = await deps.dlq.listPending(runId(), 8, offset);
    if (!dlqAggCache || Date.now() - dlqAggCache.at > 15_000) {
      dlqAggCache = {
        at: Date.now(),
        byStatus: await deps.dlq.countByStatus(runId()),
        topErrors: await deps.dlq.topErrors(runId(), 8),
        storage: await deps.dlq.storageStats().catch(() => null),
      };
    }
    return {
      byStatus: dlqAggCache.byStatus,
      topErrors: dlqAggCache.topErrors,
      storage: dlqAggCache.storage,
      // Where fixes go: Replay re-transforms raw_doc FROM THIS COLLECTION —
      // never from the source. The source stays the untouched record.
      fixLocation: { db: deps.config.state.manifestDb, collection: 'mig_dlq_docs' },
      sourceDb: deps.config.source.db,
      offset,
      samples: pending.map((p) => ({
        dlq_id: p._id,
        source_id: p.source_id,
        collection: p.collection,
        reason: p.reason,
        error: p.error,
        raw_doc: JSON.stringify(p.raw_doc).slice(0, 2_000),
      })),
    };
  });

  app.get('/api/preflight', async () => deps.orchestrator.preflight());

  // Verify runs as a background task: a 10TB run recounts tens of thousands
  // of windows — minutes of work that must not sit inside one HTTP request.
  const verifyState: { status: string; result: Record<string, unknown> | null; error: string | null } =
    { status: 'not_run', result: null, error: null };
  app.post('/control/verify', async () => {
    if (verifyState.status === 'running') return { started: false, reason: 'already running' };
    verifyState.status = 'running'; verifyState.result = null; verifyState.error = null;
    void deps.orchestrator.verifyMigration()
      .then((r) => { verifyState.result = r; verifyState.status = 'completed'; })
      .catch((e) => { verifyState.error = (e as Error).message; verifyState.status = 'failed'; });
    return { started: true };
  });
  app.get('/api/verify', async () => ({
    status: verifyState.status,
    progress: deps.orchestrator.verifyProgress,
    result: verifyState.result,
    error: verifyState.error,
  }));

  // The console IS the product's front door — serve it at the root.
  // /viz stays as an alias (docs, bookmarks, muscle memory).
  app.get('/', async (_req, reply) => {
    reply.type('text/html').send(PAGE);
  });
  app.get('/viz', async (_req, reply) => {
    reply.type('text/html').send(PAGE);
  });
}

const PAGE = `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Countly Data Migration</title>
<link rel="preconnect" href="https://fonts.googleapis.com">
<link href="https://fonts.googleapis.com/css2?family=Plus+Jakarta+Sans:wght@500;700;800&family=Inter:wght@400;500;600&display=swap" rel="stylesheet">
<style>
  :root {
    --green: #21B566; --green-soft: #E4F6EC; --ink: #24292E; --ink-2: #5D6C7B;
    --muted: #81868D; --line: #DDDFE5; --bg: #F4F7F8; --card: #FFFFFF;
    --amber: #FAA262; --red: #FD8B89; --blue: #3898EC;
  }
  * { box-sizing: border-box; }
  body { margin: 0; background: var(--bg); color: var(--ink);
    font-family: Inter, -apple-system, Arial, sans-serif; font-size: 14px; line-height: 1.5; }
  h1, h2, .stat b { font-family: 'Plus Jakarta Sans', Inter, Arial, sans-serif; }
  td.err, .coll-head .name { overflow-wrap: anywhere; word-break: break-word; }
  td.err { max-width: 460px; }
  header { background: var(--card); border-bottom: 1px solid var(--line);
    padding: 14px 28px; display: flex; align-items: center; gap: 14px; flex-wrap: wrap; }
  .logo { display: flex; align-items: center; gap: 9px; font-family: 'Plus Jakarta Sans'; font-weight: 800; font-size: 20px; letter-spacing: -0.02em; }
  .logo .mark { width: 22px; height: 22px; border-radius: 6px; background: var(--green); position: relative; }
  .logo .mark::after { content: ''; position: absolute; inset: 6px; border-radius: 3px; background: #fff; }
  .divider { width: 1px; height: 22px; background: var(--line); }
  .subtitle { color: var(--ink-2); font-weight: 500; }
  .badges { margin-left: auto; display: flex; gap: 8px; }
  .badge { font-size: 11px; font-weight: 600; letter-spacing: 0.04em; text-transform: uppercase;
    padding: 4px 10px; border-radius: 999px; background: var(--green-soft); color: #157A45; }
  .badge.warn { background: #FDEEDD; color: #A05A16; }
  .badge.grey { background: var(--bg); color: var(--ink-2); border: 1px solid var(--line); }
  nav.tabs { background: var(--card); border-bottom: 1px solid var(--line); padding: 0 28px; display: flex; gap: 4px; }
  .tab { padding: 11px 18px; font-size: 13.5px; font-weight: 600; color: var(--ink-2); cursor: pointer;
    border: none; background: none; border-bottom: 2px solid transparent; font-family: Inter; }
  .tab.active { color: var(--green); border-bottom-color: var(--green); }
  main { max-width: 1080px; margin: 0 auto; padding: 24px 28px 60px; }
  .pane { display: none; } .pane.active { display: block; }
  .stats { display: grid; grid-template-columns: repeat(auto-fit, minmax(150px, 1fr)); gap: 12px; margin-bottom: 20px; }
  .stat { background: var(--card); border: 1px solid var(--line); border-radius: 10px; padding: 14px 16px; }
  .stat small { display: block; color: var(--muted); font-size: 11px; font-weight: 600; letter-spacing: 0.05em; text-transform: uppercase; margin-bottom: 4px; }
  .stat b { font-size: 22px; font-weight: 700; font-variant-numeric: tabular-nums; }
  .stat b.green { color: var(--green); }
  .card { background: var(--card); border: 1px solid var(--line); border-radius: 10px; padding: 18px 20px; margin-bottom: 16px; }
  .card h2 { margin: 0 0 12px; font-size: 15px; font-weight: 700; }
  .hint { color: var(--muted); font-weight: 400; font-size: 12px; }
  .collection { margin-bottom: 14px; } .collection:last-child { margin-bottom: 0; }
  .coll-head { display: flex; justify-content: space-between; font-size: 13px; margin-bottom: 6px; }
  .coll-head .name { font-weight: 600; font-family: ui-monospace, Menlo, monospace; font-size: 12px; }
  .coll-head .pct { color: var(--ink-2); font-variant-numeric: tabular-nums; }
  .bar { height: 8px; background: var(--bg); border-radius: 999px; overflow: hidden; display: flex; }
  .bar i { display: block; height: 100%; }
  .bar .done { background: var(--green); } .bar .active { background: var(--blue); animation: pulse 1.2s ease-in-out infinite; }
  .bar .failed { background: var(--red); }
  @keyframes pulse { 50% { opacity: 0.55; } }
  .grid { display: flex; flex-wrap: wrap; gap: 4px; }
  .grid.tape { display: grid; grid-template-columns: repeat(48, 12px); gap: 3px; justify-content: start; }
  .grid.tape .cell { width: 12px; height: 12px; border-radius: 3px; }
  .cell.frontier { outline: 2px solid var(--ink); outline-offset: 1px; }
  .cell.spacer { background: transparent; }
  .cell { width: 16px; height: 16px; border-radius: 4px; background: var(--line); cursor: default; }
  .cell.done { background: var(--green); }
  .cell.in_progress { background: var(--blue); animation: pulse 1.2s ease-in-out infinite; }
  .cell.written, .cell.attaching { background: var(--amber); }
  .cell.failed { background: var(--red); }
  .cell.superseded { background: repeating-linear-gradient(45deg, var(--line), var(--line) 3px, transparent 3px, transparent 6px); }
  .legend { display: flex; gap: 16px; margin-top: 12px; color: var(--ink-2); font-size: 12px; flex-wrap: wrap; }
  .legend span { display: inline-flex; align-items: center; gap: 6px; }
  .legend i { width: 10px; height: 10px; border-radius: 3px; display: inline-block; }
  table { width: 100%; border-collapse: collapse; font-size: 13px; }
  th { text-align: left; color: var(--muted); font-size: 11px; text-transform: uppercase; letter-spacing: 0.05em; padding: 6px 12px 6px 0; border-bottom: 1px solid var(--line); }
  td { padding: 8px 12px 8px 0; border-bottom: 1px solid var(--bg); font-variant-numeric: tabular-nums; vertical-align: top; }
  td.err { color: #C0392B; font-family: ui-monospace, Menlo, monospace; font-size: 12px; word-break: break-word; }
  .empty { color: var(--muted); padding: 8px 0; }
  .controls { display: flex; gap: 10px; flex-wrap: wrap; margin-bottom: 20px; }
  .btn { font-family: Inter; font-size: 13px; font-weight: 600; cursor: pointer;
    padding: 8px 16px; border-radius: 8px; border: 1px solid var(--line);
    background: var(--card); color: var(--ink); transition: all 0.15s; }
  .btn:hover { border-color: var(--green); color: var(--green); }
  .btn.primary { background: var(--green); border-color: var(--green); color: #fff; }
  .btn.primary:hover { opacity: 0.9; color: #fff; }
  .btn.armed { background: #C0392B; border-color: #C0392B; color: #fff; }
  .btn:disabled { opacity: 0.45; cursor: default; }
  .btn-note { color: var(--muted); font-size: 12px; align-self: center; }
  .pill { display: inline-block; font-size: 11px; font-weight: 600; padding: 2px 8px; border-radius: 999px; margin-right: 6px; }
  .pill.pending { background: #FDEEDD; color: #A05A16; }
  .pill.resolved { background: var(--green-soft); color: #157A45; }
  .pill.waived { background: var(--bg); color: var(--ink-2); border: 1px solid var(--line); }
  details.dlq-sample { margin: 6px 0; font-size: 12px; }
  details.dlq-sample summary { cursor: pointer; font-family: ui-monospace, Menlo, monospace; color: var(--ink-2); }
  details.dlq-sample pre { background: var(--bg); border: 1px solid var(--line); border-radius: 6px; padding: 10px; overflow-x: auto; font-size: 11px; max-height: 200px; }
  #toast { position: fixed; bottom: 20px; right: 20px; background: var(--ink); color: #fff;
    padding: 10px 18px; border-radius: 8px; font-size: 13px; opacity: 0; transition: opacity 0.3s; pointer-events: none; max-width: 480px; z-index: 10; }
  #toast.show { opacity: 1; }
  .check { display: flex; gap: 10px; padding: 8px 0; border-bottom: 1px solid var(--bg); font-size: 13px; align-items: baseline; }
  .check:last-child { border-bottom: none; }
  .check .ic { width: 18px; flex-shrink: 0; text-align: center; }
  .check .lbl { font-weight: 600; min-width: 240px; }
  .check .det { color: var(--ink-2); }
  .phase { border: 1px solid var(--line); border-radius: 10px; margin-bottom: 12px; background: var(--card); }
  .phase summary { cursor: pointer; padding: 14px 18px; font-weight: 700; font-size: 14px;
    font-family: 'Plus Jakarta Sans'; display: flex; align-items: center; gap: 10px; list-style: none; }
  .phase summary::-webkit-details-marker { display: none; }
  .phase .num { width: 24px; height: 24px; border-radius: 50%; background: var(--bg); color: var(--ink-2);
    font-size: 12px; display: inline-flex; align-items: center; justify-content: center; font-family: ui-monospace, Menlo, monospace; flex-shrink: 0; }
  .phase.done-phase .num { background: var(--green); color: #fff; }
  .phase .ph-status { margin-left: auto; font-size: 11px; font-weight: 600; color: var(--muted); text-transform: uppercase; letter-spacing: 0.04em; }
  .phase .body { padding: 0 18px 16px 52px; color: var(--ink-2); font-size: 13px; }
  .phase .body p { margin: 6px 0; }
  .phase label.step { display: flex; gap: 8px; align-items: baseline; padding: 5px 0; cursor: pointer; color: var(--ink); }
  .phase label.step input { accent-color: var(--green); }
  .scenario { border: 1px solid var(--line); border-radius: 10px; margin-bottom: 12px; background: var(--card); }
  .scenario summary { cursor: pointer; padding: 13px 18px; font-weight: 600; font-size: 13.5px; list-style: none; }
  .scenario summary::-webkit-details-marker { display: none; }
  .scenario .body { padding: 0 18px 16px; font-size: 13px; color: var(--ink-2); }
  .scenario .body b { color: var(--ink); }
  .scenario .act { margin-top: 8px; display: inline-flex; gap: 8px; }
  footer { color: var(--muted); font-size: 12px; text-align: center; margin-top: 24px; }
  code { background: var(--bg); border: 1px solid var(--line); border-radius: 4px; padding: 1px 5px; font-size: 12px; }
</style>
</head>
<body>
<header>
  <div class="logo"><span class="mark"></span>countly</div>
  <div class="divider"></div>
  <div class="subtitle">Data Migration</div>
  <div class="badges">
    <span class="badge grey" id="b-engine">ledger engine · no redis</span>
    <span class="badge" id="b-dedup" style="display:none">dedup verified</span>
    <span class="badge grey" id="b-bound" style="display:none"></span>
    <span class="badge grey" id="b-status">starting…</span>
  </div>
  <div id="fatal-banner" style="display:none;margin:10px 0 0;padding:12px 16px;border:1px solid #E57373;border-radius:8px;background:#FDECEA;color:#B71C1C;font-size:13px;line-height:1.5">
    <strong>Engine stopped:</strong> <span id="fatal-msg"></span><br>
    Fix the configuration (env vars) and restart the service — progress state in MongoDB is untouched and the run resumes where it left off.
  </div>
</header>
<nav class="tabs">
  <button class="tab active" data-pane="overview" onclick="showTab('overview')">Overview</button>
  <button class="tab" data-pane="guide" onclick="showTab('guide')">Migration Guide</button>
  <button class="tab" data-pane="help" onclick="showTab('help')">Help &amp; Recovery</button>
</nav>
<main>

<!-- ══════════════════ OVERVIEW ══════════════════ -->
<div class="pane active" id="pane-overview">
  <div class="stats">
    <div class="stat"><small>Docs migrated</small><b class="green" id="s-rows">–</b></div>
    <div class="stat"><small>Docs / second</small><b id="s-dps">–</b></div>
    <div class="stat"><small>Chunks done</small><b id="s-chunks">–</b></div>
    <div class="stat"><small>Skipped</small><b id="s-skipped">–</b></div>
    <div class="stat"><small>Failed chunks</small><b id="s-failed">–</b></div>
    <div class="stat"><small>ETA</small><b id="s-eta">–</b></div>
  </div>
  <div id="index-progress" style="display:none;margin:-8px 0 12px 2px">
    <div id="index-progress-title" style="font-weight:600;margin-bottom:4px"></div>
    <div style="height:10px;border-radius:6px;background:var(--line);overflow:hidden">
      <div id="index-progress-fill" style="height:100%;width:0%;background:var(--blue);transition:width .6s"></div>
    </div>
    <div id="index-progress-text" class="hint" style="margin-top:3px"></div>
  </div>
  <div id="run-progress" style="display:none;margin:-8px 0 6px 2px">
    <div style="height:10px;border-radius:6px;background:var(--line);overflow:hidden">
      <div id="run-progress-fill" style="height:100%;width:0%;background:var(--green);transition:width .6s"></div>
    </div>
    <div id="run-progress-text" class="hint" style="margin-top:3px"></div>
  </div>
  <div id="run-times" class="hint" style="margin:-4px 0 16px 2px"></div>
  <div style="display:none">
  </div>

  <div class="controls">
    <button class="btn" id="btn-pauseresume" data-action="pause" onclick="togglePause(this)">\u23f8 Pause</button>
    <button class="btn" id="btn-retry" onclick="control('retry-failed', 'Failed chunks queued for redo', this, true)">Retry failed chunks</button>
    <button class="btn" id="btn-replay" onclick="control('replay-dlq', 'DLQ replay started — progress in the DLQ panel below', this)">Replay DLQ</button>
    <div id="pause-hint" style="display:none;margin-top:8px;padding:8px 12px;border-radius:8px;background:#FDEEDD;color:#A05A16;font-weight:600"></div>
    <button class="btn" id="btn-waive" onclick="control('waive-dlq', 'Pending DLQ entries waived', this, true)">Waive pending DLQ</button>
    <span class="btn-note">Destructive actions ask for a second click. Every action shows a receipt.</span>
  </div>

  <div class="card">
    <h2>Final check <span class="hint">— one click answers: is it safe to decommission the old source? (chunks + DLQ + full source recount + checksums + content samples — interpreted for you)</span></h2>
    <div style="margin-bottom:8px">
      <button class="btn primary" id="btn-finalcheck" onclick="startFinalCheck(this)">Run final check</button>
      <label class="hint" style="margin-left:8px;cursor:pointer"><input type="checkbox" id="fc-deep" style="vertical-align:-2px"> deep source recount (slow — the pre-teardown gate; quick mode verifies against the run ledger in minutes)</label>
      <input id="fc-cutover" placeholder="cutover time (optional, e.g. 2026-09-18T18:00Z) — only for tee/mirror runs without a stored bound" style="width:52%;max-width:560px;padding:8px 10px;border:1px solid var(--line);border-radius:8px;font:inherit;font-size:12px;margin-left:8px;margin-top:6px">
    </div>
    <div id="finalcheck-out"><div class="empty">Not run. Run it after the migration completes — it recounts every window against the source, so give it time on big runs; progress shows here. SSH-only: <code>curl -X POST :PORT/control/final-check</code> then <code>curl :PORT/final-check.txt</code></div></div>
  </div>

  <div class="card">
    <h2>Collections</h2>
    <div id="collections"><div class="empty">Waiting for first chunk…</div></div>
  </div>

  <div class="card">
    <h2>Chunk map <span class="hint">(newest data first — chunks are processed right to left)</span></h2>
    <div class="grid" id="grid"></div>
    <div class="legend">
      <span><i style="background:var(--line)"></i> pending</span>
      <span><i style="background:var(--blue)"></i> copying</span>
      <span><i style="background:var(--amber)"></i> verifying / merging</span>
      <span><i style="background:var(--green)"></i> done</span>
      <span><i style="background:var(--red)"></i> failed</span>
      <span><i style="background:repeating-linear-gradient(45deg,var(--line),var(--line) 3px,transparent 3px,transparent 6px)"></i> split (poison hunt)</span>
    </div>
  </div>

  <div class="card">
    <h2>Failed chunks</h2>
    <div id="failed"><div class="empty">None 🎉</div></div>
  </div>

  <div class="card">
    <h2>Tee boundary &amp; sync <span class="hint">(mirror-by-nginx cutovers: detect the cut-off from data, watch both stacks stay in step)</span></h2>
    <div style="margin-bottom:8px"><button class="btn" id="btn-boundary" onclick="detectBoundary(this)">Detect boundary + check sync</button></div>
    <div id="boundary-out"><div class="empty">Not run. Requires the tee to be active; boundary suggestion only valid before migration starts (sync parity works any time).</div></div>
    <p class="hint" style="margin-top:8px">The bound is OPT-IN and only for tee/mirror setups. Without <code>LEDGER_CD_UPPER_BOUND</code> the migration deliberately keeps chasing new old-cluster data (top-up passes) — that is correct when nothing mirrors traffic to ClickHouse. Set the bound ONLY when the same requests are re-ingested on both sides; the detector never applies it automatically.</p>
  </div>

    <div id="mirror-detail" style="font-size:12.5px;color:var(--ink-2)"></div>
  </div>

  <div class="card">
    <h2>Tee-overlap dedupe <span class="hint">(fix a mirrored run that migrated WITHOUT the cd bound: remove the migrated copies of events the new cluster already ingested natively)</span></h2>
    <div style="margin-bottom:8px">
      <input id="dd-from" placeholder="overlap start = tee flip / IP swap (ISO, e.g. 2026-09-18T18:00Z)" style="width:34%;max-width:380px;padding:8px 10px;border:1px solid var(--line);border-radius:8px;font:inherit;font-size:12px">
      <input id="dd-to" placeholder="overlap end = migration completion (ISO)" style="width:28%;max-width:320px;padding:8px 10px;border:1px solid var(--line);border-radius:8px;font:inherit;font-size:12px;margin-left:6px">
      <button class="btn" id="btn-dd-dry" onclick="startDedupe(this, false)">Dry run (count only)</button>
      <button class="btn" id="btn-dd-exec" onclick="startDedupe(this, true)" disabled title="run the dry run over this window first">Delete duplicates</button>
    </div>
    <div id="dedupe-out"><div class="empty">Only for runs that migrated a mirrored setup unbounded. Every hour bucket is checked for count-evidence of native counterparts before anything is deleted — buckets where migrated rows are the ONLY copy are skipped and reported. Old-cluster Mongo must still be up. Start must be AT or AFTER the actual flip: too early deletes real data, too late only leaves a few duplicates.</div></div>
  </div>

  <div class="card">
    <h2>Dead-letter queue <span class="hint">(unmigratable docs, stored with their full raw source — replay after a fix, or waive)</span></h2>
    <div id="dlq-status" style="margin-bottom:6px"></div>
    <div id="dlq-fixloc" style="font-size:12.5px;color:var(--ink-2);margin-bottom:6px"></div>
    <div id="dlq-replay-progress" style="font-size:12.5px;color:var(--ink-2);margin-bottom:10px"></div>
    <div id="dlq-errors"></div>
    <div id="dlq-samples"></div>
  </div>

  <div class="card">
    <h2>Coercions <span class="hint">(values the transform had to alter — the data-quality report)</span></h2>
    <div id="coercions"><div class="empty">None</div></div>
  </div>

  <div class="card">
    <h2>Pods <span class="hint">(scale by starting more instances with the same env + unique POD_ID — they claim chunks via leases; add machines, not processes, once one machine's CPU saturates)</span></h2>
    <div id="pods"><div class="empty">–</div></div>
  </div>
</div>

<!-- ══════════════════ GUIDE ══════════════════ -->
<div class="pane" id="pane-guide">
  <div class="card">
    <h2>Which cutover is this? <span class="hint">— pick once; the settings below are per-scenario, and the wrong bound setting is the one mistake this tool cannot detect afterwards</span></h2>
    <div id="scenario-picker" style="display:flex;gap:8px;flex-wrap:wrap;margin-bottom:10px"></div>
    <div id="scenario-steps"></div>
  </div>

  <div class="card">
    <h2>Preflight checks <span class="hint">— run anytime; read-only</span></h2>
    <button class="btn primary" id="btn-preflight" onclick="runPreflight(this)">Run preflight checks</button>
    <div id="preflight-result" style="margin-top:12px"></div>
  </div>

  <details class="phase" id="phase-1"><summary><span class="num">1</span> Prepare <span class="ph-status" id="ph1-s">manual</span></summary>
    <div class="body">
      <p>Old cluster stays live — nothing changes for users yet.</p>
      <label class="step"><input type="checkbox" data-step="p1-stack"> New stack deployed next to the old one (this service can reach both MongoDB and ClickHouse — see Preflight above)</label>
      <label class="step"><input type="checkbox" data-step="p1-kafka"> Kafka <code>drill-events</code> retention set to cover the migration window (14 days default); replication factor decided and recorded</label>
      <label class="step"><input type="checkbox" data-step="p1-copy"> Stateful data pre-copied: apps &amp; app keys, app_users, event definitions, dashboard users, plugin configs, aggregated data</label>
      <label class="step"><input type="checkbox" data-step="p1-secret"> <span>New stack has the old <code>passwordSecret</code> (<code>COUNTLY_CONFIG__PASSWORDSECRET</code>) — with another value nobody can sign in after the copy</span></label>
      <label class="step"><input type="checkbox" data-step="p1-restart"> New stack restarted after the copy — it upgrades the copied data when it starts</label>
    </div>
  </details>

  <details class="phase" id="phase-2"><summary><span class="num">2</span> Index <span class="ph-status" id="ph2-s">auto</span></summary>
    <div class="body">
      <p>Every <code>drill_events*</code> collection needs the <code>{cd:1,_id:1}</code> index. The migrator builds missing ones itself, but pre-building avoids a long pause at start (~1–3 days for 10&nbsp;TB). No collection consolidation is ever needed.</p>
      <p><button class="btn primary" id="btn-buildidx" onclick="buildIndexes(this)">Build missing indexes</button>
      <span class="hint">— server-side, background; safe to leave running.</span></p>
      <div id="idx-progress"></div>
    </div>
  </details>

  <details class="phase" id="phase-3"><summary><span class="num">3</span> Rehearse (dry run) <span class="ph-status" id="ph3-s">auto</span></summary>
    <div class="body">
      <p>A ≤5% sample goes through the full pipeline with real ClickHouse validation and nothing stored. Review the Overview tab's DLQ and Coercions panels afterwards — that is the data-quality report to sign off before the real run.</p>
      <p><button class="btn primary" id="btn-dryrun" onclick="startDry(this)">Run dry run (sampled)</button>
      <span class="hint" id="dry-status">— available while the main migration is not running.</span></p>
    </div>
  </details>

  <details class="phase" id="phase-4"><summary><span class="num">4</span> Cutover <span class="ph-status" id="ph4-s">manual</span></summary>
    <div class="body">
      <p>The only ingestion pause in the whole flow — minutes, absorbed by SDK offline queues.</p>
      <label class="step"><input type="checkbox" data-step="p4-stop"> Old ingestion stopped, then 30 seconds waited — the old server writes aggregated data in batches</label>
      <label class="step"><input type="checkbox" data-step="p4-delta"> Stateful delta synced (changed app_users via last-seen; aggregated data BEFORE new ingestion writes current-period docs)</label>
      <label class="step"><input type="checkbox" data-step="p4-empty"> <span>A second full copy went into an emptied <code>countly</code> database — otherwise the new stack skips its upgrade (<code>docs/RUNBOOK.md</code>)</span></label>
      <label class="step"><input type="checkbox" data-step="p4-start"> New ingestion enabled — old MongoDB is now frozen (this is what makes every later step safe to redo)</label>
    </div>
  </details>

  <details class="phase" id="phase-5"><summary><span class="num">5</span> Migrate <span class="ph-status" id="ph5-s">–</span></summary>
    <div class="body">
      <p>Start the service (scale with pods — they share work via leases). Newest data first: recent dashboards fill within hours. Watch the Overview tab; the invariant monitor spot-checks continuously. Live progress: <b id="ph5-progress">–</b></p>
    </div>
  </details>

  <div class="card">
    <h2>Configuration <span class="hint">— current values; change via env vars + restart</span></h2>
    <div id="config-knobs"><div class="empty">–</div></div>
  </div>

  <details class="phase" id="phase-6"><summary><span class="num">6</span> Verify &amp; sign off <span class="ph-status" id="ph6-s">gated</span></summary>
    <div class="body">
      <p>Three gates, all must be green:</p>
      <div class="check"><span class="ic" id="g1-ic">…</span><span class="lbl">All chunks done</span><span class="det" id="g1-det">–</span></div>
      <div class="check"><span class="ic" id="g2-ic">…</span><span class="lbl">DLQ pending = 0</span><span class="det" id="g2-det">every unmigrated doc explicitly fixed or waived</span></div>
      <div class="check"><span class="ic" id="g3-ic">…</span><span class="lbl">Full verification passed</span><span class="det" id="g3-det">run it below</span></div>
      <p style="margin-top:10px">
        <button class="btn primary" id="btn-verify" onclick="runVerify(this)">Verify migration</button>
        <button class="btn" id="btn-audit-source" onclick="runAuditSource(this)">Audit vs source</button>
        <button class="btn" id="btn-audit-content" onclick="runAuditContent(this)">Content sample audit</button>
        <span class="hint">— Verify recounts chunks vs their tallies (exact). Audit vs source recounts every window against MongoDB itself (catches a self-consistent under-read). Content audit re-transforms random source docs and compares them field-by-field with their live rows (catches right-count-wrong-content).</span>
      </p>
      <div id="verify-result" style="margin-top:10px"></div>
      <div id="audit-result" style="margin-top:6px;font-size:12.5px;color:var(--ink-2)"></div>
      <p>Then: final report (<a href="/report" target="_blank">/report</a>), sign-off, revert Kafka retention, decommission the old cluster.</p>
    </div>
  </details>
</div>

<!-- ══════════════════ HELP ══════════════════ -->
<div class="pane" id="pane-help">
  <p style="color:var(--ink-2);margin:0 0 16px">Every situation below ends in <b>restart or resume</b> — never restore, never wipe. Live data cannot be touched by a migration failure: history sits in the frozen source, in-flight work sits in disposable staging tables, and the live table only ever receives whole verified chunks.</p>

  <details class="scenario"><summary>🔌 The migrator crashed / a pod died</summary>
    <div class="body"><p><b>What happened:</b> nothing, to your data. In-flight chunks will be redone; a dead pod's lease expires and others reclaim its work.</p>
    <p><b>Do:</b> restart the process (or let your orchestrator do it). There is no manual cleanup step in this flow.</p></div>
  </details>

  <details class="scenario"><summary>📄 Some documents won't migrate (DLQ pending &gt; 0)</summary>
    <div class="body"><p><b>What happened:</b> documents ClickHouse or the transform rejected were isolated automatically and stored in the dead-letter queue <b>with their full raw source</b> — inspect them in the Overview tab.</p>
    <p><b>Do:</b> after a transform fix (or after editing the stored raw docs):</p>
    <span class="act"><button class="btn" onclick="control('replay-dlq','DLQ replay started — progress in the Overview DLQ panel',this)">Replay DLQ</button>
    <button class="btn" onclick="control('waive-dlq','Pending DLQ entries waived',this,true)">Waive pending DLQ</button></span>
    <p>Waiving is the explicit decision that they will not migrate — raw docs are kept as the record.</p>
    <p><b>Always replay here, in the tool</b> — replaying historical documents through Countly's own ingestion would re-stamp their <code>cd</code> to today and duplicate history at the wrong date.</p></div>
  </details>

  <details class="scenario"><summary>⛔ The engine paused itself (circuit breaker)</summary>
    <div class="body"><p><b>What happened:</b> too many documents in one chunk failed — that pattern means a systematic problem, not dirty data. The DLQ already names the error.</p>
    <p><b>Do:</b> read the top error in the Overview tab, fix the cause, then:</p>
    <span class="act"><button class="btn" onclick="control('retry-failed','Failed chunks queued for redo',this,true)">Retry failed chunks</button>
    <button class="btn" onclick="control('resume','Resumed',this)">Resume</button></span></div>
  </details>

  <details class="scenario"><summary>🧨 A chunk keeps failing / keeps crashing the process</summary>
    <div class="body"><p><b>What happened:</b> a poison-pill document. After repeated crashes the chunk is automatically split into smaller pieces — the quarantine converges on a window of minutes around the offending doc(s) while everything else migrates. Split chunks show as hatched cells in the chunk map.</p>
    <p><b>Do:</b> when a tiny chunk ends up failed, inspect the few source documents in its time range (shown in Failed chunks), fix or remove them, then:</p>
    <span class="act"><button class="btn" onclick="control('retry-failed','Failed chunks queued for redo',this,true)">Retry failed chunks</button></span></div>
  </details>

  <details class="scenario"><summary>🔍 Counts look wrong / trust is in question</summary>
    <div class="body"><p><b>What happened:</b> maybe nothing — but never guess. The invariant monitor spot-checks continuously; a violation pauses the engine and flags the chunk.</p>
    <p><b>Do:</b> run the full check — every completed chunk recounted against the live table:</p>
    <span class="act"><button class="btn primary" onclick="showTab('guide'); document.getElementById('phase-6').open = true; runVerify(document.getElementById('btn-verify'))">Verify migration</button></span>
    <p>A flagged chunk is healed with <b>Retry failed chunks</b> (its live window is purged and redone cleanly).</p></div>
  </details>

  <details class="scenario"><summary>🗂️ Migration progress state lost (mig_ranges gone or corrupted)</summary>
    <div class="body"><p><b>What happened:</b> the chunk ledger in MongoDB was dropped, restored from an old backup, or otherwise no longer matches reality. Your data is intact — only the notes about <i>which windows were already copied</i> are gone.</p>
    <p><b>Do:</b> rebuild the ledger from the data itself. The source is frozen, so every chunk window can be recounted in MongoDB and compared against the live ClickHouse rows for the same collection and time window: equal → done, empty → pending, partial → failed (its redo purges the window first). New events ingested since cutover carry newer timestamps than any migrated window, so they are never counted or touched.</p>
    <p>Requires: engine not copying (pause or restart into a lost-ledger state is fine) and no other pods active. Windows that had DLQ'd or skipped documents re-run and re-capture them — that is expected. Afterwards, resume the run: it finishes only what the rebuild marked pending or failed.</p>
    <span class="act"><button class="btn" id="btn-rebuild" onclick="startRebuild(this, false)">Rebuild ledger from data</button>
    <button class="btn" id="btn-rebuild-force" style="display:none" onclick="startRebuild(this, true)">Overwrite existing ledger</button></span>
    <div id="rebuild-progress" style="margin-top:10px;font-size:12.5px;color:var(--ink-2)"></div>
    <div id="rebuild-summary" style="margin-top:8px"></div>
  </details>

  <details class="scenario"><summary>🔥 Live ClickHouse itself must be rebuilt (worst case)</summary>
    <div class="body"><p><b>What happened:</b> catastrophic loss of the target. Your data still exists twice: live events since cutover sit in the Kafka log; history sits in the frozen source MongoDB.</p>
    <p><b>Do:</b> recreate the table → reset ONLY the ClickHouse-sink connector's offsets to earliest (Kafka replays the live window; aggregator groups untouched) → re-run this migrator for history. Zero data loss. See <code>docs/RUNBOOK.md</code>.</p></div>
  </details>
</div>

<footer>State source: chunk ledger (MongoDB) + live engine counters — refreshed every 2s. No Redis involved.</footer>
<div id="toast"></div>

<script>
const fmt = (n) => n == null ? '–' : Number(n).toLocaleString('en-US', { maximumFractionDigits: 0 });
const esc = (x) => String(x).replace(/[&<>"]/g, (c) => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;'}[c]));

function showTab(name) {
  document.querySelectorAll('.tab').forEach(t => t.classList.toggle('active', t.dataset.pane === name));
  document.querySelectorAll('.pane').forEach(p => p.classList.toggle('active', p.id === 'pane-' + name));
}

function toast(msg) {
  const t = document.getElementById('toast');
  t.textContent = msg;
  t.classList.add('show');
  setTimeout(() => t.classList.remove('show'), 4000);
}

// Two-step confirmation: first click arms the button, second click fires.
const armed = new WeakMap();
async function control(action, okMsg, btn, needsConfirm) {
  if (needsConfirm && btn && !armed.get(btn)) {
    armed.set(btn, true);
    btn.dataset.label = btn.textContent;
    btn.textContent = 'Click again to confirm';
    btn.classList.add('armed');
    setTimeout(() => { armed.delete(btn); btn.textContent = btn.dataset.label; btn.classList.remove('armed'); }, 8000);
    return;
  }
  if (btn) { armed.delete(btn); if (btn.dataset.label) { btn.textContent = btn.dataset.label; btn.classList.remove('armed'); } btn.disabled = true; }
  try {
    const res = await fetch('/control/' + action, { method: 'POST', headers: { 'content-type': 'application/json' }, body: '{}' });
    const body = await res.json().catch(() => ({}));
    if (!res.ok) toast('\\u274c ' + action + ' failed (' + res.status + '): ' + (body.message || JSON.stringify(body)));
    else toast('\\u2705 ' + okMsg + ' \\u2014 ' + JSON.stringify(body));
    tick(); slowTick();
  } catch (e) { toast('\\u274c ' + action + ' failed: ' + e.message); }
  if (btn) btn.disabled = false;
}

let rebuildTimer = null;
async function startRebuild(btn, force) {
  if (!armed.get(btn)) {
    armed.set(btn, true);
    btn.dataset.label = btn.textContent;
    btn.textContent = 'Click again to confirm';
    btn.classList.add('armed');
    setTimeout(() => { armed.delete(btn); btn.textContent = btn.dataset.label; btn.classList.remove('armed'); }, 8000);
    return;
  }
  armed.delete(btn); btn.textContent = btn.dataset.label; btn.classList.remove('armed'); btn.disabled = true;
  try {
    const res = await fetch('/control/rebuild-ledger', { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ force: force }) });
    const body = await res.json().catch(() => ({}));
    if (body.started) {
      toast('\u2705 Rebuild started');
      document.getElementById('btn-rebuild-force').style.display = 'none';
      if (rebuildTimer) clearInterval(rebuildTimer);
      rebuildTimer = setInterval(pollRebuild, 2000);
      pollRebuild();
    } else {
      toast('\u26a0\ufe0f ' + (body.reason || 'could not start'));
      if (body.existingChunks) document.getElementById('btn-rebuild-force').style.display = '';
    }
  } catch (e) { toast('\u274c rebuild failed to start: ' + e.message); }
  btn.disabled = false;
}
async function pollRebuild() {
  try {
    const st = await fetch('/api/rebuild').then(r => r.json());
    const prog = document.getElementById('rebuild-progress');
    if (st.status === 'running') {
      prog.textContent = '\u23f3 ' + st.phase + ' \u00b7 ' + st.collectionsDone + '/' + st.collectionsTotal + ' collections';
    } else if (st.status === 'failed') {
      prog.textContent = '\u274c rebuild failed: ' + st.error;
      if (rebuildTimer) { clearInterval(rebuildTimer); rebuildTimer = null; }
    } else if (st.status === 'completed') {
      prog.textContent = '\u2705 rebuild complete \u2014 resume the run to finish pending/failed chunks';
      if (rebuildTimer) { clearInterval(rebuildTimer); rebuildTimer = null; }
      tick(); slowTick();
    } else { return; }
    const rows = (st.summary || []).map(c =>
      '<tr><td>' + esc(c.collection) + (c.scoped ? '' : ' <span class="badge warn">unscoped</span>') + '</td><td>' + c.done + '</td><td>' + c.pending + '</td><td>' + c.failed + '</td><td>' + fmt(c.mongoDocs) + '</td><td>' + fmt(c.liveRows) + '</td><td>' + (c.nullCdDocs ? (c.nullCdSwept + '/' + c.nullCdDocs) : '\u2013') + '</td></tr>').join('');
    document.getElementById('rebuild-summary').innerHTML = rows
      ? '<table><thead><tr><th>collection</th><th>done</th><th>pending</th><th>failed</th><th>mongo docs</th><th>live rows</th><th>null-cd swept</th></tr></thead><tbody>' + rows + '</tbody></table>'
      : '';
  } catch (e) { /* transient poll error */ }
}

async function runAuditSource(btn) {
  btn.disabled = true; btn.dataset.label = btn.textContent;
  try {
    const start = await fetch('/control/audit-source', { method: 'POST', headers: { 'content-type': 'application/json' }, body: '{}' }).then(r => r.json());
    if (!start.started) { toast('\u26a0\ufe0f ' + start.reason); btn.disabled = false; return; }
    let st;
    for (;;) {
      st = await fetch('/api/audit-source').then(r => r.json());
      if (st.status !== 'running') break;
      btn.textContent = 'Auditing\u2026 ' + (st.phase || '');
      await new Promise(r => setTimeout(r, 2000));
    }
    const mm = st.mismatchedWindows || [];
    const cs = st.checksumMismatchWindows || [];
    const drift = st.deletionDriftWindows || [];
    document.getElementById('audit-result').innerHTML = st.status === 'failed'
      ? '\u274c source audit failed: ' + esc(st.error)
      : (mm.length === 0 && cs.length === 0
        ? '\u2705 <b>Source audit passed</b> \u2014 every window recounted AND cd-checksummed directly against MongoDB matches the live table.' +
          (drift.length ? ' <span class="hint">(' + drift.length + ' window(s) show deletion drift \u2014 source shrank after migration: retention/GDPR, not a defect)</span>' : '')
        : (mm.length
            ? '<b style="color:#B71C1C">\u274c ' + mm.length + ' window(s) disagree with the source</b> \u2014 heal via Rebuild ledger from data (Help tab) then Retry failed chunks: ' +
              esc(mm.slice(0, 3).map(w => w.collection.slice(0, 18) + ' [' + w.lowerCd.slice(0, 10) + '] src=' + w.source + ' live=' + w.live).join(' \u00b7 '))
            : '') +
          (cs.length
            ? '<div><b style="color:#B71C1C">\u274c ' + cs.length + ' window(s) hold the RIGHT COUNT of the WRONG documents (cd-checksum mismatch)</b> \u2014 identity swap; heal via Rebuild + Retry: ' +
              esc(cs.slice(0, 3).map(w => w.collection.slice(0, 18) + ' [' + w.lowerCd.slice(0, 10) + '] n=' + w.count + ' \u0394cd=' + w.sumDeltaMs + 'ms').join(' \u00b7 ')) + '</div>'
            : ''));
  } catch (e) { toast('\u274c audit failed: ' + e.message); }
  btn.disabled = false; btn.textContent = btn.dataset.label;
}

async function runAuditContent(btn) {
  btn.disabled = true; btn.dataset.label = btn.textContent;
  try {
    const start = await fetch('/control/audit-content', { method: 'POST', headers: { 'content-type': 'application/json' }, body: '{}' }).then(r => r.json());
    if (!start.started) { toast('\u26a0\ufe0f ' + start.reason); btn.disabled = false; return; }
    let st;
    for (;;) {
      st = await fetch('/api/audit-content').then(r => r.json());
      if (st.status !== 'running') break;
      btn.textContent = 'Sampling\u2026 ' + fmt((st.progress || {}).sampled || 0) + ' docs';
      await new Promise(r => setTimeout(r, 1500));
    }
    const r = st.result || {};
    document.getElementById('audit-result').innerHTML = st.status === 'failed'
      ? '\u274c content audit failed: ' + esc(st.error)
      : ((r.missing === 0 && r.different === 0)
        ? '\u2705 <b>Content audit passed</b> \u2014 ' + fmt(r.sampled) + ' random docs re-transformed and field-compared with their live rows; all match.'
        : '<b style="color:#B71C1C">\u274c content audit: ' + r.missing + ' missing, ' + r.different + ' field mismatches of ' + fmt(r.sampled) + ' sampled</b> \u2014 ' +
          esc((r.mismatches || []).slice(0, 3).map(m => m._id + ' (' + (m.fields ? m.fields.join(',') : m.kind) + ')').join(' \u00b7 ')));
  } catch (e) { toast('\u274c audit failed: ' + e.message); }
  btn.disabled = false; btn.textContent = btn.dataset.label;
}

async function runPreflight(btn) {
  btn.disabled = true; btn.textContent = 'Running…';
  try {
    const pf = await fetch('/api/preflight').then(r => r.json());
    const ic = { pass: '\\u2705', warn: '\\u26a0\\ufe0f', fail: '\\u274c' };
    document.getElementById('preflight-result').innerHTML = (pf.checks || []).map(c =>
      '<div class="check"><span class="ic">' + ic[c.status] + '</span><span class="lbl">' + esc(c.label) + '</span><span class="det">' + esc(c.detail) + '</span></div>'
    ).join('');
  } catch (e) { toast('\\u274c preflight failed: ' + e.message); }
  btn.disabled = false; btn.textContent = 'Run preflight checks';
}

async function runVerify(btn) {
  btn.disabled = true; btn.textContent = 'Verifying…';
  try {
    await fetch('/control/verify', { method: 'POST', headers: { 'content-type': 'application/json' }, body: '{}' });
    let vr;
    for (;;) {
      vr = await fetch('/api/verify').then(r => r.json());
      if (vr.status === 'completed' || vr.status === 'failed') break;
      const p = vr.progress || {};
      btn.textContent = 'Verifying\u2026 ' + fmt(p.checked || 0) + '/' + fmt(p.total || 0) + (p.phase ? ' \u00b7 ' + p.phase : '');
      await new Promise(r => setTimeout(r, 2000));
    }
    if (vr.status === 'failed') { toast('\u274c verify failed: ' + vr.error); btn.disabled = false; btn.textContent = 'Verify migration'; return; }
    const v = vr.result;
    const ok = v.ok;
    document.getElementById('verify-result').innerHTML =
      '<div class="check"><span class="ic">' + (ok ? '\\u2705' : '\\u274c') + '</span><span class="lbl">' +
      (ok ? 'Verification passed' : 'Verification FAILED') + '</span><span class="det">' +
      fmt(v.checkedChunks) + ' chunks checked \\u00b7 table: ' + fmt(v.table.rows) + ' rows, ' +
      fmt(v.table.distinctIds) + ' distinct ids, ' + fmt(v.table.duplicates) + ' duplicates' +
      (v.mismatches.length ? ' \\u00b7 mismatches: ' + esc(JSON.stringify(v.mismatches.slice(0, 3))) : '') +
      '</span></div>';
    document.getElementById('g3-ic').textContent = ok ? '\\u2705' : '\\u274c';
    document.getElementById('g3-det').textContent = ok ? 'passed' : 'FAILED — see result below';
  } catch (e) { toast('\\u274c verify failed: ' + e.message); }
  btn.disabled = false; btn.textContent = 'Verify migration';
}

async function buildIndexes(btn) {
  btn.disabled = true;
  try {
    const r = await fetch('/control/build-indexes', { method: 'POST', headers: { 'content-type': 'application/json' }, body: '{}' }).then(x => x.json());
    toast(r.started
      ? '\u2705 Index builds started (' + r.missing + ' collection(s)' + (r.inProgress ? ', ' + r.inProgress + ' already in progress' : '') + ')'
      : (r.missing === 0 ? '\u2705 All collections already indexed' : '\u26a0\ufe0f Build already running'));
    pollIndexProgress();
  } catch (e) { toast('\u274c ' + e.message); }
  btn.disabled = false;
}
function idxPhaseText(op, phases) {
  return (op.phase ? 'step ' + op.phase + ' of ' + phases + ': ' : '') + op.phaseLabel +
    (op.pct != null ? ' \u00b7 ' + op.pct + '% (' + fmt(op.done) + ' / ' + fmt(op.total) + ')' : '') +
    // behind mongos each shard builds its own part; the run waits for the slowest
    (op.shards > 1 ? ' \u00b7 slowest of ' + op.shards + ' shards still building: ' + op.shard
      : (op.shard ? ' \u00b7 shard ' + op.shard : ''));
}
// Driven by slowTick: covers builds the run starts itself while mapping,
// not only the ones started from the button.
async function pollIndexProgress() {
  const p = await fetch('/api/index-progress').then(r => r.json()).catch(() => null);
  if (!p) return;
  const ops = p.serverOps || [];
  const rows = [];
  if (p.total > 0) rows.push('<div class="check"><span class="ic">' + (p.running ? '\u23f3' : (p.error ? '\u274c' : '\u2705')) + '</span><span class="lbl">' +
    p.done.length + '/' + p.total + ' built</span><span class="det">' + esc(p.current ? 'building: ' + p.current : (p.error || 'idle')) + '</span></div>');
  for (const op of ops) {
    rows.push('<div class="check"><span class="ic">\u23f3</span><span class="lbl">' + esc(op.collection) + '</span><span class="det">' + esc(idxPhaseText(op, p.phases)) + '</span></div>');
  }
  document.getElementById('idx-progress').innerHTML = rows.join('');

  // Overview bar: the build the run is blocked on first, then a button
  // build, then any other in-flight build on the source db.
  const box = document.getElementById('index-progress');
  const target = p.auto ? p.auto.collection : (p.running && p.current ? p.current : (ops[0] ? ops[0].collection : null));
  const op = target ? ops.find(o => o.collection === target) || null : null;
  // ensureIndex on an already-built index returns in milliseconds \u2014 do not
  // flash the bar for it
  const blip = p.auto && !op && Date.now() - p.auto.startedAtMs < 3000;
  document.getElementById('ph2-s').textContent = target && !blip ? 'building\u2026' : 'auto';
  if (!target || blip) { box.style.display = 'none'; return; }
  box.style.display = '';
  document.getElementById('index-progress-title').textContent = 'Building {cd:1,_id:1} index on ' + target +
    (p.auto && p.auto.of ? ' \u2014 collection ' + p.auto.position + ' of ' + p.auto.of
      : (!p.auto && p.running ? ' \u2014 ' + (p.done.length + 1) + ' of ' + p.total + ' (started from Guide step 2)' : ''));
  const fill = document.getElementById('index-progress-fill');
  if (op && op.pct != null) {
    fill.style.width = op.pct + '%';
    fill.style.animation = '';
  } else {
    fill.style.width = '100%';
    fill.style.animation = 'pulse 1.2s ease-in-out infinite';
  }
  document.getElementById('index-progress-text').textContent =
    (op ? idxPhaseText(op, p.phases)
      : 'no server-side progress visible' + (p.serverOpsError ? ': ' + p.serverOpsError : ' (the build may run on another member)')) +
    (p.auto ? ' \u00b7 waiting ' + fmtWait(Date.now() - p.auto.startedAtMs) + ' \u00b7 chunk copying starts once the index is ready' : '');
}
function fmtWait(ms) {
  const m = Math.max(0, Math.floor(ms / 60000));
  return m >= 60 ? Math.floor(m / 60) + 'h ' + (m % 60) + 'm' : (m > 0 ? m + 'm' : Math.floor(ms / 1000) + 's');
}
async function startDry(btn) {
  btn.disabled = true;
  try {
    const r = await fetch('/control/dry-run', { method: 'POST', headers: { 'content-type': 'application/json' }, body: '{}' }).then(x => x.json());
    toast(r.started ? '\u2705 Dry run started' : '\u26a0\ufe0f ' + (r.reason || 'not started'));
  } catch (e) { toast('\u274c ' + e.message); }
  btn.disabled = false;
}

// Manual guide checkboxes persist locally per browser.
document.querySelectorAll('label.step input').forEach((cb) => {
  const key = 'mig-step-' + cb.dataset.step;
  cb.checked = localStorage.getItem(key) === '1';
  cb.addEventListener('change', () => { localStorage.setItem(key, cb.checked ? '1' : '0'); updatePhaseBadges(); });
});
function updatePhaseBadges() {
  [['phase-1', 'ph1-s'], ['phase-4', 'ph4-s']].forEach(([ph, badge]) => {
    const boxes = [...document.querySelectorAll('#' + ph + ' input')];
    const done = boxes.every(b => b.checked);
    document.getElementById(badge).textContent = done ? 'done \\u2713' : boxes.filter(b => b.checked).length + '/' + boxes.length + ' steps';
    document.getElementById(ph).classList.toggle('done-phase', done);
  });
}
updatePhaseBadges();

async function allowUnbounded(btn) {
  if (!armed.get(btn)) {
    armed.set(btn, true);
    btn.dataset.label = btn.textContent;
    btn.textContent = 'Click again to confirm: NOTHING mirrors traffic';
    btn.classList.add('armed');
    setTimeout(function () { armed.delete(btn); btn.textContent = btn.dataset.label; btn.classList.remove('armed'); }, 8000);
    return;
  }
  armed.delete(btn); btn.textContent = btn.dataset.label; btn.classList.remove('armed'); btn.disabled = true;
  try {
    var res = await fetch('/control/allow-unbounded', { method: 'POST' });
    var out = await res.json();
    toast(out.allowed ? '\u2705 no-mirror declared \u2014 held pods release within seconds' : '\u274c ' + (out.reason || res.status));
  } catch (e) { toast('\u274c ' + e.message); }
  btn.disabled = false;
}

function ddWindow() {
  var f = Date.parse((document.getElementById('dd-from').value || '').trim());
  var t = Date.parse((document.getElementById('dd-to').value || '').trim());
  if (isNaN(f) || isNaN(t) || !(f < t)) { toast('Enter both times as ISO (e.g. 2026-09-18T18:00Z), start before end'); return null; }
  return { fromMs: f, toMs: t };
}
async function startDedupe(btn, execute) {
  var w = ddWindow();
  if (!w) return;
  if (execute && !armed.get(btn)) {
    armed.set(btn, true);
    btn.dataset.label = btn.textContent;
    btn.textContent = 'Click again to DELETE the counted duplicates';
    btn.classList.add('armed');
    setTimeout(function () { armed.delete(btn); btn.textContent = btn.dataset.label; btn.classList.remove('armed'); }, 8000);
    return;
  }
  if (execute) { armed.delete(btn); btn.textContent = btn.dataset.label; btn.classList.remove('armed'); }
  btn.disabled = true;
  try {
    var res = await fetch('/control/dedupe-overlap', { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ fromMs: w.fromMs, toMs: w.toMs, execute: !!execute }) });
    var out = await res.json();
    if (!out.started) toast('Not started: ' + (out.reason || 'unknown'));
    else toast(execute ? 'Deleting duplicates\u2026' : 'Dry run started \u2014 counting duplicates');
  } catch (e) { toast('failed: ' + e.message); }
  btn.disabled = false;
  pollDedupe();
}
var ddTimer = null;
async function pollDedupe() {
  try {
    var dd = await fetch('/api/dedupe-overlap').then(function (r) { return r.json(); });
    renderDedupe(dd);
    if (dd.status === 'running') { clearTimeout(ddTimer); ddTimer = setTimeout(pollDedupe, 2000); }
  } catch (e) { /* engine restarting */ }
}
function renderDedupe(dd) {
  var el = document.getElementById('dedupe-out');
  if (!el || !dd || dd.status === 'not_run') return;
  var execBtn = document.getElementById('btn-dd-exec');
  if (dd.status === 'running') { el.innerHTML = '<div class="empty">Running \u2014 ' + fcEsc(dd.phase) + '</div>'; return; }
  if (dd.status === 'failed') { el.innerHTML = '<div style="padding:10px 14px;border-radius:8px;background:#FDECEC;color:#B3261E;font-weight:600">Failed: ' + fcEsc(dd.error) + '</div>'; return; }
  var t = dd.totals || {};
  var unsafeN = 0;
  (dd.collections || []).forEach(function (c) { unsafeN += (c.unsafe || []).length; });
  var html = '<p style="font-weight:600">' + (dd.execute
    ? '\u2705 Deleted ' + fmt(t.deleted) + ' duplicate row(s).'
    : 'Dry run: ' + fmt(t.chMatched) + ' migrated row(s) match old-cluster ids in the window (' + fmt(t.mongoDocsInWindow) + ' old-side docs scanned). Nothing deleted.') + '</p>';
  if (t.unsafeMatched > 0) {
    html += '<p style="color:#B3261E;font-weight:600">\u26a0 ' + fmt(t.unsafeMatched) + ' matched row(s) in ' + unsafeN + ' bucket(s) were NOT ' + (dd.execute ? 'deleted' : 'counted as deletable') + ': they lack count-evidence of a native counterpart, or belong to a collection without its own (a,e,n) scope \u2014 there the migrated row may be the ONLY copy. Review those buckets (tee outage / wrong start time / base collection?) before touching them.</p>';
  }
  if (!dd.execute && dd.lastDryRun) {
    html += '<p class="hint">Window measured \u2014 the Delete button is now enabled for this exact window.</p>';
    if (execBtn) { execBtn.disabled = false; execBtn.title = ''; }
  }
  html += '<p class="hint">window: ' + new Date(dd.fromMs).toISOString() + ' \u2192 ' + new Date(dd.toMs).toISOString() + ' \u00b7 ' + (dd.collections || []).length + ' collection(s) with matches</p>';
  el.innerHTML = html;
}

async function startFinalCheck(btn) {
  var body = {};
  var deepEl = document.getElementById('fc-deep');
  if (deepEl && deepEl.checked) body.deep = true;
  var cutRaw = (document.getElementById('fc-cutover').value || '').trim();
  if (cutRaw) {
    var ms = Date.parse(cutRaw);
    if (isNaN(ms)) { toast('Could not parse the cutover time — use ISO like 2026-09-18T18:00Z'); return; }
    body.cutoverMs = ms;
  }
  btn.disabled = true;
  try {
    var res = await fetch('/control/final-check', { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(body) });
    var out = await res.json();
    if (!out.started) toast('Not started: ' + (out.reason || 'unknown'));
    else toast('Final check started — the verdict will appear below');
  } catch (e) { toast('failed: ' + e.message); }
  btn.disabled = false;
  pollFinalCheck();
}
var fcTimer = null;
async function pollFinalCheck() {
  try {
    var fc = await fetch('/api/final-check').then(function (r) { return r.json(); });
    renderFinalCheck(fc);
    if (fc.status === 'running') { clearTimeout(fcTimer); fcTimer = setTimeout(pollFinalCheck, 2000); }
  } catch (e) { /* engine restarting — next poll or reload recovers */ }
}
function fcEsc(s) { var d = document.createElement('div'); d.textContent = s == null ? '' : String(s); return d.innerHTML; }
function renderFinalCheck(fc) {
  var el = document.getElementById('finalcheck-out');
  if (!el || !fc || fc.status === 'not_run') return;
  if (fc.status === 'running') {
    var a = fc.audit || {};
    el.innerHTML = '<div class="empty">Running — ' + fcEsc(fc.phase) + (a.collectionsTotal ? ' (' + a.collectionsDone + '/' + a.collectionsTotal + ' collections)' : '') + '</div>';
    return;
  }
  if (fc.status === 'failed') {
    el.innerHTML = '<div style="padding:10px 14px;border-radius:8px;background:#FDECEC;color:#B3261E;font-weight:600">The check itself failed to complete: ' + fcEsc(fc.error) + ' — a tooling error, not a data verdict. Re-run it.</div>';
    return;
  }
  var pal = fc.verdict === 'PASS' ? ['#E4F6EC', '#157A45'] : fc.verdict === 'PASS_WITH_NOTES' ? ['#FDEEDD', '#A05A16'] : ['#FDECEC', '#B3261E'];
  var badge = (fc.verdict === 'PASS' ? 'PASS' : fc.verdict === 'PASS_WITH_NOTES' ? 'PASS WITH NOTES' : 'FAIL')
    + (fc.mode === 'deep' ? ' \u00b7 deep (full source recount)' : ' \u00b7 quick (ledger verify + samples)');
  var html = '<div style="padding:12px 16px;border-radius:10px;background:' + pal[0] + ';color:' + pal[1] + '">'
    + '<div style="font-size:16px;font-weight:800;margin-bottom:4px">' + badge + '</div>'
    + '<div style="font-weight:600">' + fcEsc(fc.headline) + '</div></div>'
    + '<ul style="margin:10px 0 0;padding-left:20px;line-height:1.55">';
  (fc.problems || []).forEach(function (p) { html += '<li style="color:#B3261E;font-weight:600">' + fcEsc(p) + '</li>'; });
  (fc.notes || []).forEach(function (n) { html += '<li style="color:#A05A16">' + fcEsc(n) + '</li>'; });
  (fc.passes || []).forEach(function (g) { html += '<li style="color:#157A45">' + fcEsc(g) + '</li>'; });
  html += '</ul>';
  if (fc.cutoverMs) html += '<p class="hint" style="margin-top:6px">cutover applied: source compared only for cd &lt; ' + new Date(fc.cutoverMs).toISOString() + '</p>';
  el.innerHTML = html;
}

async function tick() {
  try {
    const [stats, chunkResp] = await Promise.all([
      fetch('/stats').then(r => r.json()),
      fetch('/api/chunks').then(r => r.json()),
    ]);
    const chunks = chunkResp.chunks || [];
    const sum = chunkResp.summary || { total: 0, byStatus: {}, docsDone: 0, perCollection: [] };
    window.__ledgerDocsDone = sum.docsDone;

    // Durable count from the ledger when available (process counters reset
    // on restart; the chunk ledger doesn't).
    if (window.__ledgerDocsDone !== undefined && window.__ledgerDocsDone >= stats.totalRowsInserted) {
      setBigStat('s-rows', window.__ledgerDocsDone);
    } else {
      setBigStat('s-rows', stats.totalRowsInserted);
    }
    var dpsEl = document.getElementById('s-dps');
    // REALTIME rate: docs completed in the last ~60s, measured client-side
    // from the ledger-truth docsDone counter (cluster-wide by definition).
    // The lifetime average was "super confusing" in the field — it mixes
    // hours of history into a number that never reflects what is happening
    // right now.
    // ADAPTIVE window: the ledger only learns work at chunk completion, so
    // a fixed 60s window strobes with big chunks (0 docs/s, then a spike —
    // field report at 4 pods). Keep 10 min of samples and measure over the
    // shortest span containing >=3 completion events; always NORMALIZED to
    // per-second and shown without a window label (the label read as "is
    // it per 60s?" — the header already says DOCS / SECOND).
    rateSamples.push({ t: Date.now(), d: sum.docsDone || 0 });
    while (rateSamples.length > 2 && rateSamples[0].t < Date.now() - 600000) rateSamples.shift();
    var last = rateSamples[rateSamples.length - 1];
    var windowStart = rateSamples[0];
    var changes = 0;
    for (var ri = rateSamples.length - 2; ri >= 0; ri--) {
      if (rateSamples[ri].d !== rateSamples[ri + 1].d) changes++;
      windowStart = rateSamples[ri];
      if (changes >= 3 && (last.t - windowStart.t) >= 10000) break;
    }
    var rspan = (last.t - windowStart.t) / 1000;
    // the client window is only trustworthy once it has WITNESSED chunk
    // completions — a freshly opened tab on a huge-chunk run showed "0"
    // (field report); until then the server's 10-min ledger window is truth
    var clientReady = changes >= 3 && rspan >= 10;
    var slowRate = stats.clusterSlow && stats.clusterSlow.docsPerSecond > 0 ? stats.clusterSlow.docsPerSecond : null;
    var liveRate = clientReady ? Math.max(0, (last.d - windowStart.d) / rspan)
                 : slowRate !== null ? slowRate
                 : null;
    var podsSeen = Math.max(stats.cluster ? stats.cluster.pods : 0, stats.clusterSlow ? stats.clusterSlow.pods : 0);
    var multiPod = podsSeen > 1;
    var effRate = liveRate !== null ? liveRate
                : multiPod && stats.status === 'running' ? (stats.cluster ? stats.cluster.docsPerSecond : 0)
                : stats.docsPerSecond;
    if (stats.status === 'completed') {
      // whole-RUN average from ledger docs + run timeline; the pod's own
      // lifetime counter is only its share of a multi-pod run (field: a
      // 4-pod run showed 5,060 instead of the run's ~20,300), and a pod
      // restarted after completion migrated nothing at all
      var rt = stats.runTimes || {};
      var runSec = rt.startedAtMs && rt.completedAtMs ? (rt.completedAtMs - rt.startedAtMs) / 1000 : 0;
      var runAvg = runSec > 0 && sum.docsDone > 0 ? sum.docsDone / runSec : stats.docsPerSecond;
      dpsEl.textContent = runAvg >= 1 ? fmt(Math.round(runAvg)) + ' avg' : '\u2013';
    } else if (liveRate !== null) {
      dpsEl.textContent = fmt(Math.round(liveRate)) + (multiPod ? ' \u00b7 ' + podsSeen + ' pods' : '');
    } else if (stats.status === 'running') {
      dpsEl.textContent = 'measuring\u2026';
    } else {
      dpsEl.textContent = '\u2013';
    }
    // ledger truth — each pod's in-memory counter only knows its own share
    // (field: a 3-pod run showed 100,623 while the DLQ held 314,125)
    document.getElementById('s-skipped').textContent =
      fmt(Math.max(sum.docsSkipped || 0, stats.totalDocsSkipped || 0));
    // ledger truth, not this pod's counter — in multi-pod each pod only
    // counts its own failures, so the card under-reported cluster-wide
    document.getElementById('s-failed').textContent = fmt((sum.byStatus || {}).failed || 0);

    const bs = sum.byStatus;
    const done = bs.done || 0;
    const active = (bs.in_progress || 0) + (bs.written || 0) + (bs.attaching || 0);
    const failedN = bs.failed || 0;
    const countable = sum.total - (bs.superseded || 0);
    document.getElementById('s-chunks').textContent = done + ' / ' + countable;

    // Remaining-docs estimate PER COLLECTION: a global avg-docs-per-chunk
    // is dominated by the big collections that finish first, while the
    // pending tail is thousands of tiny one-chunk collections — the global
    // number over-estimated the ETA ~5x in the field (8630 min shown for a
    // ~1-day remainder). A collection with no done chunks yet falls back to
    // the global average.
    const doneDocsRead = sum.perCollection.reduce((s, c) => s + (c.doneDocsRead || 0), 0);
    const globalAvg = done > 0 ? doneDocsRead / done : 0;
    const etaDocs = sum.perCollection.reduce((s, c) => {
      const cb = c.byStatus || {};
      const cAvg = (cb.done || 0) > 0 ? (c.doneDocsRead || 0) / cb.done : globalAvg;
      return s + (c.nonDoneRowsExpected || 0) + (cb.pending || 0) * cAvg;
    }, 0);
    document.getElementById('s-eta').textContent =
      stats.status === 'completed' ? 'done' :
      (effRate > 0 && etaDocs > 0 ? Math.max(1, Math.round(etaDocs / effRate / 60)) + ' min' : '–');

    // Progress = DOCUMENTS, not chunks: chunk sizes vary ~100x, so the
    // chunk fraction misleads (field: 41% of chunks held 80% of the docs).
    // The doc total for unread chunks is estimated (per-collection avg) —
    // hence the '~'. Chunks shown alongside as the exact bookkeeping.
    var prog = document.getElementById('run-progress');
    // FROZEN denominator: the map-time total (exact delta added on top-up).
    // Progress counts documents READ from the source (incl. skipped/DLQ'd,
    // matching what MongoDB holds); "to go" = total - read only ever
    // shrinks. Runs mapped before estimates existed fall back to the old
    // moving estimate.
    var readDone = sum.perCollection.reduce(function(s2, c2) { return s2 + (c2.doneDocsRead || 0); }, 0);
    var estTotal = chunkResp.estTotal;
    var pct = null, doneShow = 0, togoShow = 0;
    if (stats.status === 'completed') {
      pct = 100;
    } else if (estTotal !== null && estTotal !== undefined && estTotal > 0) {
      doneShow = readDone;
      togoShow = Math.max(0, estTotal - readDone);
      pct = Math.min(99.9, readDone / estTotal * 100);
    } else if ((sum.docsDone || 0) + etaDocs > 0) {
      doneShow = sum.docsDone || 0;
      togoShow = etaDocs;
      pct = Math.min(99.9, doneShow / (doneShow + togoShow) * 100);
    }
    if (pct !== null && (doneShow > 0 || stats.status === 'completed')) {
      prog.style.display = '';
      document.getElementById('run-progress-fill').style.width = pct.toFixed(1) + '%';
      document.getElementById('run-progress-text').textContent =
        (stats.status === 'completed' ? '100% \u2014 migration complete' :
          '\u2248 ' + pct.toFixed(1) + '% \u2014 ' + fmt(Math.round(doneShow)) + ' of ~' + fmt(Math.round(doneShow + togoShow)) + ' source docs processed (' + fmt(Math.round(togoShow)) + ' to go)') +
        ' \u00b7 chunks: ' + fmt(done) + '/' + fmt(countable) + ' (' + (countable > 0 ? Math.round(done / countable * 100) : 0) + '%, exact)';
      document.title = (stats.status === 'completed' ? '\u2713 done' : pct.toFixed(0) + '%') + ' \u00b7 Countly Data Migration';
    } else {
      prog.style.display = 'none';
      document.title = 'Countly Data Migration';
    }

    var rt = stats.runTimes || {};
    var rtEl = document.getElementById('run-times');
    if (rt.startedAtMs) {
      var endMs = rt.completedAtMs || Date.now();
      var mins = Math.max(1, Math.round((endMs - rt.startedAtMs) / 60000));
      var dur = mins >= 60 ? Math.floor(mins / 60) + 'h ' + (mins % 60) + 'm' : mins + 'm';
      rtEl.textContent = 'started ' + new Date(rt.startedAtMs).toISOString().slice(0, 16).replace('T', ' ') + ' UTC' +
        (rt.completedAtMs
          ? ' \u00b7 finished ' + new Date(rt.completedAtMs).toISOString().slice(0, 16).replace('T', ' ') + ' UTC \u00b7 total ' + dur
          : ' \u00b7 running for ' + dur);
    } else { rtEl.textContent = ''; }

    var isPaused = stats.status === 'paused';
    var hint = document.getElementById('pause-hint');
    if (isPaused) {
      hint.style.display = '';
      if (stats.pauseReason === 'boundary-unset') {
        // Not written again while it is shown: a new button forgets the first of its two clicks.
        if (!hint.querySelector('button')) hint.innerHTML = '\u26a0 HELD BY THE BOUNDARY GUARD \u2014 the target ClickHouse is already receiving live data and no cd bound is set. '
          + 'If a mirror re-ingests the same requests on both sides, running unbounded WILL duplicate the overlap window. '
          + 'Either apply a bound (Tee boundary card below), or \u2014 if NOTHING mirrors traffic between the stacks \u2014 '
          + '<button class="btn" style="margin-left:6px" onclick="allowUnbounded(this)">Proceed unbounded</button>';
      } else {
        hint.textContent = stats.pauseReason === 'not-started'
          ? '\u23f8 NOT STARTED \u2014 deployed and waiting. Nothing has been read, mapped or indexed yet; '
            + 'run preflight, build indexes and rehearse first, then click Start to begin the run (all pods).'
          : '\u23f8 ENGINE PAUSED' +
          (stats.pauseReason === 'breaker-transient' ? ' (backend outage \u2014 auto-resume armed)' :
           stats.pauseReason === 'breaker-data' ? ' (systematic data problem \u2014 needs you)' : ' (by operator)') +
          ' \u2014 Retry / Replay / Waive only QUEUE work; click Resume to process it.';
      }
    } else { hint.style.display = 'none'; }
    var prBtn = document.getElementById('btn-pauseresume');
    if (prBtn) {
      if (isPaused && stats.pauseReason === 'boundary-unset') {
        // a plain Resume cannot answer the mirror question — the banner
        // above carries the two real actions (bound / proceed unbounded)
        prBtn.dataset.action = '';
        prBtn.innerHTML = '\u25b6 Resume';
        prBtn.classList.remove('primary');
        prBtn.disabled = true;
      } else if (isPaused) {
        prBtn.dataset.action = 'resume';
        prBtn.innerHTML = stats.pauseReason === 'not-started' ? '\u25b6 Start' : '\u25b6 Resume';
        prBtn.classList.add('primary');
        prBtn.disabled = false;
      } else if (stats.status === 'running') {
        prBtn.dataset.action = 'pause';
        prBtn.innerHTML = '\u23f8 Pause';
        prBtn.classList.remove('primary');
        prBtn.disabled = false;
      } else {
        // idle / completed / stopped / failed: nothing to pause or resume
        prBtn.dataset.action = '';
        prBtn.innerHTML = '\u23f8 Pause';
        prBtn.classList.remove('primary');
        prBtn.disabled = true;
      }
    }

    const st = document.getElementById('b-status');
    st.textContent = stats.status +
      (stats.pauseReason === 'breaker-transient' ? ' \u00b7 auto-resume armed' :
       stats.pauseReason === 'breaker-data' ? ' \u00b7 needs operator (data)' : '');
    var fb = document.getElementById('fatal-banner');
    if (stats.fatalError) {
      fb.style.display = 'block';
      document.getElementById('fatal-msg').textContent = stats.fatalError;
    } else { fb.style.display = 'none'; }
    st.className = 'badge ' + (stats.status === 'completed' ? '' : stats.status === 'running' ? 'grey' : 'warn');

    var bb = document.getElementById('b-bound');
    if (stats.cdUpperBoundMs) {
      bb.style.display = '';
      bb.textContent = 'bounded \u00b7 cd < ' + new Date(stats.cdUpperBoundMs).toISOString().slice(0, 16).replace('T', ' ');
      bb.className = 'badge grey';
    } else { bb.style.display = 'none'; }

    if (stats.dedupWorks !== null) {
      const b = document.getElementById('b-dedup');
      b.style.display = '';
      b.textContent = stats.dedupWorks ? 'dedup verified' : 'dedup inert';
      b.className = 'badge' + (stats.dedupWorks ? '' : ' warn');
    }

    // Guide live bits
    document.getElementById('ph5-s').textContent = stats.status;
    document.getElementById('ph5-progress').textContent = done + '/' + countable + ' chunks \\u00b7 ' + fmt(stats.totalRowsInserted) + ' docs \\u00b7 ' + (stats.status || '');
    document.getElementById('g1-ic').textContent = (countable > 0 && done === countable) ? '\\u2705' : (failedN > 0 ? '\\u274c' : '\\u23f3');
    document.getElementById('g1-det').textContent = done + '/' + countable + ' done' + (failedN ? ', ' + failedN + ' failed' : '') + (active ? ', ' + active + ' active' : '');

    // Per-collection bars from the server-side SUMMARY — the chunk list is
    // truncated to the active window on big runs, and bars built from it
    // showed a collection with one listed (failed) chunk as 1/1 = 100%
    // failed while its thousands of done chunks were invisible.
    const collDiv = document.getElementById('collections');
    // fully-migrated collections collapse to ONE summary line — at 2,400
    // collections the finished ones buried the actionable panels below
    var pcs = (sum.perCollection || []).filter(pc => {
      const st2 = pc.byStatus || {};
      return Object.entries(st2).reduce((s2, kv) => s2 + (kv[0] === 'superseded' ? 0 : kv[1]), 0) > 0;
    });
    var openPcs = [], donePcs = 0;
    for (const pc of pcs) {
      const st2 = pc.byStatus || {};
      const total = Object.entries(st2).reduce((s2, kv) => s2 + (kv[0] === 'superseded' ? 0 : kv[1]), 0);
      const d = st2.done || 0, f = st2.failed || 0;
      if (d === total && f === 0) donePcs++; else openPcs.push(pc);
    }
    collDiv.innerHTML = openPcs.map(pc => {
      const st2 = pc.byStatus || {};
      const total = Object.entries(st2).reduce((s2, kv) => s2 + (kv[0] === 'superseded' ? 0 : kv[1]), 0);
      const d = st2.done || 0;
      const a = (st2.in_progress || 0) + (st2.written || 0) + (st2.attaching || 0);
      const f = st2.failed || 0;
      return '<div class="collection">' +
        '<div class="coll-head"><span class="name">' + esc(pc.collection) + '</span>' +
        '<span class="pct">' + d + '/' + total + ' chunks \\u00b7 ' + Math.round(d / total * 100) + '%' +
        (f ? ' \\u00b7 ' + f + ' failed' : '') + '</span></div>' +
        '<div class="bar"><i class="done" style="width:' + (d / total * 100) + '%"></i>' +
        '<i class="active" style="width:' + (a / total * 100) + '%"></i>' +
        '<i class="failed" style="width:' + (f / total * 100) + '%"></i></div></div>';
    }).join('') +
    (donePcs > 0 ? '<div class="collection" style="color:var(--green);font-weight:600;padding:6px 0">\u2713 ' + fmt(donePcs) + ' collection(s) fully migrated' + (openPcs.length === 0 ? ' \u2014 all done' : ' (hidden)') + '</div>' : '') ||
    '<div class="empty">Waiting for first chunk…</div>';

    var gridEl = document.getElementById('grid');
    var tape = chunkResp.tape;
    gridEl.className = tape ? 'grid tape' : 'grid';
    document.getElementById('grid').innerHTML =
      (tape
        ? '<div class="hint" style="grid-column: 1 / -1; margin-bottom:4px">migration cursor at chunk ' +
          fmt(tape.start + Math.max(0, chunks.findIndex(function(c) { return c._id === tape.frontierId; }))) +
          ' of ' + fmt(tape.total) + ' \u2014 rows scroll as lines complete; ' +
          '3 rows behind and 8 ahead of the cursor</div>'
        : '') +
      chunks.map(c =>
      '<span class="cell ' + c.status + (tape && c._id === tape.frontierId ? ' frontier' : '') + '" title="' + esc(c.collection) + ' #' + c.idx +
      ' [' + new Date(c.lower_cd).toISOString().slice(0, 10) + ' \\u2192 ' + new Date(c.upper_cd).toISOString().slice(0, 10) + '] ' +
      c.status + (c.docs_read ? ' \\u00b7 ' + fmt(c.docs_read) + ' docs' : '') + '"></span>'
    ).join('');

    const failed = chunkResp.failedChunks || chunks.filter(c => c.status === 'failed');
    document.getElementById('failed').innerHTML = failed.length === 0
      ? '<div class="empty">None 🎉</div>'
      : '<table><tr><th>Chunk</th><th>Range</th><th>Attempts</th><th>Error</th></tr>' +
        failed.map(c => '<tr><td>' + esc(c.collection) + ' #' + c.idx + '</td><td>' +
          new Date(c.lower_cd).toISOString().slice(0, 10) + ' \\u2192 ' + new Date(c.upper_cd).toISOString().slice(0, 10) +
          '</td><td>' + c.attempts + '</td><td class="err">' + esc(c.last_error || '') + '</td></tr>').join('') + '</table>';
  } catch { /* engine restarting — keep polling */ }
}

let dlqOffset = 0;
function dlqPage(delta) { dlqOffset = Math.max(0, dlqOffset + delta); slowTick(); }

var rateSamples = [];
// billions overflowed the stat card; compact display, full number on hover
function setBigStat(id, n) {
  var el = document.getElementById(id);
  if (n >= 1e9) { el.textContent = (n / 1e9).toFixed(2) + ' B'; el.title = fmt(n); }
  else { el.textContent = fmt(n); el.title = ''; }
}

var SCENARIOS = [
  { id: 'switch', name: '1 \u00b7 Two clusters, no mirroring',
    bound: false,
    html: '<p><b>Plain ingestion switch</b> (cutover-first, or bulk-before-cutover with a final drain).</p>' +
      '<ul>' +
      '<li><b>LEDGER_CD_UPPER_BOUND: LEAVE UNSET.</b> The migration must take everything, including data still arriving in the old cluster \u2014 top-up passes chase it until the final drain finds nothing new.</li>' +
      '<li>Cutover-first: switch SDK ingestion to the new cluster, then run the migration (old drill data is frozen). Bulk-before-cutover: run the bulk first, switch ingestion, then let the final top-up pass drain the tail.</li>' +
      '<li>Ignore the Tee boundary card \u2014 it is for mirrored setups only. Applying a bound here would ORPHAN newly arrived data.</li>' +
      '<li>If ingestion already switched to the new cluster before the run starts, the startup guard will hold and ask \u2014 <b>Proceed unbounded</b> is the correct answer for this scenario.</li>' +
      '<li>Sign-off: Verify + Audit vs source + content audit, DLQ pending = 0.</li>' +
      '</ul>' },
  { id: 'tee-old', name: '2 \u00b7 Mirror old \u2192 new',
    bound: true,
    html: '<p><b>Old cluster stays primary; nginx tees the same requests to the new stack</b>, which re-ingests them with its own logic (same event = different _id/cd on each side \u2014 nothing downstream can dedup across that seam).</p>' +
      '<ul>' +
      '<li>Flip the tee inside a ~60s old-ingestion pause (SDKs queue and retry \u2014 lossless). The pause creates a sharp boundary.</li>' +
      '<li>Run <b>Detect boundary</b> (Overview tab) BEFORE the migration maps anything: a green gap = exact seam. Click <b>Apply this bound to the run</b> \u2014 one click covers every pod \u2014 or set <code>LEDGER_CD_UPPER_BOUND</code> in the deployment config.</li>' +
      '<li><b>Every pod must show the</b> <code>bounded \u00b7 cd &lt; \u2026</code> <b>badge.</b> A pod without it migrates post-flip data = undetectable duplicates.</li>' +
      '<li>During validation, re-run the boundary card\u2019s sync parity regularly: nginx mirror drops silently when the secondary is down; flagged hours are bounded backfill windows.</li>' +
      '<li>GDPR erasures / user merges done on the old side during validation must be re-applied on the new stack before sign-off.</li>' +
      '</ul>' },
  { id: 'tee-new', name: '3 \u00b7 Mirror new \u2192 old',
    bound: true,
    html: '<p><b>New cluster is already primary; nginx mirrors back to the old stack</b> as the rollback safety net during validation.</p>' +
      '<ul>' +
      '<li>Everything from scenario 2 applies unchanged \u2014 detection, bound, badge, sync parity. ClickHouse is the store that started cold in both directions, so the detector does not care which side is primary.</li>' +
      '<li>The bound = the moment the new cluster became primary. Old-cluster docs after it are the mirror\u2019s copies \u2014 never migrate them.</li>' +
      '<li>Post-flip data quality is validated by comparing dashboards between stacks, not by this tool: this migration owns only the pre-flip history.</li>' +
      '</ul>' },
  { id: 'inplace', name: '4 \u00b7 Single cluster, in-place upgrade',
    bound: false,
    html: '<p><b>One cluster upgraded to the new architecture</b>; old drill_events collections stay in the same MongoDB and are migrated into ClickHouse in the background while live traffic already flows into the same table.</p>' +
      '<ul>' +
      '<li><b>LEDGER_CD_UPPER_BOUND: LEAVE UNSET.</b> The upgrade itself froze the Mongo drill collections (new events go to ClickHouse natively); if a transition tail trickled in, top-up drains it. There is no tee, so there is nothing to duplicate.</li>' +
      '<li>Live rows and migrated rows share the table safely: live cd is post-upgrade, migrated cd is historical \u2014 verify and the audits are built on that boundary (this is the tested live-parallel path).</li>' +
      '<li>Backpressure matters most here \u2014 migration ATTACHes into the same ClickHouse serving production; the built-in throttle yields before parts pressure reaches live inserts.</li>' +
      '<li>Sign-off: Verify + Audit vs source + content audit, DLQ pending = 0. Retention TTL deletions on old data show as drift, not defects.</li>' +
      '</ul>' },
];
function renderScenario() {
  var sel = localStorage.getItem('mig-scenario') || '';
  document.getElementById('scenario-picker').innerHTML = SCENARIOS.map(function(s) {
    return '<button class="btn' + (sel === s.id ? ' primary' : '') + '" onclick="pickScenario(\\'' + s.id + '\\')">' + s.name + '</button>';
  }).join('');
  var cur = SCENARIOS.find(function(s) { return s.id === sel; });
  document.getElementById('scenario-steps').innerHTML = cur
    ? '<div style="border-left:3px solid var(--' + (cur.bound ? 'blue' : 'green') + ');padding-left:12px">' + cur.html +
      '<p><b>Bound setting for this scenario: ' + (cur.bound ? 'REQUIRED \u2014 <code>LEDGER_CD_UPPER_BOUND</code> set (or applied from the boundary card)' : 'must stay UNSET') + '</b></p></div>'
    : '<div class="empty">Select the scenario \u2014 it decides whether the cd bound must be set (mirrored setups) or must stay unset (everything else).</div>';
}
function pickScenario(id) { localStorage.setItem('mig-scenario', id); renderScenario(); }
renderScenario();

async function applyBound(btn, ms) {
  if (!armed.get(btn)) {
    armed.set(btn, true);
    btn.dataset.label = btn.textContent;
    btn.textContent = 'Click again to confirm';
    btn.classList.add('armed');
    setTimeout(function() { armed.delete(btn); btn.textContent = btn.dataset.label; btn.classList.remove('armed'); }, 8000);
    return;
  }
  armed.delete(btn); btn.textContent = btn.dataset.label; btn.classList.remove('armed'); btn.disabled = true;
  try {
    const res = await fetch('/control/apply-bound', { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ boundMs: ms }) });
    const body = await res.json().catch(function() { return {}; });
    if (body.applied) toast('\u2705 bound applied: cd < ' + body.iso + ' \u00b7 pruned ' + body.deleted + ' pending chunk(s), clamped ' + body.clamped + ' \u2014 pods adopt on their next map pass');
    else toast('\u274c not applied: ' + (body.reason || res.status));
  } catch (e) { toast('\u274c apply failed: ' + e.message); }
  btn.disabled = false;
  tick();
}

async function togglePause(btn) {
  var action = btn.dataset.action;
  if (!action) return;
  await control(action, action === 'pause' ? 'Paused' : 'Resumed', btn);
}

async function detectBoundary(btn) {
  btn.disabled = true;
  try { await fetch('/control/detect-boundary', { method: 'POST', headers: {'content-type': 'application/json'}, body: '{}' }); } catch (e) {}
  pollBoundary(btn);
}
async function pollBoundary(btn) {
  try {
    const st = await fetch('/api/boundary').then(r => r.json());
    const out = document.getElementById('boundary-out');
    if (st.status === 'running') {
      out.innerHTML = '<div class="empty">\u23f3 ' + esc(st.phase || 'starting') + ' \u2014 ' + st.collectionsScanned + '/' + st.totalCollections + ' collections</div>';
      setTimeout(function() { pollBoundary(btn); }, 1500);
      return;
    }
    btn.disabled = false;
    if (st.status === 'failed') { out.innerHTML = '<div class="empty">failed: ' + esc(st.error || '') + '</div>'; return; }
    if (!st.report) { out.innerHTML = '<div class="empty">Not run.</div>'; return; }
    const d = st.report.detection, sy = st.report.sync;
    let html = '';
    if (d.status === 'ok') {
      html += '<p><b>Suggested bound: ' + new Date(d.suggestedBoundMs).toISOString() + '</b> \u2014 ' +
        (d.method === 'gap'
          ? '<span style="color:var(--green);font-weight:600">clean ingestion-pause gap found (' + new Date(d.gap.fromMs).toISOString().slice(11,16) + '\u2013' + new Date(d.gap.toMs).toISOString().slice(11,16) + ' UTC): the seam is exact \u2014 zero duplicates, zero loss</span>'
          : '<span style="color:#A05A16;font-weight:600">no pause gap \u2014 anchored at the first ClickHouse row; ' + fmt(d.ambiguousMongoDocs) + ' old-side docs sit within \u00b12 min of it (potential dup/loss stake; prefer re-flipping inside a pause)</span>') +
        '<br><code>LEDGER_CD_UPPER_BOUND=' + d.suggestedBoundMs + '</code> ' +
        '<button class="btn" onclick="applyBound(this,' + d.suggestedBoundMs + ')">Apply this bound to the run</button></p>';
      const around = d.minutes.filter(function(m) { return Math.abs(m.minuteMs - d.suggestedBoundMs) <= 6 * 60000; });
      html += '<table><tr><th>Minute (UTC)</th><th>MongoDB docs</th><th>ClickHouse rows</th></tr>' +
        around.map(function(m) {
          const mark = d.gap && m.minuteMs >= d.gap.fromMs && m.minuteMs < d.gap.toMs;
          return '<tr' + (mark ? ' style="background:var(--green-soft)"' : '') + '><td>' + new Date(m.minuteMs).toISOString().slice(11, 16) + '</td><td>' + fmt(m.mongo) + '</td><td>' + fmt(m.ch) + '</td></tr>';
        }).join('') + '</table>';
    } else {
      html += '<p style="color:#A05A16">' + esc(d.reason || 'no data') + '</p>';
    }
    if (sy.status === 'ok') {
      html += '<p style="margin-top:10px"><b>Tee sync parity</b> since ' + new Date(sy.fromMs).toISOString().slice(0, 16).replace('T', ' ') + ' UTC: ' +
        (sy.flaggedHours === 0
          ? '<span style="color:var(--green);font-weight:600">all ' + sy.hours.length + ' hour(s) in step \u2713</span>'
          : '<span style="color:#A05A16;font-weight:600">' + sy.flaggedHours + ' hour(s) diverge \u2014 nginx mirror drops silently when the secondary is down; each flagged hour is a bounded backfill window</span>') + '</p>';
      const bad = sy.hours.filter(function(h) { return h.flagged; }).slice(0, 12);
      if (bad.length) {
        html += '<table><tr><th>Hour (UTC)</th><th>MongoDB</th><th>ClickHouse</th><th>drift</th></tr>' +
          bad.map(function(h) { return '<tr><td>' + new Date(h.hourMs).toISOString().slice(0, 13) + ':00</td><td>' + fmt(h.mongo) + '</td><td>' + fmt(h.ch) + '</td><td>' + h.driftPct + '%</td></tr>'; }).join('') + '</table>';
      }
    }
    out.innerHTML = html;
  } catch (e) { btn.disabled = false; }
}
// strings render QUOTED: stringify-coercions turn a number into the same
// digits as a string, and unquoted they looked like a no-op in the UI
function fmtVal(v) { return typeof v === 'string' ? '"' + esc(v) + '"' : esc(String(v)); }
async function slowTick() {
  pollIndexProgress().catch(() => {});
  try {
    const [dlq, report, replay] = await Promise.all([
      fetch('/api/dlq?offset=' + dlqOffset).then(r => r.json()),
      fetch('/report').then(r => r.json()),
      fetch('/api/replay').then(r => r.json()).catch(() => null),
    ]);
    if (replay && replay.status === 'running') {
      const rp = replay.progress || {};
      document.getElementById('dlq-replay-progress').textContent =
        '\u23f3 replay running: ' + fmt(rp.processed || 0) + ' processed \u00b7 ' + fmt(rp.replayed || 0) + ' replayed \u00b7 ' +
        fmt(rp.alreadyLive || 0) + ' already live (skipped) \u00b7 ' + fmt(rp.stillFailing || 0) + ' still failing';
    } else if (replay && replay.status === 'completed' && replay.result) {
      document.getElementById('dlq-replay-progress').textContent =
        '\u2705 last replay: ' + fmt(replay.result.replayed) + ' replayed \u00b7 ' + fmt(replay.result.alreadyLive || 0) +
        ' already live \u00b7 ' + fmt(replay.result.stillFailing) + ' still failing';
    } else {
      document.getElementById('dlq-replay-progress').textContent = '';
    }
    // If waives/replays shrank the queue below our offset, snap back
    if (dlqOffset > 0 && (dlq.samples || []).length === 0) { dlqOffset = 0; }
    const bs = dlq.byStatus || {};
    const pending = bs.pending || 0;
    document.getElementById('dlq-status').innerHTML =
      ['pending', 'resolved', 'waived'].map(k =>
        '<span class="pill ' + k + '">' + k + ': ' + fmt(bs[k] || 0) + '</span>').join('') +
      (pending === 0 ? ' <span style="color:var(--green);font-size:12px;font-weight:600">ready for sign-off</span>'
                     : ' <span style="color:#A05A16;font-size:12px">sign-off requires pending = 0 (fix &amp; replay, or waive)</span>') +
      ((dlq.topErrors || []).some(function(t) { return (t.error || '').indexOf('missing_uid') >= 0; })
        ? '<div class="hint" style="margin-top:4px">skip:missing_uid = orphan docs of users deleted in the old system (the user record and its uid link are gone; the event doc remained). They cannot be attributed to anyone in either system \u2014 the standard call is <b>Waive</b>.</div>'
        : '') +
      (dlq.storage && dlq.storage.dlqBytes > 0
        ? ' <span class="pill" style="background:var(--bg)">storage: ' + (dlq.storage.dlqBytes > 1e9 ? (dlq.storage.dlqBytes / 1e9).toFixed(1) + ' GB' : Math.max(1, Math.round(dlq.storage.dlqBytes / 1e6)) + ' MB') +
          (dlq.storage.diskFreePct !== null ? ' \u00b7 manifest-db disk ' + dlq.storage.diskFreePct + '% free' : '') + '</span>'
        : '');
    document.getElementById('g2-ic').textContent = pending === 0 ? '\\u2705' : '\\u274c';
    document.getElementById('g2-det').textContent = pending === 0 ? 'clean' : fmt(pending) + ' pending \\u2014 fix & replay, or waive (Overview tab)';

    const errs = dlq.topErrors || [];
    document.getElementById('dlq-errors').innerHTML = errs.length === 0 ? '' :
      '<table><tr><th>Error</th><th>Docs</th></tr>' +
      errs.map(e => '<tr><td class="err">' + esc(e.error) + '</td><td>' + fmt(e.n) + '</td></tr>').join('') + '</table>';
    var fixLoc = dlq.fixLocation ? dlq.fixLocation.db + '.' + dlq.fixLocation.collection : '';
    document.getElementById('dlq-fixloc').innerHTML = fixLoc
      ? 'To fix a document, edit its <code>raw_doc</code> in <b><code>' + esc(fixLoc) + '</code></b> and press Replay \u2014 replay re-transforms the stored raw doc, NOT the source. ' +
        'The original stays untouched in <code>' + esc(dlq.sourceDb || '') + '.&lt;collection shown per entry&gt;</code> as the record.'
      : '';
    // Preserve which entries the operator has expanded across re-renders
    var openIds = new Set(Array.from(document.querySelectorAll('#dlq-samples details[open]')).map(d => d.dataset.id));
    document.getElementById('dlq-samples').innerHTML = (dlq.samples || []).slice(0, 8).map(sm =>
      '<details class="dlq-sample" data-id="' + esc(sm.dlq_id) + '"' + (openIds.has(sm.dlq_id) ? ' open' : '') + '><summary>' + esc(sm.source_id) + ' \\u00b7 ' + esc(sm.reason) + ' \\u00b7 ' + esc(sm.error) + '</summary>' +
      '<div style="font-size:11.5px;color:var(--ink-2);margin:4px 0 6px">source: <code>' + esc((dlq.sourceDb || '') + '.' + sm.collection) + '</code><br>fix: <code style="user-select:all">db.getSiblingDB("' + esc(dlq.fixLocation ? dlq.fixLocation.db : '') + '").mig_dlq_docs.updateOne({_id: "' + esc(sm.dlq_id) + '"}, {$set: {"raw_doc.&lt;field&gt;": &lt;value&gt;}})</code> then <b>Replay DLQ</b></div>' +
      '<pre>' + esc(sm.raw_doc) + '</pre></details>').join('') +
      ((bs.pending || 0) > 8
        ? '<div style="margin-top:8px;display:flex;gap:8px;align-items:center;font-size:12px;color:var(--ink-2)">' +
          '<button class="btn" ' + (dlqOffset === 0 ? 'disabled' : '') + ' onclick="dlqPage(-8)">\u2190 Prev</button>' +
          '<span>' + fmt(dlqOffset + 1) + '\u2013' + fmt(Math.min(dlqOffset + 8, bs.pending)) + ' of ' + fmt(bs.pending) + ' pending</span>' +
          '<button class="btn" ' + (dlqOffset + 8 >= bs.pending ? 'disabled' : '') + ' onclick="dlqPage(8)">Next \u2192</button></div>'
        : '');

    const co = (report.coercions || []).slice(0, 12);
    document.getElementById('coercions').innerHTML = co.length === 0
      ? '<div class="empty">None</div>'
      : '<table><tr><th>Rule \\u00b7 field</th><th>Count</th><th>Sample</th></tr>' +
        co.map(c => '<tr><td class="err">' + esc(c.rule_key) + '</td><td>' + fmt(c.count) + '</td><td style="font-size:12px;color:var(--ink-2)">' +
          (c.sample ? fmtVal(c.sample.original) + ' \\u2192 ' + fmtVal(c.sample.coerced) : '') + '</td></tr>').join('') + '</table>';

    document.getElementById('ph3-s').textContent = report.dryRun ? 'this is a dry run' : 'run with DRY_RUN=1';

    const [pods, dry] = await Promise.all([
      fetch('/api/pods').then(r => r.json()).catch(() => null),
      fetch('/api/dryrun').then(r => r.json()).catch(() => null),
    ]);
    if (pods && pods.pods) {
      const now = Date.now();
      document.getElementById('pods').innerHTML = pods.pods.length === 0
        ? '<div class="empty">No pods have claimed work yet.</div>'
        : '<table><tr><th>Pod</th><th>Chunks done</th><th>Active</th><th>Last seen</th></tr>' +
          pods.pods.map(p => {
            const ago = p.lastSeen ? Math.round((now - new Date(p.lastSeen).getTime()) / 1000) : null;
            const alive = ago !== null && ago < pods.leaseSec;
            return '<tr><td>' + esc(p.pod) + (alive ? ' <span class="pill resolved">alive</span>' : ' <span class="pill waived">idle/gone</span>') +
              '</td><td>' + fmt(p.done) + '</td><td>' + fmt(p.active) + '</td><td>' + (ago === null ? '–' : ago + 's ago') + '</td></tr>';
          }).join('') + '</table>';
    }
    const cfg = await fetch('/api/config').then(r => r.json()).catch(() => null);
    if (cfg && cfg.knobs) {
      document.getElementById('config-knobs').innerHTML =
        '<table><tr><th>Setting</th><th>Value</th><th>Default</th><th>When to change</th></tr>' +
        cfg.knobs.map(k => '<tr><td class="err">' + esc(k.env) + '</td><td><b>' + esc(k.value) + '</b>' +
          (String(k.value) !== String(k.def) ? ' <span class="pill pending">changed</span>' : '') +
          '</td><td>' + esc(k.def) + '</td><td style="font-size:12px;color:var(--ink-2)">' + esc(k.hint) + '</td></tr>').join('') +
        '</table><p class="hint" style="margin:10px 0 0">Progress state: ' + esc(cfg.stateLocation.ledger) + ' \u00b7 DLQ: ' + esc(cfg.stateLocation.dlq) + '. ' + esc(cfg.stateLocation.note) + '</p>';
    }
    if (dry) {
      const el = document.getElementById('dry-status');
      if (dry.status === 'running') el.textContent = '— dry run in progress…';
      else if (dry.status === 'completed') el.textContent = '— dry run completed: review DLQ & Coercions, then Preflight shows the result';
      else if (dry.status === 'failed') el.textContent = '— dry run FAILED: ' + (dry.error || '');
    }
  } catch { /* engine restarting */ }
}

tick(); slowTick(); pollFinalCheck(); pollDedupe();
setInterval(tick, 2000);
setInterval(slowTick, 5000);
</script>
</body>
</html>`;
