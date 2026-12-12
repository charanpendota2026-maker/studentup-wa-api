// studentup-wa-api - built bundle; source lives in src/

// src/app.js
import express from "express";
import crypto2 from "node:crypto";

// src/resolve.js
function normalizeName(s) {
  return String(s ?? "").normalize("NFKC").replace(/\s+/g, " ").trim().toLowerCase();
}
function resolveGroup(groups, wanted) {
  const needle = normalizeName(wanted);
  if (!needle) return { error: "empty-name" };
  const exact = groups.filter((g) => normalizeName(g.name) === needle);
  if (exact.length === 1) return { group: exact[0] };
  if (exact.length > 1) {
    return { error: "ambiguous", message: `more than one group is named "${wanted}"`, candidates: exact.map((g) => ({ id: g.id, name: g.name })) };
  }
  const near = groups.filter((g) => {
    const n = normalizeName(g.name);
    return n.includes(needle) || needle.includes(n);
  }).slice(0, 5).map((g) => ({ id: g.id, name: g.name }));
  return { error: "not-found", message: `no group named "${wanted}"`, suggestions: near };
}
function resolveTargets(groups, wanted) {
  const names = Array.isArray(wanted) ? wanted : [wanted];
  const targets = [];
  const problems = [];
  const seen = /* @__PURE__ */ new Set();
  for (const name of names) {
    const r = resolveGroup(groups, name);
    if (r.error) problems.push({ name, ...r });
    else if (!seen.has(r.group.id)) {
      seen.add(r.group.id);
      targets.push({ id: r.group.id, name: r.group.name });
    }
  }
  return { targets, problems };
}

// src/queue.js
import crypto from "node:crypto";
function isTimeout(err) {
  const name = err?.name ?? "";
  const msg = String(err?.message ?? "");
  return name === "TimeoutError" || name === "AbortError" || /aborted due to timeout|timed out/i.test(msg);
}
function normalizeText(s) {
  return String(s ?? "").normalize("NFKC").replace(/\s+/g, " ").trim().toLowerCase();
}
function itemKeyFor(item) {
  const h = crypto.createHash("sha256");
  if (item.kind === "text") h.update(`text
${item.text}`);
  else if (item.kind === "link") h.update(`link
${item.url}
${item.text ?? ""}`);
  else if (item.kind === "document") h.update(`document
${item.url}
${item.fileName ?? ""}
${item.caption ?? ""}`);
  else if (item.kind === "poll") h.update(`poll
${item.question}
${(item.options ?? []).join("")}`);
  else throw new Error(`unknown item kind: ${item.kind}`);
  return h.digest("hex").slice(0, 32);
}
function gateNeedle(item) {
  if (item.kind === "text") return normalizeText(item.text).slice(0, 60);
  if (item.kind === "link") return normalizeText(item.url);
  if (item.kind === "document") return normalizeText(item.fileName || item.url);
  if (item.kind === "poll") return normalizeText(item.question);
  return "";
}
var SendQueue = class {
  constructor({ store: store2, waha: waha2, cfg: cfg2, sleep, random = Math.random, log: log2 = () => {
  } }) {
    this.store = store2;
    this.waha = waha2;
    this.cfg = cfg2;
    this.sleep = sleep ?? ((ms) => new Promise((r) => setTimeout(r, ms)));
    this.random = random;
    this.log = log2;
    this.chain = Promise.resolve();
  }
  gap() {
    const min = this.cfg.minGapMs;
    const max = this.cfg.maxGapMs;
    if (!Number.isFinite(min)) return 3e4;
    if (!Number.isFinite(max) || max <= min) return min;
    return Math.round(min + this.random() * (max - min));
  }
  // Jobs run strictly one at a time: two overlapping batches are how duplicate sends happen.
  enqueue(job) {
    const run = this.chain.then(() => this.run(job));
    this.chain = run.then(() => {
    }, () => {
    });
    return run;
  }
  async run(job) {
    job.status = "running";
    await this.store.saveJob(job);
    for (let i = job.cursor; i < job.targets.length; i += 1) {
      const target = job.targets[i];
      let result;
      try {
        const prior = await this.store.ledgerStatus(target.id, job.itemKey);
        if (job.dryRun) {
          result = { status: "dry-run" };
        } else if (prior === "sent") {
          result = { status: "skipped", reason: "already-sent-to-this-group" };
        } else if (prior === "unconfirmed" && !job.force) {
          result = { status: "skipped", reason: "previous-attempt-unconfirmed" };
        } else {
          const gate = await this.gate(job, target);
          if (gate.blocked) {
            result = { status: "skipped", reason: gate.reason };
          } else {
            const sent = await this.deliver(job, target);
            await this.store.ledgerAdd(target.id, job.itemKey, sent?.id ?? null, false);
            result = { status: "sent", messageId: sent?.id ?? null, gate: gate.note };
          }
        }
      } catch (err) {
        if (isTimeout(err)) {
          const found = await this.confirmFromHistory(job, target).catch(() => null);
          if (found) {
            await this.store.ledgerAdd(target.id, job.itemKey, found.id ?? null, false);
            result = { status: "sent", messageId: found.id ?? null, note: "confirmed-from-group-history-after-timeout" };
          } else {
            await this.store.ledgerAdd(target.id, job.itemKey, null, true);
            result = { status: "unknown", reason: "send-timed-out", detail: err.message };
          }
        } else {
          result = { status: "failed", reason: err.message };
        }
      }
      job.results.push({ group: target.name, id: target.id, ...result, at: (/* @__PURE__ */ new Date()).toISOString() });
      job.cursor = i + 1;
      await this.store.saveJob(job);
      this.log(`job ${job.id} ${i + 1}/${job.targets.length} ${target.name}: ${result.status}${result.reason ? ` (${result.reason})` : ""}`);
      if (result.status === "sent" && i < job.targets.length - 1) {
        await this.sleep(this.gap());
      }
    }
    const bad = job.results.some((r) => r.status === "failed");
    const unsure = job.results.some((r) => r.status === "unknown");
    job.status = bad || unsure ? "done_with_errors" : "done";
    await this.store.saveJob(job);
    return job;
  }
  async gate(job, target) {
    const needle = gateNeedle(job.item);
    if (!needle) return { blocked: false, note: "no-gate-needle" };
    let recent;
    try {
      recent = await this.waha.recentMessages(target.id, this.cfg.gateLookback ?? 30);
    } catch (err) {
      return { blocked: false, note: `history-unavailable: ${err.message}` };
    }
    const hit = recent.find((m) => normalizeText(m.body).includes(needle));
    if (hit) return { blocked: true, reason: "already-present-in-group" };
    return { blocked: false, note: `checked ${recent.length} recent messages` };
  }
  async confirmFromHistory(job, target) {
    const needle = gateNeedle(job.item);
    if (!needle) return null;
    const recent = await this.waha.recentMessages(target.id, 10);
    return recent.find((m) => m.fromMe !== false && normalizeText(m.body).includes(needle)) ?? null;
  }
  deliver(job, target) {
    const item = job.item;
    if (item.kind === "text") return this.waha.sendText(target.id, { text: item.text });
    if (item.kind === "link") {
      const text = item.text.includes(item.url) ? item.text : `${item.text}
${item.url}`;
      return this.waha.sendText(target.id, { text, linkPreview: true, highQualityPreview: true });
    }
    if (item.kind === "document") {
      return this.waha.sendFile(target.id, { url: item.url, fileName: item.fileName, mimetype: item.mimetype, caption: item.caption });
    }
    if (item.kind === "poll") {
      return this.waha.sendPoll(target.id, { question: item.question, options: item.options, selectableCount: item.selectableCount ?? 1 });
    }
    throw new Error(`unknown item kind: ${item.kind}`);
  }
};

// src/app.js
function safeEqual(a, b) {
  const ab = Buffer.from(String(a));
  const bb = Buffer.from(String(b));
  if (ab.length !== bb.length) return false;
  return crypto2.timingSafeEqual(ab, bb);
}
var asList = (v) => Array.isArray(v) ? v : v == null ? [] : [v];
function createApp({ waha: waha2, store: store2, cfg: cfg2, queue: queue2, log: log2 = () => {
} }) {
  const app = express();
  app.use(express.json({ limit: "1mb" }));
  const startedAt = Date.now();
  const requireToken = (req, res, next) => {
    if (!cfg2.apiToken) return res.status(503).json({ error: "API_TOKEN is not configured on the server" });
    const header = req.get("authorization") ?? "";
    const token = header.startsWith("Bearer ") ? header.slice(7) : req.get("x-api-token") ?? "";
    if (!token || !safeEqual(token, cfg2.apiToken)) return res.status(401).json({ error: "unauthorized" });
    next();
  };
  let healthCache = { at: 0, value: null };
  const wahaStatus = async () => {
    if (Date.now() - healthCache.at < 1e4) return healthCache.value;
    const value = await waha2.status();
    healthCache = { at: Date.now(), value };
    return value;
  };
  app.get("/health", async (_req, res) => {
    const status = await wahaStatus();
    res.json({
      ok: true,
      service: "studentup-wa-api",
      uptimeSeconds: Math.round((Date.now() - startedAt) / 1e3),
      whatsapp: status
    });
  });
  app.get("/", (_req, res) => {
    res.json({
      service: "studentup-wa-api",
      endpoints: {
        "GET /health": "no auth: service and WhatsApp session state",
        "POST /send/text": "Bearer auth: { groups: [exact group names], text, dryRun? }",
        "POST /send/link": "Bearer auth: { groups, url, text, dryRun? }",
        "POST /send/document": "Bearer auth: { groups, url, fileName, mimetype?, caption?, dryRun? }",
        "POST /send/poll": "Bearer auth: { groups, question, options, selectableCount?, dryRun? }",
        "GET /groups": "Bearer auth: live group list (exact names)",
        "GET /jobs/:id": "Bearer auth: per-group result of a batch",
        "GET /pair?pin=NNNNNN": "pairing page (QR) for the phone that will link",
        "POST /pair/code": "Bearer auth: { phone } -> pairing code to type on the phone"
      }
    });
  });
  const ensurePin = async () => {
    let pin = await store2.kvGet("pair_pin");
    if (!pin) {
      pin = String(crypto2.randomInt(1e5, 999999));
      await store2.kvSet("pair_pin", pin);
    }
    return pin;
  };
  const pinOk = async (pin) => {
    const stored = await ensurePin();
    return pin && safeEqual(String(pin), String(stored));
  };
  app.get("/pair", async (req, res) => {
    if (!await pinOk(req.query.pin)) return res.status(401).send("Wrong or missing PIN.");
    const status = await wahaStatus();
    res.type("html").send(`<!doctype html><html><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>StudentUp WhatsApp - pair this phone</title>
<style>body{font-family:system-ui,sans-serif;max-width:520px;margin:24px auto;padding:0 16px;line-height:1.5}
img{width:280px;height:280px;image-rendering:pixelated;border:1px solid #ddd;border-radius:8px}
code{background:#f4f4f4;padding:2px 6px;border-radius:4px}.muted{color:#666;font-size:14px}</style>
<meta http-equiv="refresh" content="6"></head><body>
<h2>Link this phone</h2>
<p class="muted">Session status: <b>${status.reachable ? status.status : "WAHA unreachable"}</b></p>
<img src="/pair/qr.png?pin=${encodeURIComponent(req.query.pin)}" alt="QR code">
<p>On the phone: WhatsApp &rarr; <b>Settings</b> &rarr; <b>Linked devices</b> &rarr; <b>Link a device</b>, then scan this code.</p>
<p class="muted">Prefer a code? Use the pairing-code step instead. This page refreshes every 6 seconds; the QR expires about 60 seconds after it is generated.</p>
</body></html>`);
  });
  app.get("/pair/qr.png", async (req, res) => {
    if (!await pinOk(req.query.pin)) return res.status(401).send("Wrong or missing PIN.");
    try {
      const dataUrl = await waha2.qrImage();
      const b64 = dataUrl.split(",")[1] ?? "";
      res.type("png").send(Buffer.from(b64, "base64"));
    } catch (err) {
      res.status(502).send(`Could not read the QR from WhatsApp: ${err.message}`);
    }
  });
  app.post("/pair/code", requireToken, async (req, res) => {
    const phone = String(req.body?.phone ?? "").replace(/[^\d]/g, "");
    if (phone.length < 10) return res.status(400).json({ error: "phone must be the full international number, digits only" });
    try {
      const code = await waha2.requestPairingCode(phone);
      if (!code) return res.status(502).json({ error: "WhatsApp did not return a pairing code" });
      res.json({ code, howTo: "On the phone: WhatsApp > Settings > Linked devices > Link a device > Link with phone number instead, then type this code." });
    } catch (err) {
      res.status(502).json({ error: err.message });
    }
  });
  app.get("/pair/pin", requireToken, async (_req, res) => {
    res.json({ pin: await ensurePin() });
  });
  app.get("/groups", requireToken, async (req, res) => {
    try {
      const groups = await waha2.groups();
      const q = String(req.query.q ?? "").trim().toLowerCase();
      const list = q ? groups.filter((g) => g.name.toLowerCase().includes(q)) : groups;
      res.json({ count: list.length, groups: list });
    } catch (err) {
      res.status(502).json({ error: err.message });
    }
  });
  app.get("/groups/:name/recent", requireToken, async (req, res) => {
    try {
      const groups = await waha2.groups();
      const { targets, problems } = resolveTargets(groups, req.params.name);
      if (problems.length) return res.status(404).json({ error: "group-resolution", problems });
      const limit = Math.min(Number(req.query.limit ?? 20), 100);
      const messages = await waha2.recentMessages(targets[0].id, limit);
      res.json({ group: targets[0], count: messages.length, messages });
    } catch (err) {
      res.status(502).json({ error: err.message });
    }
  });
  const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
  const waitForGroups = async () => {
    const deadline = Date.now() + (cfg2.groupsWaitMs ?? 9e4);
    let lastError = null;
    let attempt = 0;
    for (; ; ) {
      attempt += 1;
      try {
        const list = await waha2.groups();
        if (list.length) {
          if (attempt > 1) log2(`group list ready after ${attempt} attempts (${list.length} groups)`);
          return { groups: list, error: null, attempts: attempt };
        }
      } catch (err) {
        lastError = err;
      }
      if (Date.now() >= deadline) {
        return { groups: [], error: lastError, attempts: attempt };
      }
      await sleep(cfg2.groupsPollMs ?? 5e3);
    }
  };
  const startJob = async (req, res, kind, item, groups) => {
    const names = asList(groups).map((g) => String(g).trim()).filter(Boolean);
    if (!names.length) return res.status(400).json({ error: "groups is required (exact group name, or a list of them)" });
    const waited = await waitForGroups();
    const all = waited.groups;
    if (!all.length) {
      return res.status(503).json({
        error: "group-list-empty",
        message: "WhatsApp has not returned the group list yet (a cold start takes a minute or two). Nothing was sent; retry shortly.",
        attempts: waited.attempts,
        lastError: waited.error ? waited.error.message : null
      });
    }
    const { targets, problems } = resolveTargets(all, names);
    if (problems.length) {
      return res.status(400).json({ error: "group-resolution", problems });
    }
    const job = {
      id: crypto2.randomUUID(),
      kind,
      item,
      itemKey: itemKeyFor(item),
      targets,
      cursor: 0,
      results: [],
      status: "queued",
      dryRun: Boolean(req.body?.dryRun),
      force: Boolean(req.body?.force),
      createdAt: (/* @__PURE__ */ new Date()).toISOString()
    };
    await store2.saveJob(job);
    queue2.enqueue(job).catch((err) => log2(`job ${job.id} crashed: ${err.message}`));
    res.status(202).json({
      jobId: job.id,
      status: job.dryRun ? "dry-run-queued" : "queued",
      groups: targets.map((t) => t.name),
      gapSeconds: [Math.round(cfg2.minGapMs / 1e3), Math.round(cfg2.maxGapMs / 1e3)],
      checkUrl: `/jobs/${job.id}`
    });
  };
  app.post("/send/text", requireToken, async (req, res) => {
    const text = String(req.body?.text ?? "").trim();
    if (!text) return res.status(400).json({ error: "text is required" });
    return startJob(req, res, "text", { kind: "text", text }, req.body?.groups);
  });
  app.post("/send/link", requireToken, async (req, res) => {
    const url = String(req.body?.url ?? "").trim();
    const text = String(req.body?.text ?? "").trim();
    if (!/^https?:\/\//i.test(url)) return res.status(400).json({ error: "url must start with http(s)://" });
    if (!text) return res.status(400).json({ error: "text is required" });
    return startJob(req, res, "link", { kind: "link", url, text }, req.body?.groups);
  });
  app.post("/send/document", requireToken, async (req, res) => {
    const url = String(req.body?.url ?? "").trim();
    if (!/^https?:\/\//i.test(url)) return res.status(400).json({ error: "url must start with http(s)://" });
    const item = {
      kind: "document",
      url,
      fileName: req.body?.fileName ? String(req.body.fileName) : void 0,
      mimetype: req.body?.mimetype ? String(req.body.mimetype) : void 0,
      caption: req.body?.caption ? String(req.body.caption) : void 0
    };
    return startJob(req, res, "document", item, req.body?.groups);
  });
  app.post("/send/poll", requireToken, async (req, res) => {
    const question = String(req.body?.question ?? "").trim();
    const options = asList(req.body?.options).map((o) => String(o).trim()).filter(Boolean);
    if (!question) return res.status(400).json({ error: "question is required" });
    if (options.length < 2) return res.status(400).json({ error: "at least two options are required" });
    const item = { kind: "poll", question, options, selectableCount: Number(req.body?.selectableCount ?? 1) };
    return startJob(req, res, "poll", item, req.body?.groups);
  });
  app.get("/jobs", requireToken, async (_req, res) => {
    res.json({ jobs: await store2.listJobs(25) });
  });
  app.get("/jobs/:id", requireToken, async (req, res) => {
    const job = await store2.getJob(req.params.id);
    if (!job) return res.status(404).json({ error: "no such job" });
    res.json({ job });
  });
  return app;
}

// src/store.js
import pg from "pg";
var MemoryStore = class {
  constructor() {
    this.kind = "memory";
    this.ledger = /* @__PURE__ */ new Map();
    this.jobs = /* @__PURE__ */ new Map();
    this.kv = /* @__PURE__ */ new Map();
  }
  async init() {
  }
  async close() {
  }
  async ledgerHas(groupId2, itemKey) {
    return this.ledger.has(`${groupId2}|${itemKey}`);
  }
  async ledgerStatus(groupId2, itemKey) {
    const row = this.ledger.get(`${groupId2}|${itemKey}`);
    if (!row) return null;
    return row.unconfirmed ? "unconfirmed" : "sent";
  }
  async ledgerAdd(groupId2, itemKey, messageId, unconfirmed = false) {
    this.ledger.set(`${groupId2}|${itemKey}`, { messageId, unconfirmed, at: (/* @__PURE__ */ new Date()).toISOString() });
  }
  async saveJob(job) {
    this.jobs.set(job.id, structuredClone(job));
    return job;
  }
  async getJob(id) {
    return this.jobs.get(id) ?? null;
  }
  async listJobs(limit = 25) {
    return [...this.jobs.values()].sort((a, b) => String(b.createdAt).localeCompare(String(a.createdAt))).slice(0, limit);
  }
  async resumableJobs() {
    return [...this.jobs.values()].filter((j) => j.status === "queued" || j.status === "running");
  }
  async kvGet(key) {
    return this.kv.get(key) ?? null;
  }
  async kvSet(key, value) {
    this.kv.set(key, value);
  }
};
var PgStore = class {
  constructor(connectionString) {
    this.kind = "postgres";
    this.pool = new pg.Pool({ connectionString, max: 3, ssl: { rejectUnauthorized: false } });
  }
  async init() {
    await this.pool.query(`
      create table if not exists su_ledger (
        group_id text not null,
        item_key text not null,
        message_id text,
        sent_at timestamptz not null default now(),
        primary key (group_id, item_key)
      );
      create table if not exists su_jobs (
        id text primary key,
        kind text not null,
        item jsonb not null,
        item_key text not null,
        targets jsonb not null,
        cursor int not null default 0,
        results jsonb not null default '[]'::jsonb,
        status text not null default 'queued',
        dry_run boolean not null default false,
        created_at timestamptz not null default now(),
        updated_at timestamptz not null default now()
      );
      create table if not exists su_kv (
        key text primary key,
        value jsonb not null
      );
      alter table su_ledger add column if not exists unconfirmed boolean not null default false;
    `);
  }
  async close() {
    await this.pool.end();
  }
  async ledgerHas(groupId2, itemKey) {
    const r = await this.pool.query("select 1 from su_ledger where group_id=$1 and item_key=$2", [groupId2, itemKey]);
    return r.rowCount > 0;
  }
  async ledgerStatus(groupId2, itemKey) {
    const r = await this.pool.query("select unconfirmed from su_ledger where group_id=$1 and item_key=$2", [groupId2, itemKey]);
    if (!r.rowCount) return null;
    return r.rows[0].unconfirmed ? "unconfirmed" : "sent";
  }
  async ledgerAdd(groupId2, itemKey, messageId, unconfirmed = false) {
    await this.pool.query(
      `insert into su_ledger (group_id, item_key, message_id, unconfirmed) values ($1,$2,$3,$4)
       on conflict (group_id, item_key) do update set unconfirmed=excluded.unconfirmed, message_id=coalesce(excluded.message_id, su_ledger.message_id)`,
      [groupId2, itemKey, messageId ?? null, Boolean(unconfirmed)]
    );
  }
  async saveJob(job) {
    await this.pool.query(
      `insert into su_jobs (id, kind, item, item_key, targets, cursor, results, status, dry_run, created_at, updated_at)
       values ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10, now())
       on conflict (id) do update set cursor=$6, results=$7, status=$8, updated_at=now()`,
      [
        job.id,
        job.kind,
        JSON.stringify(job.item),
        job.itemKey,
        JSON.stringify(job.targets),
        job.cursor,
        JSON.stringify(job.results),
        job.status,
        Boolean(job.dryRun),
        job.createdAt
      ]
    );
    return job;
  }
  rowToJob(row) {
    return {
      id: row.id,
      kind: row.kind,
      item: row.item,
      itemKey: row.item_key,
      targets: row.targets,
      cursor: row.cursor,
      results: row.results,
      status: row.status,
      dryRun: row.dry_run,
      createdAt: row.created_at instanceof Date ? row.created_at.toISOString() : row.created_at
    };
  }
  async getJob(id) {
    const r = await this.pool.query("select * from su_jobs where id=$1", [id]);
    return r.rowCount ? this.rowToJob(r.rows[0]) : null;
  }
  async listJobs(limit = 25) {
    const r = await this.pool.query("select * from su_jobs order by created_at desc limit $1", [limit]);
    return r.rows.map((row) => this.rowToJob(row));
  }
  async resumableJobs() {
    const r = await this.pool.query("select * from su_jobs where status in ('queued','running') order by created_at asc");
    return r.rows.map((row) => this.rowToJob(row));
  }
  async kvGet(key) {
    const r = await this.pool.query("select value from su_kv where key=$1", [key]);
    return r.rowCount ? r.rows[0].value : null;
  }
  async kvSet(key, value) {
    await this.pool.query(
      "insert into su_kv (key, value) values ($1,$2) on conflict (key) do update set value=$2",
      [key, JSON.stringify(value)]
    );
  }
};
function createStore({ databaseUrl }) {
  return databaseUrl ? new PgStore(databaseUrl) : new MemoryStore();
}

// src/waha.js
function groupId(g) {
  if (!g) return null;
  if (typeof g.id === "string") return g.id;
  return g.id?._serialized ?? g.id?.id ?? null;
}
function groupName(g) {
  if (!g) return "";
  return g.name ?? g.subject ?? g.groupMetadata?.subject ?? "";
}
function groupSize(g) {
  const p = g.participants ?? g.groupMetadata?.participants;
  return Array.isArray(p) ? p.length : null;
}
function normalizeGroup(g) {
  return { id: groupId(g), name: groupName(g), size: groupSize(g) };
}
var Waha = class {
  constructor({ url, apiKey, session = "default", fetchImpl = globalThis.fetch, timeoutMs = 6e4, sendTimeoutMs = 3e5 }) {
    this.url = String(url || "").replace(/\/+$/, "");
    this.apiKey = apiKey;
    this.session = session;
    this.fetchImpl = fetchImpl;
    this.timeoutMs = timeoutMs;
    this.sendTimeoutMs = sendTimeoutMs;
  }
  async request(path, { method = "GET", body, timeoutMs } = {}) {
    const res = await this.fetchImpl(`${this.url}${path}`, {
      method,
      headers: { "X-Api-Key": this.apiKey, "Content-Type": "application/json" },
      body: body === void 0 ? void 0 : JSON.stringify(body),
      signal: AbortSignal.timeout(timeoutMs ?? this.timeoutMs)
    });
    const text = await res.text();
    let json = null;
    try {
      json = text ? JSON.parse(text) : null;
    } catch {
    }
    if (!res.ok) {
      const err = new Error(`WAHA ${method} ${path} -> ${res.status}: ${(text || "").slice(0, 400)}`);
      err.status = res.status;
      throw err;
    }
    return json;
  }
  s(path) {
    return `/api/${encodeURIComponent(this.session)}${path}`;
  }
  async ensureSession() {
    try {
      await this.request(`/api/sessions/${encodeURIComponent(this.session)}`);
      return { existed: true };
    } catch (err) {
      if (err.status !== 404) throw err;
    }
    await this.request("/api/sessions", {
      method: "POST",
      body: { name: this.session, start: true, config: { noweb: { store: { enabled: true, fullSync: false } } } }
    });
    return { existed: false };
  }
  async status() {
    try {
      const s = await this.request(`/api/sessions/${encodeURIComponent(this.session)}`);
      return { reachable: true, status: s?.status ?? "UNKNOWN", me: s?.me ?? null };
    } catch (err) {
      return { reachable: false, error: err.message, status: err.status ?? null };
    }
  }
  async groups() {
    const r = await this.request(this.s("/groups"));
    const list = Array.isArray(r) ? r : r?.data ?? Object.values(r ?? {});
    return list.map(normalizeGroup).filter((g) => g.id);
  }
  async recentMessages(chatId, limit = 30) {
    const r = await this.request(
      this.s(`/chats/${encodeURIComponent(chatId)}/messages?limit=${limit}&downloadMedia=false`)
    );
    const list = Array.isArray(r) ? r : r?.data ?? [];
    return list.map((m) => ({
      id: m.id ?? null,
      body: m.body ?? m.text ?? "",
      from: m.from ?? null,
      fromMe: Boolean(m.fromMe),
      timestamp: m.timestamp ?? null
    }));
  }
  sendText(chatId, { text, linkPreview = true, highQualityPreview = true }) {
    return this.request("/api/sendText", {
      method: "POST",
      body: {
        session: this.session,
        chatId,
        text,
        linkPreview,
        linkPreviewHighQuality: highQualityPreview
      },
      timeoutMs: this.sendTimeoutMs
    });
  }
  sendFile(chatId, { url, fileName, mimetype, caption }) {
    const file = { url };
    if (fileName) file.filename = fileName;
    if (mimetype) file.mimetype = mimetype;
    return this.request("/api/sendFile", {
      method: "POST",
      body: { session: this.session, chatId, file, caption: caption ?? void 0 },
      timeoutMs: this.sendTimeoutMs
    });
  }
  sendPoll(chatId, { question, options, selectableCount = 1 }) {
    return this.request("/api/sendPoll", {
      method: "POST",
      body: { session: this.session, chatId, poll: { name: question, options, multipleAnswers: selectableCount > 1, selectableCount } },
      timeoutMs: this.sendTimeoutMs
    });
  }
  async requestPairingCode(phoneNumber) {
    const r = await this.request(this.s("/auth/request-code"), { method: "POST", body: { phoneNumber } });
    return r?.code ?? r?.pairingCode ?? null;
  }
  async qrImage() {
    const res = await this.fetchImpl(`${this.url}${this.s("/auth/qr")}`, {
      headers: { "X-Api-Key": this.apiKey, Accept: "image/png" },
      signal: AbortSignal.timeout(this.timeoutMs)
    });
    if (!res.ok) throw new Error(`WAHA QR -> ${res.status}`);
    const buf = Buffer.from(await res.arrayBuffer());
    return `data:image/png;base64,${buf.toString("base64")}`;
  }
  async logout() {
    return this.request(`/api/sessions/${encodeURIComponent(this.session)}/logout`, { method: "POST" });
  }
};

// src/server.js
import crypto3 from "node:crypto";
var cfg = {
  port: Number(process.env.PORT || 3e3),
  apiToken: process.env.API_TOKEN || "",
  wahaUrl: process.env.WAHA_URL || "",
  wahaApiKey: process.env.WAHA_API_KEY || "",
  session: process.env.WAHA_SESSION || "default",
  databaseUrl: process.env.DATABASE_URL || "",
  minGapMs: Number(process.env.MIN_GAP_MS ?? 3e4),
  maxGapMs: Number(process.env.MAX_GAP_MS ?? 4e4),
  gateLookback: Number(process.env.GATE_LOOKBACK ?? 30),
  groupsWaitMs: Number(process.env.GROUPS_WAIT_MS ?? 9e4),
  groupsPollMs: Number(process.env.GROUPS_POLL_MS ?? 5e3)
};
var log = (...args) => console.log((/* @__PURE__ */ new Date()).toISOString(), ...args);
var store = createStore({ databaseUrl: cfg.databaseUrl });
var waha = new Waha({ url: cfg.wahaUrl, apiKey: cfg.wahaApiKey, session: cfg.session });
var queue = new SendQueue({ store, waha, cfg, log });
async function main() {
  if (!cfg.apiToken) log("WARNING: API_TOKEN is not set; authenticated endpoints will refuse every request");
  if (!cfg.wahaUrl) log("WARNING: WAHA_URL is not set; WhatsApp calls will fail");
  await store.init();
  let pin = await store.kvGet("pair_pin");
  if (!pin) {
    pin = String(crypto3.randomInt(1e5, 999999));
    await store.kvSet("pair_pin", pin);
  }
  log(`pairing PIN: ${pin} (open /pair?pin=${pin})`);
  try {
    const s = await waha.ensureSession();
    log(`WAHA session "${cfg.session}" ${s.existed ? "already exists" : "created"}`);
  } catch (err) {
    log(`could not create/read the WAHA session yet: ${err.message}`);
  }
  for (const job of await store.resumableJobs()) {
    log(`resuming job ${job.id} at ${job.cursor}/${job.targets.length}`);
    queue.enqueue(job).catch((err) => log(`job ${job.id} crashed: ${err.message}`));
  }
  const app = createApp({ waha, store, cfg, queue, log });
  app.listen(cfg.port, () => log(`studentup-wa-api listening on ${cfg.port}`));
}
main().catch((err) => {
  console.error("fatal:", err);
  process.exit(1);
});
