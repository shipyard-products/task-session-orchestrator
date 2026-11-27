import { Hono } from "hono";
import type {
  Env,
  NamespaceRecord,
  SessionEventRecord,
  SessionRecord,
  TaskRunRecord,
} from "./types.ts";

function newId(prefix: string): string {
  const bytes = new Uint8Array(12);
  crypto.getRandomValues(bytes);
  let hex = "";
  for (const b of bytes) {
    hex += b.toString(16).padStart(2, "0");
  }
  return `${prefix}_${hex}`;
}

function parseJsonObject(raw: unknown): Record<string, unknown> {
  if (typeof raw !== "string" || !raw) return {};
  try {
    const parsed = JSON.parse(raw);
    return parsed && typeof parsed === "object" && !Array.isArray(parsed)
      ? (parsed as Record<string, unknown>)
      : {};
  } catch {
    return {};
  }
}

function toJsonString(v: unknown): string {
  if (v && typeof v === "object") {
    return JSON.stringify(v);
  }
  return "{}";
}

function mapNamespace(row: Record<string, unknown>): NamespaceRecord {
  return {
    id: String(row.id),
    owner_id: String(row.owner_id),
    name: String(row.name),
    metadata: parseJsonObject(row.metadata_json),
    created_at: String(row.created_at),
    updated_at: String(row.updated_at),
  };
}

function mapSession(row: Record<string, unknown>): SessionRecord {
  const rec: SessionRecord = {
    id: String(row.id),
    namespace_id: String(row.namespace_id),
    owner_id: String(row.owner_id),
    title: String(row.title ?? ""),
    status: String(row.status ?? "idle"),
    metadata: parseJsonObject(row.metadata_json),
    last_seq: Number(row.last_seq ?? 0),
    created_at: String(row.created_at),
    updated_at: String(row.updated_at),
  };
  if (row.client_request_id) {
    rec.client_request_id = String(row.client_request_id);
  }
  return rec;
}

function mapEvent(row: Record<string, unknown>): SessionEventRecord {
  const rec: SessionEventRecord = {
    id: String(row.id),
    session_id: String(row.session_id),
    seq: Number(row.seq),
    event_type: String(row.event_type),
    payload: parseJsonObject(row.payload_json),
    created_at: String(row.created_at),
  };
  if (row.run_id) rec.run_id = String(row.run_id);
  if (row.client_request_id) rec.client_request_id = String(row.client_request_id);
  return rec;
}

function mapRun(row: Record<string, unknown>): TaskRunRecord {
  const rec: TaskRunRecord = {
    id: String(row.id),
    session_id: String(row.session_id),
    namespace_id: String(row.namespace_id),
    owner_id: String(row.owner_id),
    status: String(row.status),
    input: parseJsonObject(row.input_json),
    created_at: String(row.created_at),
    updated_at: String(row.updated_at),
  };
  if (row.client_request_id) rec.client_request_id = String(row.client_request_id);
  if (row.worker_id) rec.worker_id = String(row.worker_id);
  if (row.lease_token) rec.lease_token = String(row.lease_token);
  if (row.lease_expires_at) rec.lease_expires_at = String(row.lease_expires_at);
  return rec;
}

async function readJsonBody(req: Request): Promise<Record<string, unknown>> {
  const text = await req.text();
  if (!text.trim()) return {};
  return JSON.parse(text) as Record<string, unknown>;
}

export class TaskSessionDO implements DurableObject {
  private readonly sql: SqlStorage;
  private readonly app: Hono;
  private initialized = false;

  constructor(ctx: DurableObjectState, _env: Env) {
    this.sql = ctx.storage.sql;
    this.app = this.buildApp();
  }

  private ensureSchema(): void {
    if (this.initialized) return;
    this.sql.exec(`
      CREATE TABLE IF NOT EXISTS task_namespaces (
        owner_id TEXT NOT NULL,
        id TEXT NOT NULL,
        name TEXT NOT NULL,
        metadata_json TEXT NOT NULL DEFAULT '{}',
        created_at TEXT NOT NULL,
        updated_at TEXT NOT NULL,
        PRIMARY KEY (owner_id, id)
      )
    `);
    this.sql.exec(`
      CREATE TABLE IF NOT EXISTS task_sessions (
        id TEXT PRIMARY KEY,
        namespace_id TEXT NOT NULL,
        owner_id TEXT NOT NULL,
        title TEXT NOT NULL DEFAULT '',
        status TEXT NOT NULL DEFAULT 'idle',
        client_request_id TEXT,
        metadata_json TEXT NOT NULL DEFAULT '{}',
        last_seq INTEGER NOT NULL DEFAULT 0,
        created_at TEXT NOT NULL,
        updated_at TEXT NOT NULL,
        UNIQUE (owner_id, namespace_id, client_request_id)
      )
    `);
    this.sql.exec(`
      CREATE TABLE IF NOT EXISTS task_session_events (
        session_id TEXT NOT NULL,
        seq INTEGER NOT NULL,
        id TEXT NOT NULL,
        run_id TEXT,
        event_type TEXT NOT NULL,
        client_request_id TEXT,
        payload_json TEXT NOT NULL DEFAULT '{}',
        created_at TEXT NOT NULL,
        PRIMARY KEY (session_id, seq),
        UNIQUE (session_id, client_request_id)
      )
    `);
    this.sql.exec(`
      CREATE TABLE IF NOT EXISTS task_runs (
        id TEXT PRIMARY KEY,
        session_id TEXT NOT NULL,
        namespace_id TEXT NOT NULL,
        owner_id TEXT NOT NULL,
        status TEXT NOT NULL,
        client_request_id TEXT,
        input_json TEXT NOT NULL DEFAULT '{}',
        worker_id TEXT,
        lease_token TEXT,
        lease_expires_at TEXT,
        created_at TEXT NOT NULL,
        updated_at TEXT NOT NULL,
        UNIQUE (session_id, client_request_id)
      )
    `);
    this.initialized = true;
  }

  private ensureNamespace(ownerId: string, namespaceId: string, now: string): void {
    this.sql.exec(
      `INSERT OR IGNORE INTO task_namespaces (owner_id, id, name, metadata_json, created_at, updated_at)
       VALUES (?, ?, ?, '{}', ?, ?)`,
      ownerId,
      namespaceId,
      namespaceId,
      now,
      now
    );
  }

  private getSessionRow(sessionId: string): Record<string, unknown> | null {
    const rows = this.sql
      .exec(`SELECT * FROM task_sessions WHERE id = ?`, sessionId)
      .toArray() as Record<string, unknown>[];
    return rows.length > 0 ? rows[0] : null;
  }

  private appendEventInternal(
    sessionRow: Record<string, unknown>,
    runId: string | null,
    eventType: string,
    clientRequestId: string | null,
    payloadJson: string,
    now: string
  ): { event: SessionEventRecord; created: boolean } {
    const sessionId = String(sessionRow.id);
    if (clientRequestId) {
      const existing = this.sql
        .exec(
          `SELECT * FROM task_session_events WHERE session_id = ? AND client_request_id = ?`,
          sessionId,
          clientRequestId
        )
        .toArray() as Record<string, unknown>[];
      if (existing.length > 0) {
        return { event: mapEvent(existing[0]), created: false };
      }
    }

    const nextSeq = Number(sessionRow.last_seq ?? 0) + 1;
    const evId = newId("evt");
    this.sql.exec(
      `INSERT INTO task_session_events (session_id, seq, id, run_id, event_type, client_request_id, payload_json, created_at)
       VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
      sessionId,
      nextSeq,
      evId,
      runId,
      eventType,
      clientRequestId,
      payloadJson,
      now
    );
    this.sql.exec(
      `UPDATE task_sessions SET last_seq = ?, updated_at = ? WHERE id = ?`,
      nextSeq,
      now,
      sessionId
    );
    sessionRow.last_seq = nextSeq;
    sessionRow.updated_at = now;

    const event: SessionEventRecord = {
      id: evId,
      session_id: sessionId,
      seq: nextSeq,
      event_type: eventType,
      payload: parseJsonObject(payloadJson),
      created_at: now,
    };
    if (runId) event.run_id = runId;
    if (clientRequestId) event.client_request_id = clientRequestId;
    return { event, created: true };
  }

  private buildApp(): Hono {
    const app = new Hono();

    app.get("/_internal/readyz", (c) => {
      this.ensureSchema();
      this.sql.exec("SELECT 1 AS ok").toArray();
      return c.json({ status: "ready", storage: "durable-object-sqlite" }, 200);
    });

    app.get("/api/v1/namespaces", (c) => {
      this.ensureSchema();
      const ownerId = c.req.header("x-principal-sub") || "";
      const now = new Date().toISOString();
      this.ensureNamespace(ownerId, "default", now);
      const rows = this.sql
        .exec(`SELECT * FROM task_namespaces WHERE owner_id = ? ORDER BY id ASC`, ownerId)
        .toArray() as Record<string, unknown>[];
      return c.json({ namespaces: rows.map(mapNamespace) }, 200);
    });

    app.get("/api/v1/namespaces/:namespaceID/sessions", (c) => {
      this.ensureSchema();
      const ownerId = c.req.header("x-principal-sub") || "";
      const nsId = c.req.param("namespaceID");
      const rows = this.sql
        .exec(
          `SELECT * FROM task_sessions WHERE owner_id = ? AND namespace_id = ? ORDER BY created_at DESC`,
          ownerId,
          nsId
        )
        .toArray() as Record<string, unknown>[];
      return c.json({ sessions: rows.map(mapSession) }, 200);
    });

    const createSessionHandler = async (
      ownerId: string,
      namespaceOverride: string | null,
      req: Request
    ): Promise<{ body: Record<string, unknown>; status: 200 | 201 | 400 }> => {
      this.ensureSchema();
      let payload: Record<string, unknown>;
      try {
        payload = await readJsonBody(req);
      } catch (e) {
        return { body: { error: "invalid_json", message: String(e) }, status: 400 };
      }
      const nsId = (namespaceOverride || String(payload.namespace_id || "default")).trim() || "default";
      const title = String(payload.title || "").trim();
      const clientReqId = String(payload.client_request_id || "").trim() || null;
      const metaJson = toJsonString(payload.metadata);
      const now = new Date().toISOString();

      this.ensureNamespace(ownerId, nsId, now);

      if (clientReqId) {
        const existing = this.sql
          .exec(
            `SELECT * FROM task_sessions WHERE owner_id = ? AND namespace_id = ? AND client_request_id = ?`,
            ownerId,
            nsId,
            clientReqId
          )
          .toArray() as Record<string, unknown>[];
        if (existing.length > 0) {
          return { body: { session: mapSession(existing[0]), created: false }, status: 200 };
        }
      }

      const id = newId("sess");
      this.sql.exec(
        `INSERT INTO task_sessions (id, namespace_id, owner_id, title, status, client_request_id, metadata_json, last_seq, created_at, updated_at)
         VALUES (?, ?, ?, ?, 'idle', ?, ?, 0, ?, ?)`,
        id,
        nsId,
        ownerId,
        title,
        clientReqId,
        metaJson,
        now,
        now
      );
      const row = this.getSessionRow(id)!;
      return { body: { session: mapSession(row), created: true }, status: 201 };
    };

    app.post("/api/task-sessions", async (c) => {
      const ownerId = c.req.header("x-principal-sub") || "";
      const res = await createSessionHandler(ownerId, null, c.req.raw);
      return c.json(res.body, res.status);
    });

    app.post("/api/v1/namespaces/:namespaceID/sessions", async (c) => {
      const ownerId = c.req.header("x-principal-sub") || "";
      const res = await createSessionHandler(ownerId, c.req.param("namespaceID"), c.req.raw);
      return c.json(res.body, res.status);
    });

    const getSessionHandler = (ownerId: string, sessionId: string) => {
      this.ensureSchema();
      const row = this.getSessionRow(sessionId);
      if (!row) return { body: { error: "not_found" }, status: 404 as const };
      if (ownerId && String(row.owner_id) !== ownerId) {
        return { body: { error: "forbidden" }, status: 403 as const };
      }
      const events = this.sql
        .exec(`SELECT * FROM task_session_events WHERE session_id = ? ORDER BY seq ASC LIMIT 200`, sessionId)
        .toArray() as Record<string, unknown>[];
      const runs = this.sql
        .exec(`SELECT * FROM task_runs WHERE session_id = ? ORDER BY created_at ASC`, sessionId)
        .toArray() as Record<string, unknown>[];
      return {
        body: {
          session: mapSession(row),
          events: events.map(mapEvent),
          runs: runs.map(mapRun),
        },
        status: 200 as const,
      };
    };

    app.get("/api/task-sessions/:sessionID", (c) => {
      const res = getSessionHandler(c.req.header("x-principal-sub") || "", c.req.param("sessionID"));
      return c.json(res.body, res.status);
    });

    app.get("/api/v1/sessions/:sessionID", (c) => {
      const res = getSessionHandler(c.req.header("x-principal-sub") || "", c.req.param("sessionID"));
      return c.json(res.body, res.status);
    });

    app.get("/api/v1/sessions/:sessionID/events", (c) => {
      this.ensureSchema();
      const ownerId = c.req.header("x-principal-sub") || "";
      const sessionId = c.req.param("sessionID");
      const row = this.getSessionRow(sessionId);
      if (!row) return c.json({ error: "not_found" }, 404);
      if (ownerId && String(row.owner_id) !== ownerId) return c.json({ error: "forbidden" }, 403);

      const afterSeqRaw = c.req.query("after_seq");
      const limitRaw = c.req.query("limit");
      const afterSeq = afterSeqRaw ? Number.parseInt(afterSeqRaw, 10) : 0;
      const limit = limitRaw ? Math.min(Math.max(Number.parseInt(limitRaw, 10) || 200, 1), 500) : 200;
      if (Number.isNaN(afterSeq) || afterSeq < 0) {
        return c.json({ error: "invalid_after_seq" }, 400);
      }

      const events = this.sql
        .exec(
          `SELECT * FROM task_session_events WHERE session_id = ? AND seq > ? ORDER BY seq ASC LIMIT ?`,
          sessionId,
          afterSeq,
          limit
        )
        .toArray() as Record<string, unknown>[];
      return c.json({ events: events.map(mapEvent) }, 200);
    });

    app.post("/api/task-sessions/:sessionID/events", async (c) => {
      this.ensureSchema();
      const ownerId = c.req.header("x-principal-sub") || "";
      const sessionId = c.req.param("sessionID");
      const row = this.getSessionRow(sessionId);
      if (!row) return c.json({ error: "not_found" }, 404);
      if (ownerId && String(row.owner_id) !== ownerId) return c.json({ error: "forbidden" }, 403);

      let payload: Record<string, unknown>;
      try {
        payload = await readJsonBody(c.req.raw);
      } catch (e) {
        return c.json({ error: "invalid_json", message: String(e) }, 400);
      }
      const eventType = String(payload.event_type || "").trim();
      if (!eventType) return c.json({ error: "invalid_input", message: "event_type is required" }, 400);
      const runId = String(payload.run_id || "").trim() || null;
      const clientReqId = String(payload.client_request_id || "").trim() || null;
      const now = new Date().toISOString();

      const { event, created } = this.appendEventInternal(
        row,
        runId,
        eventType,
        clientReqId,
        toJsonString(payload.payload),
        now
      );
      return c.json({ event, created }, created ? 201 : 200);
    });

    app.post("/api/v1/sessions/:sessionID/messages", async (c) => {
      this.ensureSchema();
      const ownerId = c.req.header("x-principal-sub") || "";
      const sessionId = c.req.param("sessionID");
      const row = this.getSessionRow(sessionId);
      if (!row) return c.json({ error: "not_found" }, 404);
      if (ownerId && String(row.owner_id) !== ownerId) return c.json({ error: "forbidden" }, 403);

      let payload: Record<string, unknown>;
      try {
        payload = await readJsonBody(c.req.raw);
      } catch (e) {
        return c.json({ error: "invalid_json", message: String(e) }, 400);
      }
      const clientReqId = String(payload.client_request_id || "").trim() || null;

      if (clientReqId) {
        const existingRun = this.sql
          .exec(`SELECT * FROM task_runs WHERE session_id = ? AND client_request_id = ?`, sessionId, clientReqId)
          .toArray() as Record<string, unknown>[];
        if (existingRun.length > 0) {
          const existingEv = this.sql
            .exec(
              `SELECT * FROM task_session_events WHERE session_id = ? AND client_request_id = ?`,
              sessionId,
              clientReqId
            )
            .toArray() as Record<string, unknown>[];
          return c.json(
            {
              event: existingEv.length > 0 ? mapEvent(existingEv[0]) : null,
              run: mapRun(existingRun[0]),
              session: mapSession(row),
              created: false,
            },
            200
          );
        }
      }

      const now = new Date().toISOString();
      const role = String(payload.role || "user").trim() || "user";
      const msgPayload = JSON.stringify({
        role,
        content: String(payload.content ?? ""),
        metadata: payload.metadata && typeof payload.metadata === "object" ? payload.metadata : {},
      });

      const runId = newId("run");
      this.sql.exec(
        `INSERT INTO task_runs (id, session_id, namespace_id, owner_id, status, client_request_id, input_json, created_at, updated_at)
         VALUES (?, ?, ?, ?, 'queued', ?, ?, ?, ?)`,
        runId,
        sessionId,
        String(row.namespace_id),
        String(row.owner_id),
        clientReqId,
        msgPayload,
        now,
        now
      );
      this.sql.exec(`UPDATE task_sessions SET status = 'queued', updated_at = ? WHERE id = ?`, now, sessionId);
      row.status = "queued";

      const { event } = this.appendEventInternal(row, runId, "user.message", clientReqId, msgPayload, now);
      const runRows = this.sql.exec(`SELECT * FROM task_runs WHERE id = ?`, runId).toArray() as Record<string, unknown>[];
      return c.json(
        {
          event,
          run: mapRun(runRows[0]),
          session: mapSession(row),
          created: true,
        },
        201
      );
    });

    app.post("/api/v1/sessions/:sessionID/runs/:runID/cancel", (c) => {
      this.ensureSchema();
      const ownerId = c.req.header("x-principal-sub") || "";
      const sessionId = c.req.param("sessionID");
      const runId = c.req.param("runID");
      const row = this.getSessionRow(sessionId);
      if (!row) return c.json({ error: "not_found" }, 404);
      if (ownerId && String(row.owner_id) !== ownerId) return c.json({ error: "forbidden" }, 403);

      const runRows = this.sql
        .exec(`SELECT * FROM task_runs WHERE id = ? AND session_id = ?`, runId, sessionId)
        .toArray() as Record<string, unknown>[];
      if (runRows.length === 0) return c.json({ error: "not_found" }, 404);

      const now = new Date().toISOString();
      this.sql.exec(
        `UPDATE task_runs SET status = 'cancelled', lease_token = NULL, lease_expires_at = NULL, updated_at = ? WHERE id = ?`,
        now,
        runId
      );
      this.sql.exec(`UPDATE task_sessions SET status = 'cancelled', updated_at = ? WHERE id = ?`, now, sessionId);
      const { event } = this.appendEventInternal(
        row,
        runId,
        "run.cancelled",
        null,
        JSON.stringify({ run_id: runId, status: "cancelled" }),
        now
      );
      const updatedRun = this.sql.exec(`SELECT * FROM task_runs WHERE id = ?`, runId).toArray() as Record<string, unknown>[];
      return c.json({ run: mapRun(updatedRun[0]), event }, 200);
    });

    app.post("/api/internal/task-scheduler/claim", async (c) => {
      this.ensureSchema();
      let payload: Record<string, unknown>;
      try {
        payload = await readJsonBody(c.req.raw);
      } catch (e) {
        return c.json({ error: "invalid_json", message: String(e) }, 400);
      }
      const workerId = String(payload.worker_id || "").trim();
      if (!workerId) return c.json({ error: "invalid_input", message: "worker_id is required" }, 400);
      const nsFilter = String(payload.namespace_id || "").trim();
      const leaseSec = Math.min(Math.max(Number(payload.lease_seconds || 30), 1), 600);
      const now = new Date();
      const nowIso = now.toISOString();
      const expIso = new Date(now.getTime() + leaseSec * 1000).toISOString();

      const candidates = (
        nsFilter
          ? this.sql
              .exec(
                `SELECT * FROM task_runs
                 WHERE namespace_id = ?
                   AND (status = 'queued' OR (status IN ('claimed', 'running') AND lease_expires_at IS NOT NULL AND lease_expires_at < ?))
                 ORDER BY created_at ASC LIMIT 1`,
                nsFilter,
                nowIso
              )
              .toArray()
          : this.sql
              .exec(
                `SELECT * FROM task_runs
                 WHERE (status = 'queued' OR (status IN ('claimed', 'running') AND lease_expires_at IS NOT NULL AND lease_expires_at < ?))
                 ORDER BY created_at ASC LIMIT 1`,
                nowIso
              )
              .toArray()
      ) as Record<string, unknown>[];

      if (candidates.length === 0) {
        return c.json({ run: null }, 200);
      }
      const runId = String(candidates[0].id);
      const sessionId = String(candidates[0].session_id);
      const leaseToken = newId("lease");
      this.sql.exec(
        `UPDATE task_runs SET status = 'claimed', worker_id = ?, lease_token = ?, lease_expires_at = ?, updated_at = ? WHERE id = ?`,
        workerId,
        leaseToken,
        expIso,
        nowIso,
        runId
      );
      this.sql.exec(`UPDATE task_sessions SET status = 'running', updated_at = ? WHERE id = ?`, nowIso, sessionId);
      const updated = this.sql.exec(`SELECT * FROM task_runs WHERE id = ?`, runId).toArray() as Record<string, unknown>[];
      return c.json({ run: mapRun(updated[0]) }, 200);
    });

    app.post("/api/internal/task-scheduler/runs/:runID/renew", async (c) => {
      this.ensureSchema();
      let payload: Record<string, unknown>;
      try {
        payload = await readJsonBody(c.req.raw);
      } catch (e) {
        return c.json({ error: "invalid_json", message: String(e) }, 400);
      }
      const runId = c.req.param("runID");
      const rows = this.sql.exec(`SELECT * FROM task_runs WHERE id = ?`, runId).toArray() as Record<string, unknown>[];
      if (rows.length === 0) return c.json({ error: "not_found" }, 404);
      const run = rows[0];
      const status = String(run.status);
      if (status === "cancelled" || status === "completed" || status === "failed") {
        return c.json({ error: "conflict", message: "run is terminal" }, 409);
      }
      const leaseToken = String(payload.lease_token || "").trim();
      const workerId = String(payload.worker_id || "").trim();
      if (leaseToken && String(run.lease_token || "") !== leaseToken) {
        return c.json({ error: "conflict", message: "lease mismatch" }, 409);
      }
      if (workerId && String(run.worker_id || "") !== workerId) {
        return c.json({ error: "conflict", message: "worker mismatch" }, 409);
      }
      const leaseSec = Math.min(Math.max(Number(payload.lease_seconds || 30), 1), 600);
      const now = new Date();
      const nowIso = now.toISOString();
      const expIso = new Date(now.getTime() + leaseSec * 1000).toISOString();
      this.sql.exec(`UPDATE task_runs SET lease_expires_at = ?, updated_at = ? WHERE id = ?`, expIso, nowIso, runId);
      const updated = this.sql.exec(`SELECT * FROM task_runs WHERE id = ?`, runId).toArray() as Record<string, unknown>[];
      return c.json({ run: mapRun(updated[0]) }, 200);
    });

    app.post("/api/internal/task-scheduler/runs/:runID/events", async (c) => {
      this.ensureSchema();
      let payload: Record<string, unknown>;
      try {
        payload = await readJsonBody(c.req.raw);
      } catch (e) {
        return c.json({ error: "invalid_json", message: String(e) }, 400);
      }
      const runId = c.req.param("runID");
      const runRows = this.sql.exec(`SELECT * FROM task_runs WHERE id = ?`, runId).toArray() as Record<string, unknown>[];
      if (runRows.length === 0) return c.json({ error: "not_found" }, 404);
      const run = runRows[0];

      const leaseToken = String(payload.lease_token || "").trim();
      if (leaseToken && run.lease_token && String(run.lease_token) !== leaseToken) {
        return c.json({ error: "conflict", message: "lease mismatch" }, 409);
      }
      const eventType = String(payload.event_type || "").trim();
      if (!eventType) return c.json({ error: "invalid_input", message: "event_type is required" }, 400);

      const sessionId = String(run.session_id);
      const sessionRow = this.getSessionRow(sessionId);
      if (!sessionRow) return c.json({ error: "not_found" }, 404);

      const clientReqId = String(payload.client_request_id || "").trim() || null;
      const now = new Date().toISOString();
      const { event, created } = this.appendEventInternal(
        sessionRow,
        runId,
        eventType,
        clientReqId,
        toJsonString(payload.payload),
        now
      );

      const runStatus = String(payload.run_status || "").trim();
      if (runStatus) {
        if (runStatus === "completed" || runStatus === "failed" || runStatus === "cancelled") {
          this.sql.exec(
            `UPDATE task_runs SET status = ?, lease_token = NULL, lease_expires_at = NULL, updated_at = ? WHERE id = ?`,
            runStatus,
            now,
            runId
          );
        } else {
          this.sql.exec(`UPDATE task_runs SET status = ?, updated_at = ? WHERE id = ?`, runStatus, now, runId);
        }
        this.sql.exec(`UPDATE task_sessions SET status = ?, updated_at = ? WHERE id = ?`, runStatus, now, sessionId);
      }
      const updatedRun = this.sql.exec(`SELECT * FROM task_runs WHERE id = ?`, runId).toArray() as Record<string, unknown>[];
      return c.json({ event, run: mapRun(updatedRun[0]), created }, created ? 201 : 200);
    });

    return app;
  }

  async fetch(request: Request): Promise<Response> {
    return this.app.fetch(request);
  }
}
