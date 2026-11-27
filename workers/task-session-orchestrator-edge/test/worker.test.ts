import assert from "node:assert/strict";
import { describe, it, beforeEach } from "node:test";
import { DatabaseSync } from "node:sqlite";
import { createApp } from "../src/index.ts";
import { TaskSessionDO } from "../src/durable-object.ts";
import { clearJwksCache } from "../src/auth.ts";
import type { Env } from "../src/types.ts";

function base64UrlEncode(data: Uint8Array): string {
  return Buffer.from(data)
    .toString("base64")
    .replace(/\+/g, "-")
    .replace(/\//g, "_")
    .replace(/=+$/g, "");
}

function createSqliteStorageAdapter() {
  const db = new DatabaseSync(":memory:");
  const sql = {
    exec(query: string, ...bindings: unknown[]) {
      const stmt = db.prepare(query);
      const trimmed = query.trim().toUpperCase();
      if (trimmed.startsWith("SELECT")) {
        const rows = stmt.all(...(bindings as never[])) as Record<string, unknown>[];
        return {
          toArray: () => rows,
          one: () => rows[0],
        };
      }
      stmt.run(...(bindings as never[]));
      return {
        toArray: () => [],
        one: () => undefined,
      };
    },
  };
  return { sql } as unknown as DurableObjectStorage;
}

function createTestEnv(jwksJson: Record<string, unknown>, schedulerToken = "sched-secret") {
  const storage = createSqliteStorageAdapter();
  const state = { storage } as unknown as DurableObjectState;
  const env: Env = {
    TASK_SESSIONS: {} as DurableObjectNamespace,
    ACCOUNTS_JWKS_URL: "https://accounts.test/.well-known/jwks.json",
    TASK_SCHEDULER_TOKEN: schedulerToken,
  };
  const doInstance = new TaskSessionDO(state, env);
  env.TASK_SESSIONS = {
    idFromName: (name: string) => name as unknown as DurableObjectId,
    get: () => ({ fetch: (req: RequestInfo | URL, init?: RequestInit) => doInstance.fetch(new Request(req, init)) }) as unknown as DurableObjectStub,
  } as unknown as DurableObjectNamespace;

  const mockFetch: typeof fetch = async (input) => {
    const url = typeof input === "string" ? input : input instanceof URL ? input.toString() : input.url;
    if (url === env.ACCOUNTS_JWKS_URL) {
      return new Response(JSON.stringify(jwksJson), {
        status: 200,
        headers: { "content-type": "application/json" },
      });
    }
    return new Response("not found", { status: 404 });
  };

  return { app: createApp(mockFetch), env };
}

async function generateEd25519Token(kid: string, claims: Record<string, unknown>) {
  const kp = (await crypto.subtle.generateKey({ name: "Ed25519" }, true, ["sign", "verify"])) as CryptoKeyPair;
  const pubJwk = (await crypto.subtle.exportKey("jwk", kp.publicKey)) as unknown as { x?: string };
  const header = base64UrlEncode(new TextEncoder().encode(JSON.stringify({ alg: "EdDSA", typ: "JWT", kid })));
  const payload = base64UrlEncode(new TextEncoder().encode(JSON.stringify(claims)));
  const input = `${header}.${payload}`;
  const sig = new Uint8Array(await crypto.subtle.sign({ name: "Ed25519" }, kp.privateKey, new TextEncoder().encode(input)));
  return {
    token: `${input}.${base64UrlEncode(sig)}`,
    jwks: {
      keys: [{ kty: "OKP", crv: "Ed25519", kid, alg: "EdDSA", use: "sig", x: pubJwk.x }],
    },
  };
}

describe("task-session-orchestrator-edge", () => {
  beforeEach(() => {
    clearJwksCache();
  });

  it("serves /healthz and /readyz with Durable Object SQLite check", async () => {
    const { app, env } = createTestEnv({ keys: [] });

    const hz = await app.request("/healthz", {}, env);
    assert.equal(hz.status, 200);
    assert.deepEqual(await hz.json(), {
      status: "ok",
      runtime: "cloudflare-worker",
      service: "task-session-orchestrator",
    });

    const rz = await app.request("/readyz", {}, env);
    assert.equal(rz.status, 200);
    assert.deepEqual(await rz.json(), {
      status: "ready",
      storage: "durable-object-sqlite",
    });
  });

  it("enforces offline EdDSA JWKS verification and runs full task-session + scheduler lifecycle", async () => {
    const { token, jwks } = await generateEd25519Token("ed-k1", {
      sub: "user-42",
      email: "bob@svc.plus",
      exp: Math.floor(Date.now() / 1000) + 3600,
    });
    const { app, env } = createTestEnv(jwks, "sched-token-1");

    // Unauthenticated -> 401
    const unauth = await app.request("/api/v1/namespaces", {}, env);
    assert.equal(unauth.status, 401);

    const authHeaders = {
      authorization: `Bearer ${token}`,
      "content-type": "application/json",
    };

    // List namespaces -> includes default
    const nsResp = await app.request("/api/v1/namespaces", { headers: authHeaders }, env);
    assert.equal(nsResp.status, 200);
    const nsBody = (await nsResp.json()) as { namespaces: Array<{ id: string }> };
    assert.equal(nsBody.namespaces[0].id, "default");

    // Create session idempotently
    const s1 = await app.request(
      "/api/v1/namespaces/prod/sessions",
      {
        method: "POST",
        headers: authHeaders,
        body: JSON.stringify({ title: "Edge task", client_request_id: "sess-req-1" }),
      },
      env
    );
    assert.equal(s1.status, 201);
    const s1Body = (await s1.json()) as { session: { id: string } };
    const sessionId = s1Body.session.id;

    const s1Dup = await app.request(
      "/api/v1/namespaces/prod/sessions",
      {
        method: "POST",
        headers: authHeaders,
        body: JSON.stringify({ title: "Edge task", client_request_id: "sess-req-1" }),
      },
      env
    );
    assert.equal(s1Dup.status, 200);
    const s1DupBody = (await s1Dup.json()) as { session: { id: string } };
    assert.equal(s1DupBody.session.id, sessionId);

    // Post message -> monotonic seq=1 + queued run
    const msgResp = await app.request(
      `/api/v1/sessions/${sessionId}/messages`,
      {
        method: "POST",
        headers: authHeaders,
        body: JSON.stringify({ content: "Deploy service", client_request_id: "msg-1" }),
      },
      env
    );
    assert.equal(msgResp.status, 201);
    const msgBody = (await msgResp.json()) as { event: { seq: number }; run: { id: string; status: string } };
    assert.equal(msgBody.event.seq, 1);
    assert.equal(msgBody.run.status, "queued");

    // Scheduler auth guard
    const badClaim = await app.request(
      "/api/internal/task-scheduler/claim",
      { method: "POST", body: JSON.stringify({ worker_id: "w1" }) },
      env
    );
    assert.equal(badClaim.status, 401);

    const schedHeaders = {
      authorization: "Bearer sched-token-1",
      "content-type": "application/json",
    };

    // Claim run
    const claimResp = await app.request(
      "/api/internal/task-scheduler/claim",
      {
        method: "POST",
        headers: schedHeaders,
        body: JSON.stringify({ worker_id: "worker-edge-1", lease_seconds: 60 }),
      },
      env
    );
    assert.equal(claimResp.status, 200);
    const claimBody = (await claimResp.json()) as { run: { id: string; lease_token: string } };
    assert.equal(claimBody.run.id, msgBody.run.id);

    // Renew lease
    const renewResp = await app.request(
      `/api/internal/task-scheduler/runs/${claimBody.run.id}/renew`,
      {
        method: "POST",
        headers: schedHeaders,
        body: JSON.stringify({ worker_id: "worker-edge-1", lease_token: claimBody.run.lease_token, lease_seconds: 90 }),
      },
      env
    );
    assert.equal(renewResp.status, 200);

    // Append run event -> seq=2, completed
    const evResp = await app.request(
      `/api/internal/task-scheduler/runs/${claimBody.run.id}/events`,
      {
        method: "POST",
        headers: schedHeaders,
        body: JSON.stringify({
          worker_id: "worker-edge-1",
          lease_token: claimBody.run.lease_token,
          event_type: "assistant.message",
          run_status: "completed",
          client_request_id: "ev-run-1",
          payload: { ok: true },
        }),
      },
      env
    );
    assert.equal(evResp.status, 201);
    const evBody = (await evResp.json()) as { event: { seq: number }; run: { status: string } };
    assert.equal(evBody.event.seq, 2);
    assert.equal(evBody.run.status, "completed");

    // Idempotent event replay
    const evDup = await app.request(
      `/api/internal/task-scheduler/runs/${claimBody.run.id}/events`,
      {
        method: "POST",
        headers: schedHeaders,
        body: JSON.stringify({
          worker_id: "worker-edge-1",
          event_type: "assistant.message",
          client_request_id: "ev-run-1",
          payload: { ok: true },
        }),
      },
      env
    );
    assert.equal(evDup.status, 200);
    const evDupBody = (await evDup.json()) as { event: { seq: number } };
    assert.equal(evDupBody.event.seq, 2);

    // List events after_seq=1
    const listEv = await app.request(`/api/v1/sessions/${sessionId}/events?after_seq=1`, { headers: authHeaders }, env);
    assert.equal(listEv.status, 200);
    const listEvBody = (await listEv.json()) as { events: Array<{ seq: number }> };
    assert.equal(listEvBody.events.length, 1);
    assert.equal(listEvBody.events[0].seq, 2);
  });
});
