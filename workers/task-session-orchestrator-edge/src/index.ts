import { Hono } from "hono";
import { verifyBearerToken, verifySchedulerRequest } from "./auth.ts";
import { TaskSessionDO } from "./durable-object.ts";
import type { Env } from "./types.ts";

export { TaskSessionDO };

export function createApp(fetcher: typeof fetch = fetch): Hono<{ Bindings: Env }> {
  const app = new Hono<{ Bindings: Env }>();

  app.get("/healthz", (c) => {
    return c.json(
      {
        status: "ok",
        runtime: "cloudflare-worker",
        service: "task-session-orchestrator",
      },
      200
    );
  });

  app.get("/readyz", async (c) => {
    try {
      const stub = c.env.TASK_SESSIONS.get(c.env.TASK_SESSIONS.idFromName("global"));
      const resp = await stub.fetch("https://do.internal/_internal/readyz");
      if (!resp.ok) {
        return c.json({ status: "not_ready", storage: "durable-object-sqlite" }, 503);
      }
      return c.json({ status: "ready", storage: "durable-object-sqlite" }, 200);
    } catch (err) {
      return c.json(
        {
          status: "not_ready",
          storage: "durable-object-sqlite",
          error: err instanceof Error ? err.message : String(err),
        },
        503
      );
    }
  });

  const forwardToDO = async (req: Request, env: Env, extraHeaders?: Record<string, string>): Promise<Response> => {
    const stub = env.TASK_SESSIONS.get(env.TASK_SESSIONS.idFromName("global"));
    const headers = new Headers(req.headers);
    if (extraHeaders) {
      for (const [k, v] of Object.entries(extraHeaders)) {
        headers.set(k, v);
      }
    }
    const init: RequestInit = {
      method: req.method,
      headers,
    };
    if (req.method !== "GET" && req.method !== "HEAD") {
      init.body = await req.arrayBuffer();
    }
    return stub.fetch(new Request(req.url, init));
  };

  app.all("/api/internal/task-scheduler/*", async (c) => {
    if (!verifySchedulerRequest(c.req.raw.headers, c.env)) {
      return c.json({ error: "unauthorized", message: "invalid task scheduler token" }, 401);
    }
    return forwardToDO(c.req.raw, c.env);
  });

  const userAuthForward = async (c: { req: { raw: Request }; env: Env; json: (body: unknown, status?: 401) => Response }) => {
    try {
      const principal = await verifyBearerToken(c.req.raw.headers.get("authorization"), c.env, fetcher);
      return forwardToDO(c.req.raw, c.env, {
        "x-principal-sub": principal.sub,
        "x-principal-email": principal.email || "",
      });
    } catch (err) {
      return c.json(
        {
          error: "unauthorized",
          message: err instanceof Error ? err.message : String(err),
        },
        401
      );
    }
  };

  app.all("/api/task-sessions", userAuthForward);
  app.all("/api/task-sessions/*", userAuthForward);
  app.all("/api/v1/*", userAuthForward);

  return app;
}

const app = createApp();

export default {
  fetch: app.fetch,
};
