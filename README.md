# task-session-orchestrator

Dual-form microservice for task session orchestration:

- **Form B (Primary — Edge)**: Cloudflare Worker (Free plan) + SQLite Durable Objects (`workers/task-session-orchestrator-edge/`).
- **Form A (Cold-Standby Fallback — K3s `replicas: 0`)**: Go 1.25 HTTP service (`cmd/task-session-orchestrator/`) with in-memory store and optional PostgreSQL persistence.

## Endpoints

### Health & Readiness
- `GET /healthz`
- `GET /readyz`

### User API (Bearer JWT verified offline via `ACCOUNTS_JWKS_URL`)
- `POST /api/task-sessions`
- `GET /api/task-sessions/:sessionID`
- `POST /api/task-sessions/:sessionID/events`
- `GET /api/v1/namespaces`
- `GET /api/v1/namespaces/:namespaceID/sessions`
- `POST /api/v1/namespaces/:namespaceID/sessions`
- `GET /api/v1/sessions/:sessionID`
- `GET /api/v1/sessions/:sessionID/events`
- `POST /api/v1/sessions/:sessionID/messages`
- `POST /api/v1/sessions/:sessionID/runs/:runID/cancel`

### Internal Scheduler API (`TASK_SCHEDULER_TOKEN`)
- `POST /api/internal/task-scheduler/claim`
- `POST /api/internal/task-scheduler/runs/:runID/renew`
- `POST /api/internal/task-scheduler/runs/:runID/events`

## Local Development

```bash
# Go origin (Form A)
go test -race ./...
go run ./cmd/task-session-orchestrator

# Cloudflare Worker (Form B)
cd workers/task-session-orchestrator-edge
npm ci
npx tsc --noEmit
npm test
```

## License

`LicenseRef-MITNC-1.0`

- Supplemental addendum: [LICENSE-MITNC-1.0](LICENSE-MITNC-1.0) (NO CLAUDE License / `MITNC-1.0`, referencing <https://github.com/the-shop/mitnc>; applies to Shipyard Products original works and modifications only while preserving upstream/third-party notices).
