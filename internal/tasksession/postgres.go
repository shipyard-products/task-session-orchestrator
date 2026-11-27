package tasksession

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strings"
	"time"

	_ "github.com/lib/pq"
)

type PostgresStore struct {
	db *sql.DB
}

func BuildPostgresDSNFromEnv() string {
	if raw := strings.TrimSpace(os.Getenv("DATABASE_URL")); raw != "" {
		return raw
	}
	host := strings.TrimSpace(os.Getenv("DB_HOST"))
	if host == "" {
		return ""
	}
	port := strings.TrimSpace(os.Getenv("DB_PORT"))
	if port == "" {
		port = "5432"
	}
	user := strings.TrimSpace(os.Getenv("DB_USER"))
	if user == "" {
		user = "postgres"
	}
	pass := os.Getenv("DB_PASSWORD")
	name := strings.TrimSpace(os.Getenv("DB_NAME"))
	if name == "" {
		name = "task_sessions"
	}
	sslmode := strings.TrimSpace(os.Getenv("DB_SSLMODE"))
	if sslmode == "" {
		sslmode = "disable"
	}
	u := &url.URL{
		Scheme: "postgres",
		Host:   host + ":" + port,
		Path:   name,
	}
	if pass != "" {
		u.User = url.UserPassword(user, pass)
	} else {
		u.User = url.User(user)
	}
	q := u.Query()
	q.Set("sslmode", sslmode)
	u.RawQuery = q.Encode()
	return u.String()
}

func NewPostgresStore(ctx context.Context, dsn string) (*PostgresStore, error) {
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(10)
	db.SetMaxIdleConns(2)
	db.SetConnMaxLifetime(15 * time.Minute)
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, err
	}
	s := &PostgresStore{db: db}
	if err := s.migrate(ctx); err != nil {
		_ = db.Close()
		return nil, err
	}
	return s, nil
}

func (s *PostgresStore) Close() error { return s.db.Close() }

func (s *PostgresStore) Ping(ctx context.Context) error { return s.db.PingContext(ctx) }

func (s *PostgresStore) migrate(ctx context.Context) error {
	stmts := []string{
		`CREATE TABLE IF NOT EXISTS task_namespaces (
			owner_id TEXT NOT NULL,
			id TEXT NOT NULL,
			name TEXT NOT NULL,
			metadata_json JSONB NOT NULL DEFAULT '{}'::jsonb,
			created_at TIMESTAMPTZ NOT NULL,
			updated_at TIMESTAMPTZ NOT NULL,
			PRIMARY KEY (owner_id, id)
		)`,
		`CREATE TABLE IF NOT EXISTS task_sessions (
			id TEXT PRIMARY KEY,
			namespace_id TEXT NOT NULL,
			owner_id TEXT NOT NULL,
			title TEXT NOT NULL DEFAULT '',
			status TEXT NOT NULL DEFAULT 'idle',
			client_request_id TEXT,
			metadata_json JSONB NOT NULL DEFAULT '{}'::jsonb,
			last_seq BIGINT NOT NULL DEFAULT 0,
			created_at TIMESTAMPTZ NOT NULL,
			updated_at TIMESTAMPTZ NOT NULL,
			UNIQUE (owner_id, namespace_id, client_request_id)
		)`,
		`CREATE TABLE IF NOT EXISTS task_session_events (
			session_id TEXT NOT NULL REFERENCES task_sessions(id) ON DELETE CASCADE,
			seq BIGINT NOT NULL,
			id TEXT NOT NULL,
			run_id TEXT,
			event_type TEXT NOT NULL,
			client_request_id TEXT,
			payload_json JSONB NOT NULL DEFAULT '{}'::jsonb,
			created_at TIMESTAMPTZ NOT NULL,
			PRIMARY KEY (session_id, seq),
			UNIQUE (session_id, client_request_id)
		)`,
		`CREATE TABLE IF NOT EXISTS task_runs (
			id TEXT PRIMARY KEY,
			session_id TEXT NOT NULL REFERENCES task_sessions(id) ON DELETE CASCADE,
			namespace_id TEXT NOT NULL,
			owner_id TEXT NOT NULL,
			status TEXT NOT NULL,
			client_request_id TEXT,
			input_json JSONB NOT NULL DEFAULT '{}'::jsonb,
			worker_id TEXT,
			lease_token TEXT,
			lease_expires_at TIMESTAMPTZ,
			created_at TIMESTAMPTZ NOT NULL,
			updated_at TIMESTAMPTZ NOT NULL,
			UNIQUE (session_id, client_request_id)
		)`,
	}
	for _, stmt := range stmts {
		if _, err := s.db.ExecContext(ctx, stmt); err != nil {
			return err
		}
	}
	return nil
}

func nullableString(s string) any {
	if strings.TrimSpace(s) == "" {
		return nil
	}
	return strings.TrimSpace(s)
}

func (s *PostgresStore) ListNamespaces(ctx context.Context, ownerID string) ([]Namespace, error) {
	now := time.Now().UTC()
	_, err := s.db.ExecContext(ctx, `
		INSERT INTO task_namespaces (owner_id, id, name, metadata_json, created_at, updated_at)
		VALUES ($1, 'default', 'default', '{}'::jsonb, $2, $2)
		ON CONFLICT (owner_id, id) DO NOTHING`, ownerID, now)
	if err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT id, owner_id, name, metadata_json, created_at, updated_at
		FROM task_namespaces WHERE owner_id = $1 ORDER BY id ASC`, ownerID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]Namespace, 0)
	for rows.Next() {
		var ns Namespace
		var meta []byte
		if err := rows.Scan(&ns.ID, &ns.OwnerID, &ns.Name, &meta, &ns.CreatedAt, &ns.UpdatedAt); err != nil {
			return nil, err
		}
		ns.Metadata = normalizeJSON(meta)
		out = append(out, ns)
	}
	return out, rows.Err()
}

func (s *PostgresStore) ListSessions(ctx context.Context, ownerID, namespaceID string) ([]Session, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT id, namespace_id, owner_id, title, status, COALESCE(client_request_id, ''), metadata_json, last_seq, created_at, updated_at
		FROM task_sessions WHERE owner_id = $1 AND namespace_id = $2 ORDER BY created_at DESC`, ownerID, namespaceID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]Session, 0)
	for rows.Next() {
		var sess Session
		var meta []byte
		if err := rows.Scan(&sess.ID, &sess.NamespaceID, &sess.OwnerID, &sess.Title, &sess.Status, &sess.ClientRequestID, &meta, &sess.LastSeq, &sess.CreatedAt, &sess.UpdatedAt); err != nil {
			return nil, err
		}
		sess.Metadata = normalizeJSON(meta)
		out = append(out, sess)
	}
	return out, rows.Err()
}

func (s *PostgresStore) CreateSession(ctx context.Context, in CreateSessionInput) (Session, bool, error) {
	nsID := strings.TrimSpace(in.NamespaceID)
	if nsID == "" {
		nsID = "default"
	}
	now := time.Now().UTC()
	reqID := strings.TrimSpace(in.ClientRequestID)

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return Session{}, false, err
	}
	defer tx.Rollback()

	if _, err := tx.ExecContext(ctx, `
		INSERT INTO task_namespaces (owner_id, id, name, metadata_json, created_at, updated_at)
		VALUES ($1, $2, $2, '{}'::jsonb, $3, $3)
		ON CONFLICT (owner_id, id) DO NOTHING`, in.OwnerID, nsID, now); err != nil {
		return Session{}, false, err
	}

	if reqID != "" {
		var existing Session
		var meta []byte
		err := tx.QueryRowContext(ctx, `
			SELECT id, namespace_id, owner_id, title, status, COALESCE(client_request_id, ''), metadata_json, last_seq, created_at, updated_at
			FROM task_sessions WHERE owner_id = $1 AND namespace_id = $2 AND client_request_id = $3`, in.OwnerID, nsID, reqID).
			Scan(&existing.ID, &existing.NamespaceID, &existing.OwnerID, &existing.Title, &existing.Status, &existing.ClientRequestID, &meta, &existing.LastSeq, &existing.CreatedAt, &existing.UpdatedAt)
		if err == nil {
			existing.Metadata = normalizeJSON(meta)
			_ = tx.Commit()
			return existing, false, nil
		} else if !errors.Is(err, sql.ErrNoRows) {
			return Session{}, false, err
		}
	}

	sess := Session{
		ID:              newID("sess"),
		NamespaceID:     nsID,
		OwnerID:         in.OwnerID,
		Title:           strings.TrimSpace(in.Title),
		Status:          "idle",
		ClientRequestID: reqID,
		Metadata:        normalizeJSON(in.Metadata),
		LastSeq:         0,
		CreatedAt:       now,
		UpdatedAt:       now,
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO task_sessions (id, namespace_id, owner_id, title, status, client_request_id, metadata_json, last_seq, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb, 0, $8, $8)`,
		sess.ID, sess.NamespaceID, sess.OwnerID, sess.Title, sess.Status, nullableString(reqID), string(sess.Metadata), now); err != nil {
		return Session{}, false, err
	}
	if err := tx.Commit(); err != nil {
		return Session{}, false, err
	}
	return sess, true, nil
}

func (s *PostgresStore) GetSession(ctx context.Context, ownerID, sessionID string) (Session, error) {
	var sess Session
	var meta []byte
	err := s.db.QueryRowContext(ctx, `
		SELECT id, namespace_id, owner_id, title, status, COALESCE(client_request_id, ''), metadata_json, last_seq, created_at, updated_at
		FROM task_sessions WHERE id = $1`, sessionID).
		Scan(&sess.ID, &sess.NamespaceID, &sess.OwnerID, &sess.Title, &sess.Status, &sess.ClientRequestID, &meta, &sess.LastSeq, &sess.CreatedAt, &sess.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return Session{}, ErrNotFound
	}
	if err != nil {
		return Session{}, err
	}
	if ownerID != "" && sess.OwnerID != ownerID {
		return Session{}, ErrForbidden
	}
	sess.Metadata = normalizeJSON(meta)
	return sess, nil
}

func (s *PostgresStore) ListEvents(ctx context.Context, ownerID, sessionID string, afterSeq int64, limit int) ([]SessionEvent, error) {
	if _, err := s.GetSession(ctx, ownerID, sessionID); err != nil {
		return nil, err
	}
	if limit <= 0 || limit > 500 {
		limit = 200
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT id, session_id, seq, COALESCE(run_id, ''), event_type, COALESCE(client_request_id, ''), payload_json, created_at
		FROM task_session_events WHERE session_id = $1 AND seq > $2 ORDER BY seq ASC LIMIT $3`, sessionID, afterSeq, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]SessionEvent, 0)
	for rows.Next() {
		var ev SessionEvent
		var payload []byte
		if err := rows.Scan(&ev.ID, &ev.SessionID, &ev.Seq, &ev.RunID, &ev.EventType, &ev.ClientRequestID, &payload, &ev.CreatedAt); err != nil {
			return nil, err
		}
		ev.Payload = normalizeJSON(payload)
		out = append(out, ev)
	}
	return out, rows.Err()
}

func (s *PostgresStore) ListRuns(ctx context.Context, ownerID, sessionID string) ([]TaskRun, error) {
	if _, err := s.GetSession(ctx, ownerID, sessionID); err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx, `
		SELECT id, session_id, namespace_id, owner_id, status, COALESCE(client_request_id, ''), input_json, COALESCE(worker_id, ''), COALESCE(lease_token, ''), lease_expires_at, created_at, updated_at
		FROM task_runs WHERE session_id = $1 ORDER BY created_at ASC`, sessionID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]TaskRun, 0)
	for rows.Next() {
		var r TaskRun
		var inp []byte
		var exp sql.NullTime
		if err := rows.Scan(&r.ID, &r.SessionID, &r.NamespaceID, &r.OwnerID, &r.Status, &r.ClientRequestID, &inp, &r.WorkerID, &r.LeaseToken, &exp, &r.CreatedAt, &r.UpdatedAt); err != nil {
			return nil, err
		}
		r.Input = normalizeJSON(inp)
		if exp.Valid {
			t := exp.Time
			r.LeaseExpiresAt = &t
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

func (s *PostgresStore) AppendEvent(ctx context.Context, ownerID string, in AppendEventInput) (SessionEvent, bool, error) {
	evType := strings.TrimSpace(in.EventType)
	if evType == "" {
		return SessionEvent{}, false, fmt.Errorf("%w: event_type is required", ErrInvalidInput)
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return SessionEvent{}, false, err
	}
	defer tx.Rollback()

	var sessOwner string
	var lastSeq int64
	if err := tx.QueryRowContext(ctx, `SELECT owner_id, last_seq FROM task_sessions WHERE id = $1 FOR UPDATE`, in.SessionID).Scan(&sessOwner, &lastSeq); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return SessionEvent{}, false, ErrNotFound
		}
		return SessionEvent{}, false, err
	}
	if ownerID != "" && sessOwner != ownerID {
		return SessionEvent{}, false, ErrForbidden
	}

	reqID := strings.TrimSpace(in.ClientRequestID)
	if reqID != "" {
		var existing SessionEvent
		var payload []byte
		err := tx.QueryRowContext(ctx, `
			SELECT id, session_id, seq, COALESCE(run_id, ''), event_type, COALESCE(client_request_id, ''), payload_json, created_at
			FROM task_session_events WHERE session_id = $1 AND client_request_id = $2`, in.SessionID, reqID).
			Scan(&existing.ID, &existing.SessionID, &existing.Seq, &existing.RunID, &existing.EventType, &existing.ClientRequestID, &payload, &existing.CreatedAt)
		if err == nil {
			existing.Payload = normalizeJSON(payload)
			_ = tx.Commit()
			return existing, false, nil
		} else if !errors.Is(err, sql.ErrNoRows) {
			return SessionEvent{}, false, err
		}
	}

	now := time.Now().UTC()
	nextSeq := lastSeq + 1
	ev := SessionEvent{
		ID:              newID("evt"),
		SessionID:       in.SessionID,
		Seq:             nextSeq,
		RunID:           strings.TrimSpace(in.RunID),
		EventType:       evType,
		ClientRequestID: reqID,
		Payload:         normalizeJSON(in.Payload),
		CreatedAt:       now,
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO task_session_events (session_id, seq, id, run_id, event_type, client_request_id, payload_json, created_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb, $8)`,
		ev.SessionID, ev.Seq, ev.ID, nullableString(ev.RunID), ev.EventType, nullableString(reqID), string(ev.Payload), now); err != nil {
		return SessionEvent{}, false, err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE task_sessions SET last_seq = $1, updated_at = $2 WHERE id = $3`, nextSeq, now, in.SessionID); err != nil {
		return SessionEvent{}, false, err
	}
	if err := tx.Commit(); err != nil {
		return SessionEvent{}, false, err
	}
	return ev, true, nil
}

func (s *PostgresStore) PostMessage(ctx context.Context, in PostMessageInput) (SessionEvent, TaskRun, Session, bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return SessionEvent{}, TaskRun{}, Session{}, false, err
	}
	defer tx.Rollback()

	var sess Session
	var meta []byte
	if err := tx.QueryRowContext(ctx, `
		SELECT id, namespace_id, owner_id, title, status, COALESCE(client_request_id, ''), metadata_json, last_seq, created_at, updated_at
		FROM task_sessions WHERE id = $1 FOR UPDATE`, in.SessionID).
		Scan(&sess.ID, &sess.NamespaceID, &sess.OwnerID, &sess.Title, &sess.Status, &sess.ClientRequestID, &meta, &sess.LastSeq, &sess.CreatedAt, &sess.UpdatedAt); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return SessionEvent{}, TaskRun{}, Session{}, false, ErrNotFound
		}
		return SessionEvent{}, TaskRun{}, Session{}, false, err
	}
	sess.Metadata = normalizeJSON(meta)
	if in.OwnerID != "" && sess.OwnerID != in.OwnerID {
		return SessionEvent{}, TaskRun{}, Session{}, false, ErrForbidden
	}

	reqID := strings.TrimSpace(in.ClientRequestID)
	if reqID != "" {
		var run TaskRun
		var inp []byte
		var exp sql.NullTime
		err := tx.QueryRowContext(ctx, `
			SELECT id, session_id, namespace_id, owner_id, status, COALESCE(client_request_id, ''), input_json, COALESCE(worker_id, ''), COALESCE(lease_token, ''), lease_expires_at, created_at, updated_at
			FROM task_runs WHERE session_id = $1 AND client_request_id = $2`, sess.ID, reqID).
			Scan(&run.ID, &run.SessionID, &run.NamespaceID, &run.OwnerID, &run.Status, &run.ClientRequestID, &inp, &run.WorkerID, &run.LeaseToken, &exp, &run.CreatedAt, &run.UpdatedAt)
		if err == nil {
			run.Input = normalizeJSON(inp)
			if exp.Valid {
				t := exp.Time
				run.LeaseExpiresAt = &t
			}
			var ev SessionEvent
			var payload []byte
			_ = tx.QueryRowContext(ctx, `
				SELECT id, session_id, seq, COALESCE(run_id, ''), event_type, COALESCE(client_request_id, ''), payload_json, created_at
				FROM task_session_events WHERE session_id = $1 AND client_request_id = $2`, sess.ID, reqID).
				Scan(&ev.ID, &ev.SessionID, &ev.Seq, &ev.RunID, &ev.EventType, &ev.ClientRequestID, &payload, &ev.CreatedAt)
			ev.Payload = normalizeJSON(payload)
			_ = tx.Commit()
			return ev, run, sess, false, nil
		} else if !errors.Is(err, sql.ErrNoRows) {
			return SessionEvent{}, TaskRun{}, Session{}, false, err
		}
	}

	now := time.Now().UTC()
	role := strings.TrimSpace(in.Role)
	if role == "" {
		role = "user"
	}
	msgPayload, _ := json.Marshal(map[string]any{
		"role":     role,
		"content":  in.Content,
		"metadata": json.RawMessage(normalizeJSON(in.Metadata)),
	})

	run := TaskRun{
		ID:              newID("run"),
		SessionID:       sess.ID,
		NamespaceID:     sess.NamespaceID,
		OwnerID:         sess.OwnerID,
		Status:          "queued",
		ClientRequestID: reqID,
		Input:           msgPayload,
		CreatedAt:       now,
		UpdatedAt:       now,
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO task_runs (id, session_id, namespace_id, owner_id, status, client_request_id, input_json, created_at, updated_at)
		VALUES ($1, $2, $3, $4, 'queued', $5, $6::jsonb, $7, $7)`,
		run.ID, run.SessionID, run.NamespaceID, run.OwnerID, nullableString(reqID), string(run.Input), now); err != nil {
		return SessionEvent{}, TaskRun{}, Session{}, false, err
	}

	sess.LastSeq++
	sess.Status = "queued"
	sess.UpdatedAt = now
	ev := SessionEvent{
		ID:              newID("evt"),
		SessionID:       sess.ID,
		Seq:             sess.LastSeq,
		RunID:           run.ID,
		EventType:       "user.message",
		ClientRequestID: reqID,
		Payload:         msgPayload,
		CreatedAt:       now,
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO task_session_events (session_id, seq, id, run_id, event_type, client_request_id, payload_json, created_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb, $8)`,
		ev.SessionID, ev.Seq, ev.ID, ev.RunID, ev.EventType, nullableString(reqID), string(ev.Payload), now); err != nil {
		return SessionEvent{}, TaskRun{}, Session{}, false, err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE task_sessions SET last_seq = $1, status = 'queued', updated_at = $2 WHERE id = $3`, sess.LastSeq, now, sess.ID); err != nil {
		return SessionEvent{}, TaskRun{}, Session{}, false, err
	}
	if err := tx.Commit(); err != nil {
		return SessionEvent{}, TaskRun{}, Session{}, false, err
	}
	return ev, run, sess, true, nil
}

func (s *PostgresStore) CancelRun(ctx context.Context, ownerID, sessionID, runID string) (TaskRun, SessionEvent, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return TaskRun{}, SessionEvent{}, err
	}
	defer tx.Rollback()

	var sessOwner string
	var lastSeq int64
	if err := tx.QueryRowContext(ctx, `SELECT owner_id, last_seq FROM task_sessions WHERE id = $1 FOR UPDATE`, sessionID).Scan(&sessOwner, &lastSeq); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return TaskRun{}, SessionEvent{}, ErrNotFound
		}
		return TaskRun{}, SessionEvent{}, err
	}
	if ownerID != "" && sessOwner != ownerID {
		return TaskRun{}, SessionEvent{}, ErrForbidden
	}

	now := time.Now().UTC()
	var run TaskRun
	var inp []byte
	err = tx.QueryRowContext(ctx, `
		UPDATE task_runs SET status = 'cancelled', lease_token = NULL, lease_expires_at = NULL, updated_at = $1
		WHERE id = $2 AND session_id = $3
		RETURNING id, session_id, namespace_id, owner_id, status, COALESCE(client_request_id, ''), input_json, COALESCE(worker_id, ''), created_at, updated_at`,
		now, runID, sessionID).
		Scan(&run.ID, &run.SessionID, &run.NamespaceID, &run.OwnerID, &run.Status, &run.ClientRequestID, &inp, &run.WorkerID, &run.CreatedAt, &run.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return TaskRun{}, SessionEvent{}, ErrNotFound
	}
	if err != nil {
		return TaskRun{}, SessionEvent{}, err
	}
	run.Input = normalizeJSON(inp)

	nextSeq := lastSeq + 1
	payload, _ := json.Marshal(map[string]any{"run_id": run.ID, "status": "cancelled"})
	ev := SessionEvent{
		ID:        newID("evt"),
		SessionID: sessionID,
		Seq:       nextSeq,
		RunID:     run.ID,
		EventType: "run.cancelled",
		Payload:   payload,
		CreatedAt: now,
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO task_session_events (session_id, seq, id, run_id, event_type, payload_json, created_at)
		VALUES ($1, $2, $3, $4, $5, $6::jsonb, $7)`,
		ev.SessionID, ev.Seq, ev.ID, ev.RunID, ev.EventType, string(ev.Payload), now); err != nil {
		return TaskRun{}, SessionEvent{}, err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE task_sessions SET last_seq = $1, status = 'cancelled', updated_at = $2 WHERE id = $3`, nextSeq, now, sessionID); err != nil {
		return TaskRun{}, SessionEvent{}, err
	}
	if err := tx.Commit(); err != nil {
		return TaskRun{}, SessionEvent{}, err
	}
	return run, ev, nil
}

func (s *PostgresStore) ClaimRun(ctx context.Context, in ClaimRunInput) (*TaskRun, error) {
	workerID := strings.TrimSpace(in.WorkerID)
	if workerID == "" {
		return nil, fmt.Errorf("%w: worker_id is required", ErrInvalidInput)
	}
	leaseSec := in.LeaseSeconds
	if leaseSec <= 0 {
		leaseSec = 30
	}
	if leaseSec > 600 {
		leaseSec = 600
	}
	now := time.Now().UTC()
	exp := now.Add(time.Duration(leaseSec) * time.Second)
	leaseToken := newID("lease")

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()

	var runID string
	query := `
		SELECT id FROM task_runs
		WHERE (status = 'queued' OR (status IN ('claimed','running') AND lease_expires_at < $1))
		  AND ($2 = '' OR namespace_id = $2)
		ORDER BY created_at ASC
		FOR UPDATE SKIP LOCKED
		LIMIT 1`
	err = tx.QueryRowContext(ctx, query, now, strings.TrimSpace(in.NamespaceID)).Scan(&runID)
	if errors.Is(err, sql.ErrNoRows) {
		_ = tx.Commit()
		return nil, nil
	}
	if err != nil {
		return nil, err
	}

	var run TaskRun
	var inp []byte
	if err := tx.QueryRowContext(ctx, `
		UPDATE task_runs
		SET status = 'claimed', worker_id = $1, lease_token = $2, lease_expires_at = $3, updated_at = $4
		WHERE id = $5
		RETURNING id, session_id, namespace_id, owner_id, status, COALESCE(client_request_id, ''), input_json, worker_id, lease_token, lease_expires_at, created_at, updated_at`,
		workerID, leaseToken, exp, now, runID).
		Scan(&run.ID, &run.SessionID, &run.NamespaceID, &run.OwnerID, &run.Status, &run.ClientRequestID, &inp, &run.WorkerID, &run.LeaseToken, &run.LeaseExpiresAt, &run.CreatedAt, &run.UpdatedAt); err != nil {
		return nil, err
	}
	run.Input = normalizeJSON(inp)
	_, _ = tx.ExecContext(ctx, `UPDATE task_sessions SET status = 'running', updated_at = $1 WHERE id = $2`, now, run.SessionID)
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return &run, nil
}

func (s *PostgresStore) RenewRun(ctx context.Context, in RenewRunInput) (TaskRun, error) {
	leaseSec := in.LeaseSeconds
	if leaseSec <= 0 {
		leaseSec = 30
	}
	if leaseSec > 600 {
		leaseSec = 600
	}
	now := time.Now().UTC()
	exp := now.Add(time.Duration(leaseSec) * time.Second)

	var run TaskRun
	var inp []byte
	var curExp sql.NullTime
	err := s.db.QueryRowContext(ctx, `
		SELECT id, session_id, namespace_id, owner_id, status, COALESCE(client_request_id, ''), input_json, COALESCE(worker_id, ''), COALESCE(lease_token, ''), lease_expires_at, created_at, updated_at
		FROM task_runs WHERE id = $1`, in.RunID).
		Scan(&run.ID, &run.SessionID, &run.NamespaceID, &run.OwnerID, &run.Status, &run.ClientRequestID, &inp, &run.WorkerID, &run.LeaseToken, &curExp, &run.CreatedAt, &run.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return TaskRun{}, ErrNotFound
	}
	if err != nil {
		return TaskRun{}, err
	}
	if run.Status == "cancelled" || run.Status == "completed" || run.Status == "failed" {
		return TaskRun{}, ErrConflict
	}
	if in.LeaseToken != "" && run.LeaseToken != in.LeaseToken {
		return TaskRun{}, ErrLeaseMismatch
	}
	if in.WorkerID != "" && run.WorkerID != in.WorkerID {
		return TaskRun{}, ErrLeaseMismatch
	}

	if _, err := s.db.ExecContext(ctx, `UPDATE task_runs SET lease_expires_at = $1, updated_at = $2 WHERE id = $3`, exp, now, in.RunID); err != nil {
		return TaskRun{}, err
	}
	run.Input = normalizeJSON(inp)
	run.LeaseExpiresAt = &exp
	run.UpdatedAt = now
	return run, nil
}

func (s *PostgresStore) AppendRunEvent(ctx context.Context, in RunEventInput) (SessionEvent, TaskRun, bool, error) {
	evType := strings.TrimSpace(in.EventType)
	if evType == "" {
		return SessionEvent{}, TaskRun{}, false, fmt.Errorf("%w: event_type is required", ErrInvalidInput)
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return SessionEvent{}, TaskRun{}, false, err
	}
	defer tx.Rollback()

	var run TaskRun
	var inp []byte
	var curExp sql.NullTime
	err = tx.QueryRowContext(ctx, `
		SELECT id, session_id, namespace_id, owner_id, status, COALESCE(client_request_id, ''), input_json, COALESCE(worker_id, ''), COALESCE(lease_token, ''), lease_expires_at, created_at, updated_at
		FROM task_runs WHERE id = $1 FOR UPDATE`, in.RunID).
		Scan(&run.ID, &run.SessionID, &run.NamespaceID, &run.OwnerID, &run.Status, &run.ClientRequestID, &inp, &run.WorkerID, &run.LeaseToken, &curExp, &run.CreatedAt, &run.UpdatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return SessionEvent{}, TaskRun{}, false, ErrNotFound
	}
	if err != nil {
		return SessionEvent{}, TaskRun{}, false, err
	}
	run.Input = normalizeJSON(inp)
	if curExp.Valid {
		t := curExp.Time
		run.LeaseExpiresAt = &t
	}
	if in.LeaseToken != "" && run.LeaseToken != "" && run.LeaseToken != in.LeaseToken {
		return SessionEvent{}, TaskRun{}, false, ErrLeaseMismatch
	}

	var lastSeq int64
	if err := tx.QueryRowContext(ctx, `SELECT last_seq FROM task_sessions WHERE id = $1 FOR UPDATE`, run.SessionID).Scan(&lastSeq); err != nil {
		return SessionEvent{}, TaskRun{}, false, err
	}

	reqID := strings.TrimSpace(in.ClientRequestID)
	if reqID != "" {
		var existing SessionEvent
		var payload []byte
		err := tx.QueryRowContext(ctx, `
			SELECT id, session_id, seq, COALESCE(run_id, ''), event_type, COALESCE(client_request_id, ''), payload_json, created_at
			FROM task_session_events WHERE session_id = $1 AND client_request_id = $2`, run.SessionID, reqID).
			Scan(&existing.ID, &existing.SessionID, &existing.Seq, &existing.RunID, &existing.EventType, &existing.ClientRequestID, &payload, &existing.CreatedAt)
		if err == nil {
			existing.Payload = normalizeJSON(payload)
			_ = tx.Commit()
			return existing, run, false, nil
		} else if !errors.Is(err, sql.ErrNoRows) {
			return SessionEvent{}, TaskRun{}, false, err
		}
	}

	now := time.Now().UTC()
	nextSeq := lastSeq + 1
	ev := SessionEvent{
		ID:              newID("evt"),
		SessionID:       run.SessionID,
		Seq:             nextSeq,
		RunID:           run.ID,
		EventType:       evType,
		ClientRequestID: reqID,
		Payload:         normalizeJSON(in.Payload),
		CreatedAt:       now,
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO task_session_events (session_id, seq, id, run_id, event_type, client_request_id, payload_json, created_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7::jsonb, $8)`,
		ev.SessionID, ev.Seq, ev.ID, ev.RunID, ev.EventType, nullableString(reqID), string(ev.Payload), now); err != nil {
		return SessionEvent{}, TaskRun{}, false, err
	}

	if status := strings.TrimSpace(in.RunStatus); status != "" {
		run.Status = status
		run.UpdatedAt = now
		if status == "completed" || status == "failed" || status == "cancelled" {
			run.LeaseToken = ""
			run.LeaseExpiresAt = nil
			_, err = tx.ExecContext(ctx, `UPDATE task_runs SET status = $1, lease_token = NULL, lease_expires_at = NULL, updated_at = $2 WHERE id = $3`, status, now, run.ID)
		} else {
			_, err = tx.ExecContext(ctx, `UPDATE task_runs SET status = $1, updated_at = $2 WHERE id = $3`, status, now, run.ID)
		}
		if err != nil {
			return SessionEvent{}, TaskRun{}, false, err
		}
		_, err = tx.ExecContext(ctx, `UPDATE task_sessions SET last_seq = $1, status = $2, updated_at = $3 WHERE id = $4`, nextSeq, status, now, run.SessionID)
	} else {
		_, err = tx.ExecContext(ctx, `UPDATE task_sessions SET last_seq = $1, updated_at = $2 WHERE id = $3`, nextSeq, now, run.SessionID)
	}
	if err != nil {
		return SessionEvent{}, TaskRun{}, false, err
	}
	if err := tx.Commit(); err != nil {
		return SessionEvent{}, TaskRun{}, false, err
	}
	return ev, run, true, nil
}
