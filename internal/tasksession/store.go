package tasksession

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"
)

type Store interface {
	ListNamespaces(ctx context.Context, ownerID string) ([]Namespace, error)
	ListSessions(ctx context.Context, ownerID, namespaceID string) ([]Session, error)
	CreateSession(ctx context.Context, in CreateSessionInput) (Session, bool, error)
	GetSession(ctx context.Context, ownerID, sessionID string) (Session, error)
	ListEvents(ctx context.Context, ownerID, sessionID string, afterSeq int64, limit int) ([]SessionEvent, error)
	ListRuns(ctx context.Context, ownerID, sessionID string) ([]TaskRun, error)
	AppendEvent(ctx context.Context, ownerID string, in AppendEventInput) (SessionEvent, bool, error)
	PostMessage(ctx context.Context, in PostMessageInput) (SessionEvent, TaskRun, Session, bool, error)
	CancelRun(ctx context.Context, ownerID, sessionID, runID string) (TaskRun, SessionEvent, error)
	ClaimRun(ctx context.Context, in ClaimRunInput) (*TaskRun, error)
	RenewRun(ctx context.Context, in RenewRunInput) (TaskRun, error)
	AppendRunEvent(ctx context.Context, in RunEventInput) (SessionEvent, TaskRun, bool, error)
	Ping(ctx context.Context) error
}

func newID(prefix string) string {
	var b [12]byte
	_, _ = rand.Read(b[:])
	return prefix + "_" + hex.EncodeToString(b[:])
}

type MemoryStore struct {
	mu                     sync.RWMutex
	namespaces             map[string]Namespace
	sessions               map[string]Session
	sessionByClientReqKey  map[string]string // owner|namespace|client_request_id -> sessionID
	events                 map[string][]SessionEvent
	eventByClientReqKey    map[string]SessionEvent // sessionID|client_request_id -> event
	runs                   map[string]TaskRun
	runByClientReqKey      map[string]string // sessionID|client_request_id -> runID
	runOrder               []string
	clock                  func() time.Time
}

func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		namespaces:            make(map[string]Namespace),
		sessions:              make(map[string]Session),
		sessionByClientReqKey: make(map[string]string),
		events:                make(map[string][]SessionEvent),
		eventByClientReqKey:   make(map[string]SessionEvent),
		runs:                  make(map[string]TaskRun),
		runByClientReqKey:     make(map[string]string),
		clock:                 func() time.Time { return time.Now().UTC() },
	}
}

func (s *MemoryStore) Ping(context.Context) error { return nil }

func (s *MemoryStore) ensureNamespaceLocked(ownerID, namespaceID string, now time.Time) Namespace {
	if namespaceID == "" {
		namespaceID = "default"
	}
	key := ownerID + ":" + namespaceID
	if ns, ok := s.namespaces[key]; ok {
		return ns
	}
	ns := Namespace{
		ID:        namespaceID,
		OwnerID:   ownerID,
		Name:      namespaceID,
		Metadata:  json.RawMessage(`{}`),
		CreatedAt: now,
		UpdatedAt: now,
	}
	s.namespaces[key] = ns
	return ns
}

func (s *MemoryStore) ListNamespaces(_ context.Context, ownerID string) ([]Namespace, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := s.clock()
	s.ensureNamespaceLocked(ownerID, "default", now)
	out := make([]Namespace, 0)
	for _, ns := range s.namespaces {
		if ns.OwnerID == ownerID {
			out = append(out, ns)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out, nil
}

func (s *MemoryStore) ListSessions(_ context.Context, ownerID, namespaceID string) ([]Session, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]Session, 0)
	for _, sess := range s.sessions {
		if sess.OwnerID == ownerID && sess.NamespaceID == namespaceID {
			out = append(out, sess)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].CreatedAt.After(out[j].CreatedAt) })
	return out, nil
}

func (s *MemoryStore) CreateSession(_ context.Context, in CreateSessionInput) (Session, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	nsID := strings.TrimSpace(in.NamespaceID)
	if nsID == "" {
		nsID = "default"
	}
	now := s.clock()
	s.ensureNamespaceLocked(in.OwnerID, nsID, now)

	reqID := strings.TrimSpace(in.ClientRequestID)
	if reqID != "" {
		key := in.OwnerID + "|" + nsID + "|" + reqID
		if existingID, ok := s.sessionByClientReqKey[key]; ok {
			return s.sessions[existingID], false, nil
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
	s.sessions[sess.ID] = sess
	if reqID != "" {
		s.sessionByClientReqKey[in.OwnerID+"|"+nsID+"|"+reqID] = sess.ID
	}
	return sess, true, nil
}

func (s *MemoryStore) GetSession(_ context.Context, ownerID, sessionID string) (Session, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	sess, ok := s.sessions[sessionID]
	if !ok {
		return Session{}, ErrNotFound
	}
	if ownerID != "" && sess.OwnerID != ownerID {
		return Session{}, ErrForbidden
	}
	return sess, nil
}

func (s *MemoryStore) ListEvents(_ context.Context, ownerID, sessionID string, afterSeq int64, limit int) ([]SessionEvent, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	sess, ok := s.sessions[sessionID]
	if !ok {
		return nil, ErrNotFound
	}
	if ownerID != "" && sess.OwnerID != ownerID {
		return nil, ErrForbidden
	}
	if limit <= 0 || limit > 500 {
		limit = 200
	}
	all := s.events[sessionID]
	out := make([]SessionEvent, 0, len(all))
	for _, ev := range all {
		if ev.Seq > afterSeq {
			out = append(out, ev)
			if len(out) >= limit {
				break
			}
		}
	}
	return out, nil
}

func (s *MemoryStore) ListRuns(_ context.Context, ownerID, sessionID string) ([]TaskRun, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	sess, ok := s.sessions[sessionID]
	if !ok {
		return nil, ErrNotFound
	}
	if ownerID != "" && sess.OwnerID != ownerID {
		return nil, ErrForbidden
	}
	out := make([]TaskRun, 0)
	for _, id := range s.runOrder {
		run := s.runs[id]
		if run.SessionID == sessionID {
			out = append(out, run)
		}
	}
	return out, nil
}

func (s *MemoryStore) appendEventLocked(sess *Session, runID, eventType, clientReqID string, payload json.RawMessage, now time.Time) (SessionEvent, bool) {
	reqID := strings.TrimSpace(clientReqID)
	if reqID != "" {
		key := sess.ID + "|" + reqID
		if existing, ok := s.eventByClientReqKey[key]; ok {
			return existing, false
		}
	}
	sess.LastSeq++
	sess.UpdatedAt = now
	ev := SessionEvent{
		ID:              newID("evt"),
		SessionID:       sess.ID,
		Seq:             sess.LastSeq,
		RunID:           runID,
		EventType:       eventType,
		ClientRequestID: reqID,
		Payload:         normalizeJSON(payload),
		CreatedAt:       now,
	}
	s.events[sess.ID] = append(s.events[sess.ID], ev)
	s.sessions[sess.ID] = *sess
	if reqID != "" {
		s.eventByClientReqKey[sess.ID+"|"+reqID] = ev
	}
	return ev, true
}

func (s *MemoryStore) AppendEvent(_ context.Context, ownerID string, in AppendEventInput) (SessionEvent, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	sess, ok := s.sessions[in.SessionID]
	if !ok {
		return SessionEvent{}, false, ErrNotFound
	}
	if ownerID != "" && sess.OwnerID != ownerID {
		return SessionEvent{}, false, ErrForbidden
	}
	evType := strings.TrimSpace(in.EventType)
	if evType == "" {
		return SessionEvent{}, false, fmt.Errorf("%w: event_type is required", ErrInvalidInput)
	}
	ev, created := s.appendEventLocked(&sess, strings.TrimSpace(in.RunID), evType, in.ClientRequestID, in.Payload, s.clock())
	return ev, created, nil
}

func (s *MemoryStore) PostMessage(_ context.Context, in PostMessageInput) (SessionEvent, TaskRun, Session, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	sess, ok := s.sessions[in.SessionID]
	if !ok {
		return SessionEvent{}, TaskRun{}, Session{}, false, ErrNotFound
	}
	if in.OwnerID != "" && sess.OwnerID != in.OwnerID {
		return SessionEvent{}, TaskRun{}, Session{}, false, ErrForbidden
	}
	reqID := strings.TrimSpace(in.ClientRequestID)
	if reqID != "" {
		if existingRunID, ok := s.runByClientReqKey[sess.ID+"|"+reqID]; ok {
			ev := s.eventByClientReqKey[sess.ID+"|"+reqID]
			return ev, s.runs[existingRunID], sess, false, nil
		}
	}

	now := s.clock()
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
	s.runs[run.ID] = run
	s.runOrder = append(s.runOrder, run.ID)
	if reqID != "" {
		s.runByClientReqKey[sess.ID+"|"+reqID] = run.ID
	}

	sess.Status = "queued"
	ev, _ := s.appendEventLocked(&sess, run.ID, "user.message", reqID, msgPayload, now)
	return ev, run, sess, true, nil
}

func (s *MemoryStore) CancelRun(_ context.Context, ownerID, sessionID, runID string) (TaskRun, SessionEvent, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	sess, ok := s.sessions[sessionID]
	if !ok {
		return TaskRun{}, SessionEvent{}, ErrNotFound
	}
	if ownerID != "" && sess.OwnerID != ownerID {
		return TaskRun{}, SessionEvent{}, ErrForbidden
	}
	run, ok := s.runs[runID]
	if !ok || run.SessionID != sessionID {
		return TaskRun{}, SessionEvent{}, ErrNotFound
	}

	now := s.clock()
	run.Status = "cancelled"
	run.LeaseToken = ""
	run.LeaseExpiresAt = nil
	run.UpdatedAt = now
	s.runs[run.ID] = run

	sess.Status = "cancelled"
	payload, _ := json.Marshal(map[string]any{"run_id": run.ID, "status": "cancelled"})
	ev, _ := s.appendEventLocked(&sess, run.ID, "run.cancelled", "", payload, now)
	return run, ev, nil
}

func (s *MemoryStore) ClaimRun(_ context.Context, in ClaimRunInput) (*TaskRun, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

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

	now := s.clock()
	for _, id := range s.runOrder {
		run := s.runs[id]
		if in.NamespaceID != "" && run.NamespaceID != in.NamespaceID {
			continue
		}
		claimable := run.Status == "queued" ||
			((run.Status == "claimed" || run.Status == "running") && run.LeaseExpiresAt != nil && now.After(*run.LeaseExpiresAt))
		if !claimable {
			continue
		}
		exp := now.Add(time.Duration(leaseSec) * time.Second)
		run.Status = "claimed"
		run.WorkerID = workerID
		run.LeaseToken = newID("lease")
		run.LeaseExpiresAt = &exp
		run.UpdatedAt = now
		s.runs[run.ID] = run

		if sess, ok := s.sessions[run.SessionID]; ok {
			sess.Status = "running"
			sess.UpdatedAt = now
			s.sessions[sess.ID] = sess
		}
		cp := run
		return &cp, nil
	}
	return nil, nil
}

func (s *MemoryStore) RenewRun(_ context.Context, in RenewRunInput) (TaskRun, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	run, ok := s.runs[in.RunID]
	if !ok {
		return TaskRun{}, ErrNotFound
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
	leaseSec := in.LeaseSeconds
	if leaseSec <= 0 {
		leaseSec = 30
	}
	if leaseSec > 600 {
		leaseSec = 600
	}
	now := s.clock()
	exp := now.Add(time.Duration(leaseSec) * time.Second)
	run.LeaseExpiresAt = &exp
	run.UpdatedAt = now
	s.runs[run.ID] = run
	return run, nil
}

func (s *MemoryStore) AppendRunEvent(_ context.Context, in RunEventInput) (SessionEvent, TaskRun, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	run, ok := s.runs[in.RunID]
	if !ok {
		return SessionEvent{}, TaskRun{}, false, ErrNotFound
	}
	if in.LeaseToken != "" && run.LeaseToken != "" && run.LeaseToken != in.LeaseToken {
		return SessionEvent{}, TaskRun{}, false, ErrLeaseMismatch
	}
	sess, ok := s.sessions[run.SessionID]
	if !ok {
		return SessionEvent{}, TaskRun{}, false, ErrNotFound
	}
	evType := strings.TrimSpace(in.EventType)
	if evType == "" {
		return SessionEvent{}, TaskRun{}, false, fmt.Errorf("%w: event_type is required", ErrInvalidInput)
	}

	now := s.clock()
	ev, created := s.appendEventLocked(&sess, run.ID, evType, in.ClientRequestID, in.Payload, now)
	if status := strings.TrimSpace(in.RunStatus); status != "" {
		run.Status = status
		run.UpdatedAt = now
		if status == "completed" || status == "failed" || status == "cancelled" {
			run.LeaseToken = ""
			run.LeaseExpiresAt = nil
		}
		s.runs[run.ID] = run
		sess.Status = status
		sess.UpdatedAt = now
		s.sessions[sess.ID] = sess
	}
	return ev, run, created, nil
}
