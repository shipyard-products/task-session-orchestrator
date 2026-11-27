package tasksession

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"
)

type Server struct {
	store    Store
	verifier *Verifier
	mux      *http.ServeMux
}

func NewServer(store Store, verifier *Verifier) *Server {
	s := &Server{
		store:    store,
		verifier: verifier,
		mux:      http.NewServeMux(),
	}
	s.registerRoutes()
	return s
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mux.ServeHTTP(w, r)
}

func (s *Server) registerRoutes() {
	s.mux.HandleFunc("GET /healthz", s.handleHealthz)
	s.mux.HandleFunc("GET /readyz", s.handleReadyz)

	// Legacy / simplified task-session routes
	s.mux.HandleFunc("POST /api/task-sessions", s.withUserAuth(s.handleCreateTaskSession))
	s.mux.HandleFunc("GET /api/task-sessions/{sessionID}", s.withUserAuth(s.handleGetTaskSession))
	s.mux.HandleFunc("POST /api/task-sessions/{sessionID}/events", s.withUserAuth(s.handleAppendSessionEvent))

	// Versioned v1 routes
	s.mux.HandleFunc("GET /api/v1/namespaces", s.withUserAuth(s.handleListNamespaces))
	s.mux.HandleFunc("GET /api/v1/namespaces/{namespaceID}/sessions", s.withUserAuth(s.handleListNamespaceSessions))
	s.mux.HandleFunc("POST /api/v1/namespaces/{namespaceID}/sessions", s.withUserAuth(s.handleCreateNamespaceSession))
	s.mux.HandleFunc("GET /api/v1/sessions/{sessionID}", s.withUserAuth(s.handleGetTaskSession))
	s.mux.HandleFunc("GET /api/v1/sessions/{sessionID}/events", s.withUserAuth(s.handleListSessionEvents))
	s.mux.HandleFunc("POST /api/v1/sessions/{sessionID}/messages", s.withUserAuth(s.handlePostMessage))
	s.mux.HandleFunc("POST /api/v1/sessions/{sessionID}/runs/{runID}/cancel", s.withUserAuth(s.handleCancelRun))

	// Internal scheduler routes
	s.mux.HandleFunc("POST /api/internal/task-scheduler/claim", s.withSchedulerAuth(s.handleClaimRun))
	s.mux.HandleFunc("POST /api/internal/task-scheduler/runs/{runID}/renew", s.withSchedulerAuth(s.handleRenewRun))
	s.mux.HandleFunc("POST /api/internal/task-scheduler/runs/{runID}/events", s.withSchedulerAuth(s.handleAppendRunEvent))
}

func (s *Server) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{
		"status":  "ok",
		"runtime": "go-origin",
		"service": "task-session-orchestrator",
	})
}

func (s *Server) handleReadyz(w http.ResponseWriter, r *http.Request) {
	if err := s.store.Ping(r.Context()); err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{
			"status":  "not_ready",
			"runtime": "go-origin",
			"error":   err.Error(),
		})
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{
		"status":  "ready",
		"runtime": "go-origin",
	})
}

type authedHandler func(w http.ResponseWriter, r *http.Request, p *Principal)

func (s *Server) withUserAuth(next authedHandler) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		p, err := s.verifier.VerifyBearerToken(r.Context(), r.Header.Get("Authorization"))
		if err != nil {
			writeJSON(w, http.StatusUnauthorized, map[string]string{
				"error":   "unauthorized",
				"message": err.Error(),
			})
			return
		}
		next(w, r, p)
	}
}

func (s *Server) withSchedulerAuth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !s.verifier.VerifySchedulerRequest(r) {
			writeJSON(w, http.StatusUnauthorized, map[string]string{
				"error":   "unauthorized",
				"message": "invalid task scheduler token",
			})
			return
		}
		next(w, r)
	}
}

func (s *Server) handleCreateTaskSession(w http.ResponseWriter, r *http.Request, p *Principal) {
	var in CreateSessionInput
	if err := decodeJSONBody(r, &in); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid_json", "message": err.Error()})
		return
	}
	in.OwnerID = p.Subject
	sess, created, err := s.store.CreateSession(r.Context(), in)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	code := http.StatusCreated
	if !created {
		code = http.StatusOK
	}
	writeJSON(w, code, map[string]any{"session": sess, "created": created})
}

func (s *Server) handleCreateNamespaceSession(w http.ResponseWriter, r *http.Request, p *Principal) {
	var in CreateSessionInput
	if err := decodeJSONBody(r, &in); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid_json", "message": err.Error()})
		return
	}
	in.NamespaceID = r.PathValue("namespaceID")
	in.OwnerID = p.Subject
	sess, created, err := s.store.CreateSession(r.Context(), in)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	code := http.StatusCreated
	if !created {
		code = http.StatusOK
	}
	writeJSON(w, code, map[string]any{"session": sess, "created": created})
}

func (s *Server) handleGetTaskSession(w http.ResponseWriter, r *http.Request, p *Principal) {
	sessionID := r.PathValue("sessionID")
	sess, err := s.store.GetSession(r.Context(), p.Subject, sessionID)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	events, err := s.store.ListEvents(r.Context(), p.Subject, sessionID, 0, 200)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	runs, err := s.store.ListRuns(r.Context(), p.Subject, sessionID)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"session": sess,
		"events":  events,
		"runs":    runs,
	})
}

func (s *Server) handleListNamespaces(w http.ResponseWriter, r *http.Request, p *Principal) {
	list, err := s.store.ListNamespaces(r.Context(), p.Subject)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"namespaces": list})
}

func (s *Server) handleListNamespaceSessions(w http.ResponseWriter, r *http.Request, p *Principal) {
	nsID := r.PathValue("namespaceID")
	list, err := s.store.ListSessions(r.Context(), p.Subject, nsID)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"sessions": list})
}

func (s *Server) handleListSessionEvents(w http.ResponseWriter, r *http.Request, p *Principal) {
	sessionID := r.PathValue("sessionID")
	var afterSeq int64
	if raw := strings.TrimSpace(r.URL.Query().Get("after_seq")); raw != "" {
		v, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || v < 0 {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid_after_seq"})
			return
		}
		afterSeq = v
	}
	limit := 200
	if raw := strings.TrimSpace(r.URL.Query().Get("limit")); raw != "" {
		v, err := strconv.Atoi(raw)
		if err != nil || v <= 0 {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid_limit"})
			return
		}
		limit = v
	}
	events, err := s.store.ListEvents(r.Context(), p.Subject, sessionID, afterSeq, limit)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"events": events})
}

func (s *Server) handleAppendSessionEvent(w http.ResponseWriter, r *http.Request, p *Principal) {
	var in AppendEventInput
	if err := decodeJSONBody(r, &in); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid_json", "message": err.Error()})
		return
	}
	in.SessionID = r.PathValue("sessionID")
	ev, created, err := s.store.AppendEvent(r.Context(), p.Subject, in)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	code := http.StatusCreated
	if !created {
		code = http.StatusOK
	}
	writeJSON(w, code, map[string]any{"event": ev, "created": created})
}

func (s *Server) handlePostMessage(w http.ResponseWriter, r *http.Request, p *Principal) {
	var in PostMessageInput
	if err := decodeJSONBody(r, &in); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid_json", "message": err.Error()})
		return
	}
	in.SessionID = r.PathValue("sessionID")
	in.OwnerID = p.Subject
	ev, run, sess, created, err := s.store.PostMessage(r.Context(), in)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	code := http.StatusCreated
	if !created {
		code = http.StatusOK
	}
	writeJSON(w, code, map[string]any{
		"event":   ev,
		"run":     run,
		"session": sess,
		"created": created,
	})
}

func (s *Server) handleCancelRun(w http.ResponseWriter, r *http.Request, p *Principal) {
	sessionID := r.PathValue("sessionID")
	runID := r.PathValue("runID")
	run, ev, err := s.store.CancelRun(r.Context(), p.Subject, sessionID, runID)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"run": run, "event": ev})
}

func (s *Server) handleClaimRun(w http.ResponseWriter, r *http.Request) {
	var in ClaimRunInput
	if err := decodeJSONBody(r, &in); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid_json", "message": err.Error()})
		return
	}
	run, err := s.store.ClaimRun(r.Context(), in)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"run": run})
}

func (s *Server) handleRenewRun(w http.ResponseWriter, r *http.Request) {
	var in RenewRunInput
	if err := decodeJSONBody(r, &in); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid_json", "message": err.Error()})
		return
	}
	in.RunID = r.PathValue("runID")
	run, err := s.store.RenewRun(r.Context(), in)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"run": run})
}

func (s *Server) handleAppendRunEvent(w http.ResponseWriter, r *http.Request) {
	var in RunEventInput
	if err := decodeJSONBody(r, &in); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid_json", "message": err.Error()})
		return
	}
	in.RunID = r.PathValue("runID")
	ev, run, created, err := s.store.AppendRunEvent(r.Context(), in)
	if err != nil {
		writeStoreError(w, err)
		return
	}
	code := http.StatusCreated
	if !created {
		code = http.StatusOK
	}
	writeJSON(w, code, map[string]any{"event": ev, "run": run, "created": created})
}

func decodeJSONBody(r *http.Request, dst any) error {
	if r.Body == nil {
		return nil
	}
	defer r.Body.Close()
	data, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil {
		return err
	}
	if len(strings.TrimSpace(string(data))) == 0 {
		return nil
	}
	return json.Unmarshal(data, dst)
}

func writeStoreError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, ErrNotFound):
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "not_found", "message": err.Error()})
	case errors.Is(err, ErrForbidden):
		writeJSON(w, http.StatusForbidden, map[string]string{"error": "forbidden", "message": err.Error()})
	case errors.Is(err, ErrLeaseMismatch), errors.Is(err, ErrConflict):
		writeJSON(w, http.StatusConflict, map[string]string{"error": "conflict", "message": err.Error()})
	case errors.Is(err, ErrInvalidInput):
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid_input", "message": err.Error()})
	default:
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "internal_error", "message": err.Error()})
	}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
