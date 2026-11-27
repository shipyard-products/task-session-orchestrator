package tasksession

import (
	"encoding/json"
	"errors"
	"time"
)

var (
	ErrNotFound      = errors.New("not found")
	ErrForbidden     = errors.New("forbidden")
	ErrConflict      = errors.New("conflict")
	ErrInvalidInput  = errors.New("invalid input")
	ErrLeaseMismatch = errors.New("lease mismatch")
)

type Principal struct {
	Subject string   `json:"sub"`
	Email   string   `json:"email,omitempty"`
	Roles   []string `json:"roles,omitempty"`
}

type Namespace struct {
	ID        string          `json:"id"`
	OwnerID   string          `json:"owner_id"`
	Name      string          `json:"name"`
	Metadata  json.RawMessage `json:"metadata"`
	CreatedAt time.Time       `json:"created_at"`
	UpdatedAt time.Time       `json:"updated_at"`
}

type Session struct {
	ID              string          `json:"id"`
	NamespaceID     string          `json:"namespace_id"`
	OwnerID         string          `json:"owner_id"`
	Title           string          `json:"title"`
	Status          string          `json:"status"`
	ClientRequestID string          `json:"client_request_id,omitempty"`
	Metadata        json.RawMessage `json:"metadata"`
	LastSeq         int64           `json:"last_seq"`
	CreatedAt       time.Time       `json:"created_at"`
	UpdatedAt       time.Time       `json:"updated_at"`
}

type SessionEvent struct {
	ID              string          `json:"id"`
	SessionID       string          `json:"session_id"`
	Seq             int64           `json:"seq"`
	RunID           string          `json:"run_id,omitempty"`
	EventType       string          `json:"event_type"`
	ClientRequestID string          `json:"client_request_id,omitempty"`
	Payload         json.RawMessage `json:"payload"`
	CreatedAt       time.Time       `json:"created_at"`
}

type TaskRun struct {
	ID              string          `json:"id"`
	SessionID       string          `json:"session_id"`
	NamespaceID     string          `json:"namespace_id"`
	OwnerID         string          `json:"owner_id"`
	Status          string          `json:"status"`
	ClientRequestID string          `json:"client_request_id,omitempty"`
	Input           json.RawMessage `json:"input"`
	WorkerID        string          `json:"worker_id,omitempty"`
	LeaseToken      string          `json:"lease_token,omitempty"`
	LeaseExpiresAt  *time.Time      `json:"lease_expires_at,omitempty"`
	CreatedAt       time.Time       `json:"created_at"`
	UpdatedAt       time.Time       `json:"updated_at"`
}

type CreateSessionInput struct {
	NamespaceID     string          `json:"namespace_id"`
	OwnerID         string          `json:"-"`
	Title           string          `json:"title"`
	ClientRequestID string          `json:"client_request_id"`
	Metadata        json.RawMessage `json:"metadata"`
}

type AppendEventInput struct {
	SessionID       string          `json:"-"`
	RunID           string          `json:"run_id"`
	EventType       string          `json:"event_type"`
	ClientRequestID string          `json:"client_request_id"`
	Payload         json.RawMessage `json:"payload"`
}

type PostMessageInput struct {
	SessionID       string          `json:"-"`
	OwnerID         string          `json:"-"`
	Content         string          `json:"content"`
	Role            string          `json:"role"`
	ClientRequestID string          `json:"client_request_id"`
	Metadata        json.RawMessage `json:"metadata"`
}

type ClaimRunInput struct {
	WorkerID     string `json:"worker_id"`
	LeaseSeconds int    `json:"lease_seconds"`
	NamespaceID  string `json:"namespace_id"`
}

type RenewRunInput struct {
	RunID        string `json:"-"`
	WorkerID     string `json:"worker_id"`
	LeaseToken   string `json:"lease_token"`
	LeaseSeconds int    `json:"lease_seconds"`
}

type RunEventInput struct {
	RunID           string          `json:"-"`
	WorkerID        string          `json:"worker_id"`
	LeaseToken      string          `json:"lease_token"`
	EventType       string          `json:"event_type"`
	RunStatus       string          `json:"run_status"`
	ClientRequestID string          `json:"client_request_id"`
	Payload         json.RawMessage `json:"payload"`
}

func normalizeJSON(raw json.RawMessage) json.RawMessage {
	if len(raw) == 0 {
		return json.RawMessage(`{}`)
	}
	return raw
}
