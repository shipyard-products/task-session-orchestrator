package tasksession_test

import (
	"bytes"
	"crypto/ed25519"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/ai-workspace-services/task-session-orchestrator/internal/tasksession"
)

func signEdDSA(t *testing.T, priv ed25519.PrivateKey, kid string, claims map[string]any) string {
	t.Helper()
	hdrJSON, _ := json.Marshal(map[string]any{"alg": "EdDSA", "typ": "JWT", "kid": kid})
	claimsJSON, _ := json.Marshal(claims)
	input := base64.RawURLEncoding.EncodeToString(hdrJSON) + "." + base64.RawURLEncoding.EncodeToString(claimsJSON)
	sig := ed25519.Sign(priv, []byte(input))
	return input + "." + base64.RawURLEncoding.EncodeToString(sig)
}

func signHS256(t *testing.T, secret string, claims map[string]any) string {
	t.Helper()
	hdrJSON, _ := json.Marshal(map[string]any{"alg": "HS256", "typ": "JWT"})
	claimsJSON, _ := json.Marshal(claims)
	input := base64.RawURLEncoding.EncodeToString(hdrJSON) + "." + base64.RawURLEncoding.EncodeToString(claimsJSON)
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(input))
	return input + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}

func newTestEnv(t *testing.T) (*httptest.Server, string, string, string) {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("generate ed25519: %v", err)
	}
	jwksSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"keys": []map[string]any{{
				"kty": "OKP",
				"crv": "Ed25519",
				"kid": "test-ed-1",
				"alg": "EdDSA",
				"use": "sig",
				"x":   base64.RawURLEncoding.EncodeToString(pub),
			}},
		})
	}))
	t.Cleanup(jwksSrv.Close)

	hmacSecret := "unit-test-hmac-secret"
	schedToken := "sched-secret-token"
	verifier := tasksession.NewVerifier(tasksession.VerifierConfig{
		JWKSURL:            jwksSrv.URL,
		JWTAccessSecret:    hmacSecret,
		TaskSchedulerToken: schedToken,
	})
	srv := httptest.NewServer(tasksession.NewServer(tasksession.NewMemoryStore(), verifier))
	t.Cleanup(srv.Close)

	edToken := signEdDSA(t, priv, "test-ed-1", map[string]any{
		"sub":   "user-123",
		"email": "alice@svc.plus",
		"exp":   time.Now().Add(time.Hour).Unix(),
	})
	hsToken := signHS256(t, hmacSecret, map[string]any{
		"sub": "user-123",
		"exp": time.Now().Add(time.Hour).Unix(),
	})
	return srv, edToken, hsToken, schedToken
}

func doJSON(t *testing.T, method, url, auth string, body any) *http.Response {
	t.Helper()
	var buf bytes.Buffer
	if body != nil {
		_ = json.NewEncoder(&buf).Encode(body)
	}
	req, err := http.NewRequest(method, url, &buf)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if auth != "" {
		req.Header.Set("Authorization", auth)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("do request %s %s: %v", method, url, err)
	}
	return resp
}

func TestHealthAndAuth(t *testing.T) {
	srv, edToken, hsToken, _ := newTestEnv(t)

	resp := doJSON(t, http.MethodGet, srv.URL+"/healthz", "", nil)
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("healthz status = %d", resp.StatusCode)
	}
	var hz map[string]string
	_ = json.NewDecoder(resp.Body).Decode(&hz)
	if hz["runtime"] != "go-origin" || hz["service"] != "task-session-orchestrator" {
		t.Fatalf("unexpected healthz: %+v", hz)
	}

	resp2 := doJSON(t, http.MethodGet, srv.URL+"/readyz", "", nil)
	defer resp2.Body.Close()
	if resp2.StatusCode != http.StatusOK {
		t.Fatalf("readyz status = %d", resp2.StatusCode)
	}

	// Missing auth -> 401
	unauth := doJSON(t, http.MethodGet, srv.URL+"/api/v1/namespaces", "", nil)
	unauth.Body.Close()
	if unauth.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401, got %d", unauth.StatusCode)
	}

	// EdDSA auth -> 200
	okEd := doJSON(t, http.MethodGet, srv.URL+"/api/v1/namespaces", "Bearer "+edToken, nil)
	okEd.Body.Close()
	if okEd.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 with EdDSA, got %d", okEd.StatusCode)
	}

	// HS256 fallback -> 200
	okHS := doJSON(t, http.MethodGet, srv.URL+"/api/v1/namespaces", "Bearer "+hsToken, nil)
	okHS.Body.Close()
	if okHS.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 with HS256, got %d", okHS.StatusCode)
	}
}

func TestTaskSessionLifecycleAndScheduler(t *testing.T) {
	srv, edToken, _, schedToken := newTestEnv(t)
	userAuth := "Bearer " + edToken
	schedAuth := "Bearer " + schedToken

	// Create session idempotently
	r1 := doJSON(t, http.MethodPost, srv.URL+"/api/v1/namespaces/prod/sessions", userAuth, map[string]any{
		"title":             "Build report",
		"client_request_id": "req-sess-1",
	})
	var sResp1 struct {
		Session tasksession.Session `json:"session"`
	}
	_ = json.NewDecoder(r1.Body).Decode(&sResp1)
	r1.Body.Close()
	if r1.StatusCode != http.StatusCreated || sResp1.Session.ID == "" {
		t.Fatalf("create session failed: status=%d id=%q", r1.StatusCode, sResp1.Session.ID)
	}

	r1Dup := doJSON(t, http.MethodPost, srv.URL+"/api/v1/namespaces/prod/sessions", userAuth, map[string]any{
		"title":             "Build report",
		"client_request_id": "req-sess-1",
	})
	var sRespDup struct {
		Session tasksession.Session `json:"session"`
	}
	_ = json.NewDecoder(r1Dup.Body).Decode(&sRespDup)
	r1Dup.Body.Close()
	if r1Dup.StatusCode != http.StatusOK || sRespDup.Session.ID != sResp1.Session.ID {
		t.Fatalf("expected idempotent replay, got status=%d id=%q", r1Dup.StatusCode, sRespDup.Session.ID)
	}
	sessionID := sResp1.Session.ID

	// Post message -> creates event seq=1 + queued run
	mResp := doJSON(t, http.MethodPost, srv.URL+"/api/v1/sessions/"+sessionID+"/messages", userAuth, map[string]any{
		"content":           "Run nightly diagnostics",
		"client_request_id": "msg-1",
	})
	var msgOut struct {
		Event tasksession.SessionEvent `json:"event"`
		Run   tasksession.TaskRun      `json:"run"`
	}
	_ = json.NewDecoder(mResp.Body).Decode(&msgOut)
	mResp.Body.Close()
	if mResp.StatusCode != http.StatusCreated || msgOut.Event.Seq != 1 || msgOut.Run.Status != "queued" {
		t.Fatalf("post message unexpected: status=%d seq=%d runStatus=%s", mResp.StatusCode, msgOut.Event.Seq, msgOut.Run.Status)
	}

	// Scheduler without token -> 401
	badClaim := doJSON(t, http.MethodPost, srv.URL+"/api/internal/task-scheduler/claim", "", map[string]any{"worker_id": "w1"})
	badClaim.Body.Close()
	if badClaim.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 on claim without token, got %d", badClaim.StatusCode)
	}

	// Scheduler claim
	claimResp := doJSON(t, http.MethodPost, srv.URL+"/api/internal/task-scheduler/claim", schedAuth, map[string]any{
		"worker_id":     "worker-1",
		"lease_seconds": 60,
	})
	var claimOut struct {
		Run *tasksession.TaskRun `json:"run"`
	}
	_ = json.NewDecoder(claimResp.Body).Decode(&claimOut)
	claimResp.Body.Close()
	if claimResp.StatusCode != http.StatusOK || claimOut.Run == nil || claimOut.Run.ID != msgOut.Run.ID {
		t.Fatalf("claim failed: status=%d run=%+v", claimResp.StatusCode, claimOut.Run)
	}

	// Renew lease
	renewResp := doJSON(t, http.MethodPost, srv.URL+"/api/internal/task-scheduler/runs/"+claimOut.Run.ID+"/renew", schedAuth, map[string]any{
		"worker_id":     "worker-1",
		"lease_token":   claimOut.Run.LeaseToken,
		"lease_seconds": 90,
	})
	renewResp.Body.Close()
	if renewResp.StatusCode != http.StatusOK {
		t.Fatalf("renew failed: status=%d", renewResp.StatusCode)
	}

	// Append run event -> seq=2 and mark completed
	evResp := doJSON(t, http.MethodPost, srv.URL+"/api/internal/task-scheduler/runs/"+claimOut.Run.ID+"/events", schedAuth, map[string]any{
		"worker_id":         "worker-1",
		"lease_token":       claimOut.Run.LeaseToken,
		"event_type":        "assistant.message",
		"run_status":        "completed",
		"client_request_id": "run-ev-1",
		"payload":           map[string]any{"text": "All systems green"},
	})
	var evOut struct {
		Event tasksession.SessionEvent `json:"event"`
		Run   tasksession.TaskRun      `json:"run"`
	}
	_ = json.NewDecoder(evResp.Body).Decode(&evOut)
	evResp.Body.Close()
	if evResp.StatusCode != http.StatusCreated || evOut.Event.Seq != 2 || evOut.Run.Status != "completed" {
		t.Fatalf("append run event failed: status=%d seq=%d runStatus=%s", evResp.StatusCode, evOut.Event.Seq, evOut.Run.Status)
	}

	// List events after_seq=1
	listResp := doJSON(t, http.MethodGet, srv.URL+"/api/v1/sessions/"+sessionID+"/events?after_seq=1", userAuth, nil)
	var listOut struct {
		Events []tasksession.SessionEvent `json:"events"`
	}
	_ = json.NewDecoder(listResp.Body).Decode(&listOut)
	listResp.Body.Close()
	if listResp.StatusCode != http.StatusOK || len(listOut.Events) != 1 || listOut.Events[0].Seq != 2 {
		t.Fatalf("list events unexpected: status=%d events=%+v", listResp.StatusCode, listOut.Events)
	}

	// Cancel endpoint
	cancelResp := doJSON(t, http.MethodPost, srv.URL+"/api/v1/sessions/"+sessionID+"/runs/"+claimOut.Run.ID+"/cancel", userAuth, nil)
	cancelResp.Body.Close()
	if cancelResp.StatusCode != http.StatusOK {
		t.Fatalf("cancel failed: status=%d", cancelResp.StatusCode)
	}
}
