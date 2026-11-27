package tasksession

import (
	"context"
	"crypto"
	"crypto/ed25519"
	"crypto/hmac"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"net/http"
	"strings"
	"sync"
	"time"
)

const DefaultAccountsJWKSURL = "https://accounts.svc.plus/.well-known/jwks.json"

type VerifierConfig struct {
	JWKSURL            string
	JWTAccessSecret    string
	TaskSchedulerToken string
	HTTPClient         *http.Client
	CacheTTL           time.Duration
	Clock              func() time.Time
}

type Verifier struct {
	jwksURL            string
	jwtAccessSecret    []byte
	taskSchedulerToken string
	httpClient         *http.Client
	cacheTTL           time.Duration
	clock              func() time.Time

	mu        sync.RWMutex
	keys      map[string]any // kid -> ed25519.PublicKey or *rsa.PublicKey
	fetchedAt time.Time
}

type jwksDocument struct {
	Keys []jwkKey `json:"keys"`
}

type jwkKey struct {
	Kty string `json:"kty"`
	Crv string `json:"crv"`
	Kid string `json:"kid"`
	Alg string `json:"alg"`
	Use string `json:"use"`
	X   string `json:"x"`
	N   string `json:"n"`
	E   string `json:"e"`
}

type jwtHeader struct {
	Alg string `json:"alg"`
	Kid string `json:"kid"`
	Typ string `json:"typ"`
}

type jwtClaims struct {
	Sub    string   `json:"sub"`
	UserID string   `json:"user_id"`
	UID    string   `json:"uid"`
	Email  string   `json:"email"`
	Role   string   `json:"role"`
	Roles  []string `json:"roles"`
	Exp    int64    `json:"exp"`
	Nbf    int64    `json:"nbf"`
}

func NewVerifier(cfg VerifierConfig) *Verifier {
	jwksURL := strings.TrimSpace(cfg.JWKSURL)
	if jwksURL == "" {
		jwksURL = DefaultAccountsJWKSURL
	}
	client := cfg.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: 5 * time.Second}
	}
	ttl := cfg.CacheTTL
	if ttl <= 0 {
		ttl = 5 * time.Minute
	}
	clock := cfg.Clock
	if clock == nil {
		clock = time.Now
	}
	var secret []byte
	if strings.TrimSpace(cfg.JWTAccessSecret) != "" {
		secret = []byte(strings.TrimSpace(cfg.JWTAccessSecret))
	}
	return &Verifier{
		jwksURL:            jwksURL,
		jwtAccessSecret:    secret,
		taskSchedulerToken: strings.TrimSpace(cfg.TaskSchedulerToken),
		httpClient:         client,
		cacheTTL:           ttl,
		clock:              clock,
		keys:               make(map[string]any),
	}
}

func (v *Verifier) VerifySchedulerRequest(r *http.Request) bool {
	if v.taskSchedulerToken == "" {
		return false
	}
	token := strings.TrimSpace(r.Header.Get("X-Task-Scheduler-Token"))
	if token == "" {
		if auth := strings.TrimSpace(r.Header.Get("Authorization")); strings.HasPrefix(strings.ToLower(auth), "bearer ") {
			token = strings.TrimSpace(auth[7:])
		}
	}
	if token == "" {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(token), []byte(v.taskSchedulerToken)) == 1
}

func (v *Verifier) VerifyBearerToken(ctx context.Context, authHeader string) (*Principal, error) {
	authHeader = strings.TrimSpace(authHeader)
	if !strings.HasPrefix(strings.ToLower(authHeader), "bearer ") {
		return nil, errors.New("missing bearer token")
	}
	token := strings.TrimSpace(authHeader[7:])
	if token == "" {
		return nil, errors.New("empty bearer token")
	}
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return nil, errors.New("malformed jwt")
	}

	headerBytes, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return nil, fmt.Errorf("invalid jwt header encoding: %w", err)
	}
	var hdr jwtHeader
	if err := json.Unmarshal(headerBytes, &hdr); err != nil {
		return nil, fmt.Errorf("invalid jwt header json: %w", err)
	}

	payloadBytes, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return nil, fmt.Errorf("invalid jwt payload encoding: %w", err)
	}
	sigBytes, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil {
		return nil, fmt.Errorf("invalid jwt signature encoding: %w", err)
	}
	signingInput := []byte(parts[0] + "." + parts[1])

	switch hdr.Alg {
	case "EdDSA":
		pub, err := v.resolvePublicKey(ctx, hdr.Kid)
		if err != nil {
			return nil, err
		}
		edPub, ok := pub.(ed25519.PublicKey)
		if !ok {
			return nil, errors.New("jwks key is not Ed25519")
		}
		if !ed25519.Verify(edPub, signingInput, sigBytes) {
			return nil, errors.New("invalid EdDSA signature")
		}
	case "RS256":
		pub, err := v.resolvePublicKey(ctx, hdr.Kid)
		if err != nil {
			return nil, err
		}
		rsaPub, ok := pub.(*rsa.PublicKey)
		if !ok {
			return nil, errors.New("jwks key is not RSA")
		}
		digest := sha256.Sum256(signingInput)
		if err := rsa.VerifyPKCS1v15(rsaPub, crypto.SHA256, digest[:], sigBytes); err != nil {
			return nil, errors.New("invalid RS256 signature")
		}
	case "HS256":
		if len(v.jwtAccessSecret) == 0 {
			return nil, errors.New("HS256 secret not configured")
		}
		mac := hmac.New(sha256.New, v.jwtAccessSecret)
		mac.Write(signingInput)
		expected := mac.Sum(nil)
		if !hmac.Equal(sigBytes, expected) {
			return nil, errors.New("invalid HS256 signature")
		}
	default:
		return nil, fmt.Errorf("unsupported jwt alg: %s", hdr.Alg)
	}

	var claims jwtClaims
	if err := json.Unmarshal(payloadBytes, &claims); err != nil {
		return nil, fmt.Errorf("invalid jwt claims json: %w", err)
	}

	now := v.clock().Unix()
	if claims.Exp > 0 && now >= claims.Exp {
		return nil, errors.New("token expired")
	}
	if claims.Nbf > 0 && now < claims.Nbf-30 {
		return nil, errors.New("token not yet valid")
	}

	sub := strings.TrimSpace(claims.Sub)
	if sub == "" {
		sub = strings.TrimSpace(claims.UserID)
	}
	if sub == "" {
		sub = strings.TrimSpace(claims.UID)
	}
	if sub == "" {
		return nil, errors.New("missing subject claim")
	}

	roles := claims.Roles
	if len(roles) == 0 && strings.TrimSpace(claims.Role) != "" {
		roles = []string{strings.TrimSpace(claims.Role)}
	}
	return &Principal{
		Subject: sub,
		Email:   strings.TrimSpace(claims.Email),
		Roles:   roles,
	}, nil
}

func (v *Verifier) resolvePublicKey(ctx context.Context, kid string) (any, error) {
	if key, ok := v.lookupCachedKey(kid); ok {
		return key, nil
	}
	if err := v.refreshJWKS(ctx); err != nil {
		return nil, err
	}
	if key, ok := v.lookupCachedKey(kid); ok {
		return key, nil
	}
	return nil, fmt.Errorf("signing key %q not found in jwks", kid)
}

func (v *Verifier) lookupCachedKey(kid string) (any, bool) {
	v.mu.RLock()
	defer v.mu.RUnlock()
	if len(v.keys) == 0 || v.clock().Sub(v.fetchedAt) > v.cacheTTL {
		return nil, false
	}
	if kid != "" {
		k, ok := v.keys[kid]
		return k, ok
	}
	if len(v.keys) == 1 {
		for _, k := range v.keys {
			return k, true
		}
	}
	return nil, false
}

func (v *Verifier) refreshJWKS(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, v.jwksURL, nil)
	if err != nil {
		return err
	}
	resp, err := v.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("fetch jwks: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("fetch jwks unexpected status %d", resp.StatusCode)
	}
	var doc jwksDocument
	if err := json.NewDecoder(resp.Body).Decode(&doc); err != nil {
		return fmt.Errorf("decode jwks: %w", err)
	}
	parsed := make(map[string]any, len(doc.Keys))
	for i, k := range doc.Keys {
		kid := k.Kid
		if kid == "" {
			kid = fmt.Sprintf("key-%d", i)
		}
		switch k.Kty {
		case "OKP":
			if k.Crv != "Ed25519" {
				continue
			}
			raw, err := base64.RawURLEncoding.DecodeString(k.X)
			if err != nil || len(raw) != ed25519.PublicKeySize {
				continue
			}
			parsed[kid] = ed25519.PublicKey(raw)
		case "RSA":
			nBytes, err1 := base64.RawURLEncoding.DecodeString(k.N)
			eBytes, err2 := base64.RawURLEncoding.DecodeString(k.E)
			if err1 != nil || err2 != nil || len(nBytes) == 0 || len(eBytes) == 0 {
				continue
			}
			var e int
			for _, b := range eBytes {
				e = (e << 8) | int(b)
			}
			parsed[kid] = &rsa.PublicKey{
				N: new(big.Int).SetBytes(nBytes),
				E: e,
			}
		}
	}
	v.mu.Lock()
	v.keys = parsed
	v.fetchedAt = v.clock()
	v.mu.Unlock()
	return nil
}
