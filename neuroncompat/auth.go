package neuroncompat

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

var (
	// ErrInvalidCredentials indicates a failed login attempt.
	ErrInvalidCredentials = errors.New("invalid username or password")
	// ErrMissingToken indicates the Authorization Bearer token was absent.
	ErrMissingToken = errors.New("missing token")
	// ErrInvalidToken indicates a malformed, forged, expired, or otherwise invalid token.
	ErrInvalidToken = errors.New("invalid token")
)

// LoginRequest matches NeuronEX's POST /api/login JSON body.
type LoginRequest struct {
	Name string `json:"name"`
	Pass string `json:"pass"`
}

// LoginResponse matches NeuronEX's POST /api/login JSON response.
type LoginResponse struct {
	Token string `json:"token"`
	Role  string `json:"role"`
}

// Principal is the authenticated identity returned by an AuthProvider.
type Principal struct {
	Username string
	Role     string
	Claims   map[string]any
}

// AuthProvider plugs host authentication into the NeuronEX-compatible gateway.
// Login validates taosExplorer credentials (POST /api/login); Verify validates
// the bearer token on all subsequent /api/neuron/* and /api/ekuiper/* requests.
type AuthProvider interface {
	Login(ctx context.Context, req LoginRequest) (LoginResponse, error)
	Verify(ctx context.Context, token string) (Principal, error)
}

// AuthFuncs adapts functions to an AuthProvider. Both callbacks are required;
// nil callbacks fail closed.
type AuthFuncs struct {
	LoginFn  func(ctx context.Context, req LoginRequest) (LoginResponse, error)
	VerifyFn func(ctx context.Context, token string) (Principal, error)
}

func (a AuthFuncs) Login(ctx context.Context, req LoginRequest) (LoginResponse, error) {
	if a.LoginFn == nil {
		return LoginResponse{}, ErrInvalidCredentials
	}
	resp, err := a.LoginFn(ctx, req)
	if err != nil {
		return LoginResponse{}, err
	}
	if strings.TrimSpace(resp.Token) == "" {
		return LoginResponse{}, ErrInvalidCredentials
	}
	return resp, nil
}

func (a AuthFuncs) Verify(ctx context.Context, token string) (Principal, error) {
	if a.VerifyFn == nil {
		return Principal{}, ErrInvalidToken
	}
	p, err := a.VerifyFn(ctx, token)
	if err != nil {
		return Principal{}, err
	}
	if strings.TrimSpace(p.Username) == "" || strings.TrimSpace(p.Role) == "" {
		return Principal{}, ErrInvalidToken
	}
	return p, nil
}

// ExtractBearerToken parses an Authorization: Bearer <token> header strictly.
func ExtractBearerToken(header string) (string, error) {
	parts := strings.Fields(strings.TrimSpace(header))
	if len(parts) != 2 || !strings.EqualFold(parts[0], "bearer") {
		return "", ErrMissingToken
	}
	if parts[1] == "" || len(parts[1]) > 8192 {
		return "", ErrInvalidToken
	}
	return parts[1], nil
}

type tokenIssuer struct {
	secret   []byte
	issuer   string
	audience string
	ttl      time.Duration
	now      func() time.Time
}

func newTokenIssuer(secret []byte, issuer, audience string, ttl time.Duration) (*tokenIssuer, error) {
	if len(secret) == 0 {
		buf := make([]byte, 32)
		if _, err := rand.Read(buf); err != nil {
			return nil, fmt.Errorf("generate token secret: %w", err)
		}
		secret = buf
	} else {
		if len(secret) < 16 {
			return nil, errors.New("token secret must be at least 16 bytes")
		}
		cp := make([]byte, len(secret))
		copy(cp, secret)
		secret = cp
	}
	if strings.TrimSpace(issuer) == "" {
		issuer = "neuroncompat"
	}
	if strings.TrimSpace(audience) == "" {
		audience = "neuronex"
	}
	if ttl <= 0 {
		ttl = time.Hour
	}
	if ttl < 30*time.Second || ttl > 24*time.Hour {
		return nil, fmt.Errorf("invalid token TTL %s (must be between 30s and 24h)", ttl)
	}
	return &tokenIssuer{secret: secret, issuer: issuer, audience: audience, ttl: ttl, now: time.Now}, nil
}

func (ti *tokenIssuer) issue(username, role string) (string, error) {
	now := ti.now().UTC()
	header := map[string]any{"alg": "HS256", "typ": "JWT"}
	claims := map[string]any{
		"iss":             ti.issuer,
		"aud":             []string{ti.audience},
		"iat":             now.Unix(),
		"exp":             now.Add(ti.ttl).Unix(),
		"username":        username,
		"role":            role,
		"TokenHolderRole": role,
	}
	hb, err := json.Marshal(header)
	if err != nil {
		return "", err
	}
	cb, err := json.Marshal(claims)
	if err != nil {
		return "", err
	}
	h := base64.RawURLEncoding.EncodeToString(hb)
	p := base64.RawURLEncoding.EncodeToString(cb)
	signingInput := h + "." + p
	mac := hmac.New(sha256.New, ti.secret)
	_, _ = mac.Write([]byte(signingInput))
	sig := base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
	return signingInput + "." + sig, nil
}

func (ti *tokenIssuer) verify(token string) (Principal, error) {
	if token == "" || len(token) > 8192 {
		return Principal{}, ErrInvalidToken
	}
	parts := strings.Split(token, ".")
	if len(parts) != 3 {
		return Principal{}, ErrInvalidToken
	}
	hb, err := base64.RawURLEncoding.DecodeString(parts[0])
	if err != nil {
		return Principal{}, ErrInvalidToken
	}
	var header struct {
		Alg string `json:"alg"`
		Typ string `json:"typ"`
	}
	if err := json.Unmarshal(hb, &header); err != nil || header.Alg != "HS256" {
		return Principal{}, ErrInvalidToken
	}
	sig, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil {
		return Principal{}, ErrInvalidToken
	}
	mac := hmac.New(sha256.New, ti.secret)
	_, _ = mac.Write([]byte(parts[0] + "." + parts[1]))
	if !hmac.Equal(sig, mac.Sum(nil)) {
		return Principal{}, ErrInvalidToken
	}
	pb, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return Principal{}, ErrInvalidToken
	}
	dec := json.NewDecoder(strings.NewReader(string(pb)))
	dec.UseNumber()
	var claims map[string]any
	if err := dec.Decode(&claims); err != nil {
		return Principal{}, ErrInvalidToken
	}
	iss, _ := claims["iss"].(string)
	if iss != ti.issuer {
		return Principal{}, ErrInvalidToken
	}
	if !audienceContains(claims["aud"], ti.audience) {
		return Principal{}, ErrInvalidToken
	}
	now := ti.now().Unix()
	exp, ok := numericClaim(claims["exp"])
	if !ok || exp <= now {
		return Principal{}, ErrInvalidToken
	}
	if iat, ok := numericClaim(claims["iat"]); ok && iat > now+300 {
		return Principal{}, ErrInvalidToken
	}
	username, _ := claims["username"].(string)
	role, _ := claims["TokenHolderRole"].(string)
	if role == "" {
		role, _ = claims["role"].(string)
	}
	username = strings.TrimSpace(username)
	role = strings.TrimSpace(role)
	if username == "" || role == "" {
		return Principal{}, ErrInvalidToken
	}
	return Principal{Username: username, Role: role, Claims: claims}, nil
}

func audienceContains(v any, want string) bool {
	switch a := v.(type) {
	case string:
		return a == want
	case []any:
		for _, item := range a {
			if s, ok := item.(string); ok && s == want {
				return true
			}
		}
	case []string:
		for _, s := range a {
			if s == want {
				return true
			}
		}
	}
	return false
}

func numericClaim(v any) (int64, bool) {
	switch n := v.(type) {
	case json.Number:
		i, err := n.Int64()
		return i, err == nil
	case float64:
		return int64(n), true
	case int64:
		return n, true
	case int:
		return int64(n), true
	case string:
		i, err := strconv.ParseInt(n, 10, 64)
		return i, err == nil
	}
	return 0, false
}

// StaticAuthConfig configures the built-in static credential AuthProvider.
// Username, Password, and (if supplied) Secret must be explicitly configured.
type StaticAuthConfig struct {
	Username string
	Password string
	Role     string
	TokenTTL time.Duration
	Secret   []byte
	Issuer   string
	Audience string
}

// StaticAuth validates a single configured credential pair and issues signed
// HMAC-SHA256 JWT tokens compatible with the gateway's Bearer expectations.
type StaticAuth struct {
	usernameHash [32]byte
	passwordHash [32]byte
	role         string
	issuer       *tokenIssuer
}

// NewStaticAuth validates config and returns a fail-closed static authenticator.
func NewStaticAuth(cfg StaticAuthConfig) (*StaticAuth, error) {
	username := strings.TrimSpace(cfg.Username)
	if username == "" {
		return nil, errors.New("static auth username is required")
	}
	if cfg.Password == "" {
		return nil, errors.New("static auth password is required")
	}
	role := strings.TrimSpace(cfg.Role)
	if role == "" {
		role = "Administrator"
	}
	issuer, err := newTokenIssuer(cfg.Secret, cfg.Issuer, cfg.Audience, cfg.TokenTTL)
	if err != nil {
		return nil, err
	}
	return &StaticAuth{
		usernameHash: sha256.Sum256([]byte(username)),
		passwordHash: sha256.Sum256([]byte(cfg.Password)),
		role:         role,
		issuer:       issuer,
	}, nil
}

func (a *StaticAuth) Login(_ context.Context, req LoginRequest) (LoginResponse, error) {
	uh := sha256.Sum256([]byte(req.Name))
	ph := sha256.Sum256([]byte(req.Pass))
	userOK := subtle.ConstantTimeCompare(uh[:], a.usernameHash[:]) == 1
	passOK := subtle.ConstantTimeCompare(ph[:], a.passwordHash[:]) == 1
	if !userOK || !passOK {
		return LoginResponse{}, ErrInvalidCredentials
	}
	token, err := a.issuer.issue(strings.TrimSpace(req.Name), a.role)
	if err != nil {
		return LoginResponse{}, err
	}
	return LoginResponse{Token: token, Role: a.role}, nil
}

func (a *StaticAuth) Verify(_ context.Context, token string) (Principal, error) {
	return a.issuer.verify(token)
}

// CredentialVerifier checks host-managed credentials (LDAP/DB/SSO/password store)
// and returns the authenticated principal. Returning any error denies login.
type CredentialVerifier func(ctx context.Context, username, password string) (Principal, error)

// CredentialAuthConfig configures CredentialAuth. Secret is optional; when empty
// a random per-process HMAC secret is generated (tokens die on restart; taosExplorer
// re-logs in on every poll). Multiple instances must supply the same Secret.
type CredentialAuthConfig struct {
	Secret      []byte
	Issuer      string
	Audience    string
	TokenTTL    time.Duration
	DefaultRole string
}

// CredentialAuth lets hosts reuse their existing credential check while this
// package issues and verifies taosExplorer-compatible bearer tokens.
type CredentialAuth struct {
	verify      CredentialVerifier
	defaultRole string
	issuer      *tokenIssuer
}

// NewCredentialAuth creates a CredentialAuth from a host credential callback.
func NewCredentialAuth(verify CredentialVerifier, cfg CredentialAuthConfig) (*CredentialAuth, error) {
	if verify == nil {
		return nil, errors.New("credential verifier is required")
	}
	role := strings.TrimSpace(cfg.DefaultRole)
	if role == "" {
		role = "Administrator"
	}
	issuer, err := newTokenIssuer(cfg.Secret, cfg.Issuer, cfg.Audience, cfg.TokenTTL)
	if err != nil {
		return nil, err
	}
	return &CredentialAuth{verify: verify, defaultRole: role, issuer: issuer}, nil
}

func (a *CredentialAuth) Login(ctx context.Context, req LoginRequest) (LoginResponse, error) {
	name := strings.TrimSpace(req.Name)
	if name == "" || req.Pass == "" {
		return LoginResponse{}, ErrInvalidCredentials
	}
	principal, err := a.verify(ctx, name, req.Pass)
	if err != nil {
		if errors.Is(err, ErrInvalidCredentials) {
			return LoginResponse{}, ErrInvalidCredentials
		}
		return LoginResponse{}, ErrInvalidCredentials
	}
	username := strings.TrimSpace(principal.Username)
	if username == "" {
		username = name
	}
	role := strings.TrimSpace(principal.Role)
	if role == "" {
		role = a.defaultRole
	}
	token, err := a.issuer.issue(username, role)
	if err != nil {
		return LoginResponse{}, err
	}
	return LoginResponse{Token: token, Role: role}, nil
}

func (a *CredentialAuth) Verify(_ context.Context, token string) (Principal, error) {
	return a.issuer.verify(token)
}
