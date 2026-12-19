package neuroncompat

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	nb "github.com/PaienNate/neuronb-go"
	"github.com/PaienNate/neuronb-go/plugins/ekuiper"
)

func freeListenPort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen free port: %v", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return port
}

func testStaticAuth(t *testing.T) *StaticAuth {
	t.Helper()
	auth, err := NewStaticAuth(StaticAuthConfig{
		Username: "admin",
		Password: "very-strong-test-password",
		Secret:   []byte("0123456789abcdef0123456789abcdef"),
		TokenTTL: time.Hour,
	})
	if err != nil {
		t.Fatalf("NewStaticAuth: %v", err)
	}
	return auth
}

func doJSON(t *testing.T, r http.Handler, method, path, token string, body any) (int, []byte, http.Header) {
	t.Helper()
	var reader io.Reader
	if body != nil {
		var buf bytes.Buffer
		switch b := body.(type) {
		case string:
			buf.WriteString(b)
		default:
			if err := json.NewEncoder(&buf).Encode(body); err != nil {
				t.Fatalf("encode request body: %v", err)
			}
		}
		reader = &buf
	}
	req := httptest.NewRequest(method, path, reader)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	return rec.Code, rec.Body.Bytes(), rec.Header()
}

func loginToken(t *testing.T, r http.Handler, prefix string) string {
	t.Helper()
	code, body, _ := doJSON(t, r, http.MethodPost, prefix+"/api/login", "", map[string]any{
		"name": "admin",
		"pass": "very-strong-test-password",
	})
	if code != http.StatusOK {
		t.Fatalf("login status=%d body=%s", code, body)
	}
	var lr LoginResponse
	if err := json.Unmarshal(body, &lr); err != nil {
		t.Fatalf("decode login response: %v body=%s", err, body)
	}
	if lr.Token == "" || lr.Role != "Administrator" {
		t.Fatalf("unexpected login response: %+v", lr)
	}
	return lr.Token
}

func TestStaticAuthRejectsInvalidCredentialsAndTokens(t *testing.T) {
	auth := testStaticAuth(t)
	ctx := context.Background()
	if _, err := auth.Login(ctx, LoginRequest{Name: "admin", Pass: "wrong"}); err == nil {
		t.Fatal("expected wrong password to fail")
	}
	if _, err := auth.Login(ctx, LoginRequest{Name: "root", Pass: "very-strong-test-password"}); err == nil {
		t.Fatal("expected wrong username to fail")
	}
	login, err := auth.Login(ctx, LoginRequest{Name: "admin", Pass: "very-strong-test-password"})
	if err != nil {
		t.Fatalf("login: %v", err)
	}
	p, err := auth.Verify(ctx, login.Token)
	if err != nil || p.Username != "admin" || p.Role != "Administrator" {
		t.Fatalf("verify: p=%+v err=%v", p, err)
	}
	// Tampered signature must fail.
	parts := strings.Split(login.Token, ".")
	if len(parts) != 3 {
		t.Fatalf("token is not JWT: %q", login.Token)
	}
	parts[2] = parts[2][:len(parts[2])-2] + "AA"
	if _, err := auth.Verify(ctx, strings.Join(parts, ".")); err == nil {
		t.Fatal("expected tampered token to fail")
	}
	// alg=none token must never be accepted.
	noneToken := "eyJhbGciOiJub25lIiwidHlwIjoiSldUIn0.eyJpc3MiOiJuZXVyb25jb21wYXQiLCJhdWQiOlsibmV1cm9uZXgiXSwiZXhwIjo0MTAyNDQ0ODAwLCJ1c2VybmFtZSI6ImFkbWluIiwiVG9rZW5Ib2xkZXJSb2xlIjoiQWRtaW5pc3RyYXRvciJ9."
	if _, err := auth.Verify(ctx, noneToken); err == nil {
		t.Fatal("expected alg=none token to fail")
	}
}

func TestCredentialAuthUsesHostVerifier(t *testing.T) {
	var called bool
	auth, err := NewCredentialAuth(func(ctx context.Context, username, password string) (Principal, error) {
		called = true
		if username == "alice" && password == "host-checked-password" {
			return Principal{Username: "alice", Role: "Administrator"}, nil
		}
		return Principal{}, ErrInvalidCredentials
	}, CredentialAuthConfig{Secret: []byte("abcdef0123456789abcdef0123456789"), TokenTTL: time.Hour})
	if err != nil {
		t.Fatalf("NewCredentialAuth: %v", err)
	}
	if _, err := auth.Login(context.Background(), LoginRequest{Name: "alice", Pass: "bad"}); err == nil {
		t.Fatal("expected host verifier rejection")
	}
	lr, err := auth.Login(context.Background(), LoginRequest{Name: "alice", Pass: "host-checked-password"})
	if err != nil || !called {
		t.Fatalf("login: resp=%+v called=%v err=%v", lr, called, err)
	}
	p, err := auth.Verify(context.Background(), lr.Token)
	if err != nil || p.Username != "alice" || p.Role != "Administrator" {
		t.Fatalf("verify: p=%+v err=%v", p, err)
	}
}

func TestNeuronCompatOneClickFlowAndEKuiperProxy(t *testing.T) {
	gin.SetMode(gin.TestMode)

	var proxyMu sync.Mutex
	type upstreamReq struct {
		Method string
		Path   string
		Query  string
		Auth   string
		Custom string
		Body   string
	}
	var lastUpstream upstreamReq
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		proxyMu.Lock()
		lastUpstream = upstreamReq{
			Method: r.Method,
			Path:   r.URL.Path,
			Query:  r.URL.RawQuery,
			Auth:   r.Header.Get("Authorization"),
			Custom: r.Header.Get("X-Custom"),
			Body:   string(body),
		}
		proxyMu.Unlock()
		switch r.URL.Path {
		case "/streams":
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("X-Upstream", "ekuiper")
			_, _ = w.Write([]byte(`["neuronStream"]`))
		default:
			w.Header().Set("Content-Type", "text/plain")
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte("created"))
		}
	}))
	defer upstream.Close()

	engine, err := nb.New(nb.WithPlugins(ekuiper.New()), nb.WithAutoDiscover(true))
	if err != nil {
		t.Fatalf("new engine: %v", err)
	}
	defer engine.Close()
	engine.EmbedSource("workshop01_meter01", "electrical_readings").
		SetPlugin("Modbus TCP").
		SetGroupInterval("electrical_readings", 1000).
		SetTagMeta("electrical_readings",
			nb.TagMeta{Name: "current", Type: nb.TagTypeFloat, Attribute: int(nb.TagAttrRead | nb.TagAttrSubscribe), Address: "1!400001", ResolvedType: nb.TagTypeFloat},
			nb.TagMeta{Name: "voltage", Type: nb.TagTypeUint16, Attribute: int(nb.TagAttrRead | nb.TagAttrSubscribe), Address: "1!400003", ResolvedType: nb.TagTypeUint16},
		)

	r := gin.New()
	port := freeListenPort(t)
	_, err = MountGin(r, "/aaa", engine, Options{
		Auth:                     testStaticAuth(t),
		EKuiperAPI:               upstream.URL,
		AutoProvisionDefaultApp:  true,
		DefaultEKuiperListenHost: "127.0.0.1",
		DefaultEKuiperListenPort: port,
		DefaultGroupIntervalMs:   1000,
		DefaultProtocol:          "Modbus TCP",
		EKuiperTimeout:           2 * time.Second,
	})
	if err != nil {
		t.Fatalf("MountGin: %v", err)
	}

	// Default DataProcessing eKuiper app is auto-provisioned with requested NNG listen address.
	node, err := engine.GetNode("DataProcessing")
	if err != nil || node.Plugin != "eKuiper" || node.Running != nb.RunningStateRunning {
		t.Fatalf("default app not provisioned/running: node=%+v err=%v", node, err)
	}
	setting, configured, err := engine.GetNodeSetting("DataProcessing")
	if err != nil || !configured || setting["host"] != "127.0.0.1" {
		t.Fatalf("unexpected default app setting: %+v configured=%v err=%v", setting, configured, err)
	}
	gotPort := 0
	switch v := setting["port"].(type) {
	case int:
		gotPort = v
	case float64:
		gotPort = int(v)
	default:
		t.Fatalf("unexpected default app port type %T", setting["port"])
	}
	if gotPort != port {
		t.Fatalf("unexpected default app port %d want %d", gotPort, port)
	}

	// Auth enforcement on compat routes.
	code, body, _ := doJSON(t, r, http.MethodGet, "/aaa/api/neuron/node?type=1", "", nil)
	if code != http.StatusUnauthorized || !bytes.Contains(body, []byte(`"error":20203`)) || !bytes.Contains(body, []byte(`missing token`)) {
		t.Fatalf("missing token: status=%d body=%s", code, body)
	}
	code, body, _ = doJSON(t, r, http.MethodGet, "/aaa/api/neuron/node?type=1", "tampered.token.value", nil)
	if code != http.StatusUnauthorized || !bytes.Contains(body, []byte(`"error":20204`)) {
		t.Fatalf("invalid token: status=%d body=%s", code, body)
	}
	code, body, _ = doJSON(t, r, http.MethodPost, "/aaa/api/login", "", map[string]any{"username": "admin", "password": "x"})
	if code != http.StatusBadRequest || !bytes.Contains(body, []byte(`"error":20100`)) {
		t.Fatalf("invalid login body: status=%d body=%s", code, body)
	}
	code, body, _ = doJSON(t, r, http.MethodPost, "/aaa/api/login", "", map[string]any{"name": "admin", "pass": "wrong"})
	if code != http.StatusUnauthorized {
		t.Fatalf("wrong login credentials: status=%d body=%s", code, body)
	}

	token := loginToken(t, r, "/aaa")

	// Device/group/tag discovery matches captured NeuronEX shapes.
	code, body, _ = doJSON(t, r, http.MethodGet, "/aaa/api/neuron/node?type=1", token, nil)
	if code != http.StatusOK {
		t.Fatalf("node list: %d %s", code, body)
	}
	var nodesResp struct {
		Nodes []struct {
			Name   string `json:"name"`
			Plugin string `json:"plugin"`
		} `json:"nodes"`
	}
	if err := json.Unmarshal(body, &nodesResp); err != nil || len(nodesResp.Nodes) != 1 || nodesResp.Nodes[0].Name != "workshop01_meter01" || nodesResp.Nodes[0].Plugin != "Modbus TCP" {
		t.Fatalf("unexpected node list: %s err=%v", body, err)
	}
	code, body, _ = doJSON(t, r, http.MethodGet, "/aaa/api/neuron/node?type=2", token, nil)
	if code != http.StatusOK || !bytes.Contains(body, []byte(`"name":"DataProcessing"`)) || !bytes.Contains(body, []byte(`"plugin":"eKuiper"`)) {
		t.Fatalf("northbound node list: %d %s", code, body)
	}
	code, body, _ = doJSON(t, r, http.MethodGet, "/aaa/api/neuron/group?node=workshop01_meter01", token, nil)
	if code != http.StatusOK || !bytes.Contains(body, []byte(`"name":"electrical_readings"`)) || !bytes.Contains(body, []byte(`"tag_count":2`)) || !bytes.Contains(body, []byte(`"interval":1000`)) {
		t.Fatalf("group list: %d %s", code, body)
	}
	code, body, _ = doJSON(t, r, http.MethodGet, "/aaa/api/neuron/tags?node=workshop01_meter01&group=electrical_readings", token, nil)
	if code != http.StatusOK || !bytes.Contains(body, []byte(`"name":"current"`)) || !bytes.Contains(body, []byte(`"resolved_type":9`)) {
		t.Fatalf("tag list: %d %s", code, body)
	}

	// Subscription query/add/update/delete.
	code, body, _ = doJSON(t, r, http.MethodGet, "/aaa/api/neuron/subscribe?app=DataProcessing", token, nil)
	if code != http.StatusOK || !bytes.Contains(body, []byte(`"groups":[]`)) {
		t.Fatalf("initial subscribe list: %d %s", code, body)
	}
	code, body, _ = doJSON(t, r, http.MethodPost, "/aaa/api/neuron/subscribes", token, map[string]any{
		"app": "DataProcessing",
		"groups": []map[string]any{{
			"driver": "workshop01_meter01",
			"group":  "electrical_readings",
		}},
	})
	if code != http.StatusOK || !bytes.Contains(body, []byte(`"error":0`)) {
		t.Fatalf("batch subscribe: %d %s", code, body)
	}
	code, body, _ = doJSON(t, r, http.MethodGet, "/aaa/api/neuron/subscribe?app=DataProcessing&driver=workshop", token, nil)
	if code != http.StatusOK || !bytes.Contains(body, []byte(`"driver":"workshop01_meter01"`)) || !bytes.Contains(body, []byte(`"group":"electrical_readings"`)) {
		t.Fatalf("subscribe list after add: %d %s", code, body)
	}
	code, body, _ = doJSON(t, r, http.MethodPut, "/aaa/api/neuron/subscribe", token, map[string]any{
		"app":         "DataProcessing",
		"driver":      "workshop01_meter01",
		"group":       "electrical_readings",
		"static_tags": map[string]any{"line": "A"},
	})
	if code != http.StatusOK {
		t.Fatalf("update subscribe: %d %s", code, body)
	}
	code, body, _ = doJSON(t, r, http.MethodDelete, "/aaa/api/neuron/subscribe", token, map[string]any{
		"app":    "DataProcessing",
		"driver": "workshop01_meter01",
		"group":  "electrical_readings",
	})
	if code != http.StatusOK {
		t.Fatalf("delete subscribe: %d %s", code, body)
	}

	// eKuiper reverse proxy: preserve method/path/query/body/status/response headers,
	// strip /aaa and /api/ekuiper prefixes, do not forward caller gateway Bearer token.
	code, body, headers := doJSONReqHeaders(t, r, http.MethodGet, "/aaa/api/ekuiper/streams?foo=bar", token, map[string]string{"X-Custom": "abc"})
	if code != http.StatusOK || string(body) != `["neuronStream"]` || headers.Get("X-Upstream") != "ekuiper" {
		t.Fatalf("proxy GET /streams: code=%d body=%q headers=%v", code, body, headers)
	}
	proxyMu.Lock()
	if lastUpstream.Method != http.MethodGet || lastUpstream.Path != "/streams" || lastUpstream.Query != "foo=bar" || lastUpstream.Auth != "" || lastUpstream.Custom != "abc" {
		t.Fatalf("unexpected upstream GET request: %+v", lastUpstream)
	}
	proxyMu.Unlock()

	code, body, _ = doJSONReqHeaders(t, r, http.MethodPost, "/aaa/api/ekuiper/rules", token, map[string]string{"X-Custom": "post"}, map[string]any{"id": "r1"})
	if code != http.StatusCreated || string(body) != "created" {
		t.Fatalf("proxy POST /rules: code=%d body=%q", code, body)
	}
	proxyMu.Lock()
	if lastUpstream.Method != http.MethodPost || lastUpstream.Path != "/rules" || !strings.Contains(lastUpstream.Body, `"id":"r1"`) {
		t.Fatalf("unexpected upstream POST request: %+v", lastUpstream)
	}
	proxyMu.Unlock()

	// Upstream auth injection on a second prefix.
	_, err = MountGin(r, "/bbb", engine, Options{
		Auth:                     testStaticAuth(t),
		EKuiperAPI:               upstream.URL,
		AutoProvisionDefaultApp:  true,
		DefaultEKuiperListenHost: "127.0.0.1",
		DefaultEKuiperListenPort: port,
		EKuiperUpstreamAuth:      &UpstreamAuth{BearerToken: "upstream-secret-token"},
	})
	if err != nil {
		t.Fatalf("MountGin /bbb: %v", err)
	}
	code, body, _ = doJSON(t, r, http.MethodGet, "/bbb/api/ekuiper/streams", token, nil)
	if code != http.StatusOK {
		t.Fatalf("proxy /bbb: code=%d body=%s", code, body)
	}
	proxyMu.Lock()
	if lastUpstream.Auth != "Bearer upstream-secret-token" {
		t.Fatalf("expected injected upstream auth, got %q", lastUpstream.Auth)
	}
	proxyMu.Unlock()
}

func doJSONReqHeaders(t *testing.T, r http.Handler, method, path, token string, headers map[string]string, body ...any) (int, []byte, http.Header) {
	t.Helper()
	var rd io.Reader
	if len(body) > 0 && body[0] != nil {
		buf, err := json.Marshal(body[0])
		if err != nil {
			t.Fatalf("encode body: %v", err)
		}
		rd = bytes.NewReader(buf)
	}
	req := httptest.NewRequest(method, path, rd)
	if len(body) > 0 && body[0] != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	return rec.Code, rec.Body.Bytes(), rec.Header()
}

func TestCompatFallbackMetadataAndProxyFailure(t *testing.T) {
	gin.SetMode(gin.TestMode)
	engine, err := nb.New(nb.WithPlugins(ekuiper.New()), nb.WithAutoDiscover(true))
	if err != nil {
		t.Fatalf("new engine: %v", err)
	}
	defer engine.Close()
	engine.EmbedSource("plc-1", "telemetry")
	engine.PublishValues("plc-1", "telemetry", map[string]any{"temperature": 26.5, "running": true})

	r := gin.New()
	_, err = MountGin(r, "/aaa", engine, Options{
		Auth:                     testStaticAuth(t),
		EKuiperAPI:               "http://127.0.0.1:1",
		AutoProvisionDefaultApp:  true,
		DefaultEKuiperListenHost: "127.0.0.1",
		DefaultEKuiperListenPort: freeListenPort(t),
		DefaultProtocol:          "MQTT",
		EKuiperTimeout:           300 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("MountGin: %v", err)
	}
	token := loginToken(t, r, "/aaa")
	code, body, _ := doJSON(t, r, http.MethodGet, "/aaa/api/neuron/node?type=1", token, nil)
	if code != http.StatusOK || !bytes.Contains(body, []byte(`"plugin":"MQTT"`)) {
		t.Fatalf("fallback node plugin: %d %s", code, body)
	}
	code, body, _ = doJSON(t, r, http.MethodGet, "/aaa/api/neuron/tags?node=plc-1&group=telemetry", token, nil)
	if code != http.StatusOK || !bytes.Contains(body, []byte(`"name":"temperature"`)) || !bytes.Contains(body, []byte(`"resolved_type":10`)) || !bytes.Contains(body, []byte(`"name":"running"`)) {
		t.Fatalf("fallback inferred tags: %d %s", code, body)
	}
	code, body, _ = doJSON(t, r, http.MethodGet, "/aaa/api/ekuiper/streams", token, nil)
	if code != http.StatusBadGateway || !bytes.Contains(body, []byte(`"error":502`)) {
		t.Fatalf("expected 502 on unreachable eKuiper, got %d %s", code, body)
	}
}

func TestCustomAuthFuncs(t *testing.T) {
	gin.SetMode(gin.TestMode)
	engine, err := nb.New(nb.WithPlugins(ekuiper.New()))
	if err != nil {
		t.Fatalf("new engine: %v", err)
	}
	defer engine.Close()
	engine.EmbedSource("dev1", "g1")

	auth := AuthFuncs{
		LoginFn: func(_ context.Context, req LoginRequest) (LoginResponse, error) {
			if req.Name == "host-user" && req.Pass == "host-pass" {
				return LoginResponse{Token: "host-issued-token", Role: "Administrator"}, nil
			}
			return LoginResponse{}, ErrInvalidCredentials
		},
		VerifyFn: func(_ context.Context, token string) (Principal, error) {
			if token != "host-issued-token" {
				return Principal{}, ErrInvalidToken
			}
			return Principal{Username: "host-user", Role: "Administrator"}, nil
		},
	}
	r := gin.New()
	_, err = MountGin(r, "/aaa", engine, Options{
		Auth:                    auth,
		EKuiperAPI:              "http://127.0.0.1:9081",
		AutoProvisionDefaultApp: false,
	})
	if err != nil {
		t.Fatalf("MountGin custom auth: %v", err)
	}
	code, body, _ := doJSON(t, r, http.MethodPost, "/aaa/api/login", "", map[string]any{"name": "host-user", "pass": "host-pass"})
	if code != http.StatusOK || !bytes.Contains(body, []byte(`"host-issued-token"`)) {
		t.Fatalf("custom login: %d %s", code, body)
	}
	code, body, _ = doJSON(t, r, http.MethodGet, "/aaa/api/neuron/node?type=1", "host-issued-token", nil)
	if code != http.StatusOK || !bytes.Contains(body, []byte(`"dev1"`)) {
		t.Fatalf("custom token request: %d %s", code, body)
	}
	// Provider returning a non-allowed role must be denied.
	if _, err := MountGin(r, "/deny", engine, Options{
		Auth: AuthFuncs{
			LoginFn: auth.LoginFn,
			VerifyFn: func(context.Context, string) (Principal, error) {
				return Principal{Username: "viewer", Role: "Viewer"}, nil
			},
		},
		EKuiperAPI: "http://127.0.0.1:9081",
	}); err != nil {
		t.Fatalf("mount deny: %v", err)
	}
	code, body, _ = doJSON(t, r, http.MethodGet, "/deny/api/neuron/node?type=1", "host-issued-token", nil)
	if code != http.StatusForbidden {
		t.Fatalf("expected 403 for non-allowed role, got %d %s", code, body)
	}
}

func TestOptionsValidation(t *testing.T) {
	engine, err := nb.New(nb.WithPlugins(ekuiper.New()))
	if err != nil {
		t.Fatalf("new engine: %v", err)
	}
	defer engine.Close()
	cases := []string{"", "ftp://x:21", "http://user:pass@127.0.0.1:9081", "http://127.0.0.1:9081?x=1", "http://127.0.0.1:9081/#frag"}
	for _, apiURL := range cases {
		if _, err := normalizeSettings(engine, Options{Auth: testStaticAuth(t), EKuiperAPI: apiURL}); err == nil {
			t.Errorf("expected EKuiperAPI %q to be rejected", apiURL)
		}
	}
	if _, err := normalizeSettings(engine, Options{EKuiperAPI: "http://127.0.0.1:9081"}); err == nil {
		t.Fatal("expected nil AuthProvider to be rejected")
	}
	if _, err := normalizeSettings(engine, Options{Auth: testStaticAuth(t), EKuiperAPI: "http://127.0.0.1:9081", EKuiperUpstreamAuth: &UpstreamAuth{Username: "u", BearerToken: "t"}}); err == nil {
		t.Fatal("expected ambiguous upstream auth to be rejected")
	}
	_ = fmt.Sprint // keep fmt for future debugging
}
