package northbound_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	nb "github.com/PaienNate/neuronb-go"
	"github.com/PaienNate/neuronb-go/plugins/opcuaserver"
	"github.com/PaienNate/neuronb-go/webui"
)

type capturePlugin struct {
	mu     sync.Mutex
	frames []nb.DataFrame
}

type captureInstance struct {
	parent *capturePlugin
	cfg    map[string]any
}

func (p *capturePlugin) Meta() nb.PluginMeta {
	return nb.PluginMeta{
		Name:             "Capture",
		SchemaName:       "capture",
		Kind:             nb.PluginKindCustom,
		SupportsTopic:    true,
		SupportsBatchSub: true,
	}
}

func (p *capturePlugin) Schema() []nb.SchemaField {
	return []nb.SchemaField{
		{Key: "host", Name: "Host", Type: "string", Attribute: "optional", Default: "127.0.0.1"},
		{Key: "password", Name: "Password", Type: "string", Attribute: "optional", Default: ""},
	}
}

func (p *capturePlugin) NewInstance(_ string, _ nb.RuntimeHooks) nb.PluginInstance {
	return &captureInstance{parent: p}
}

func (i *captureInstance) ApplyConfig(params map[string]any) error {
	i.cfg = params
	return nil
}

func (i *captureInstance) Start(_ context.Context) error  { return nil }
func (i *captureInstance) Stop() error                    { return nil }
func (i *captureInstance) LinkState() nb.LinkState        { return nb.LinkStateConnected }
func (i *captureInstance) ExtraMetrics() []nb.MetricItem  { return nil }
func (i *captureInstance) Publish(_ context.Context, frame nb.DataFrame, _ nb.Subscription) error {
	i.parent.mu.Lock()
	i.parent.frames = append(i.parent.frames, frame)
	i.parent.mu.Unlock()
	return nil
}

func (p *capturePlugin) snapshot() []nb.DataFrame {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := make([]nb.DataFrame, len(p.frames))
	copy(out, p.frames)
	return out
}

func TestSubscribeAttributeReportOnChange(t *testing.T) {
	capPlug := &capturePlugin{}
	eng, err := nb.New(nb.WithPlugins(capPlug))
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	if _, err := eng.CreateNode("cap-1", "Capture"); err != nil {
		t.Fatal(err)
	}
	if err := eng.SetNodeSetting("cap-1", map[string]any{"host": "127.0.0.1"}); err != nil {
		t.Fatal(err)
	}
	if err := eng.AddSubscription(nb.Subscription{App: "cap-1", Source: "PLC-1", Group: "g1"}); err != nil {
		t.Fatal(err)
	}

	// Frame 1: both tags delivered (first observation of subscribe tag).
	eng.Publish(nb.DataFrame{
		Source:    "PLC-1",
		Group:     "g1",
		Timestamp: time.Now(),
		Values: map[string]any{
			"alarm": 0,    // subscribe-only (report on change)
			"temp":  25.0, // normal read tag (always reported)
		},
		Metas: map[string]map[string]any{
			"alarm": {"attribute": nb.TagAttrRead | nb.TagAttrSubscribe},
			"temp":  {"attribute": nb.TagAttrRead},
		},
	})

	// Frame 2: alarm unchanged (0), temp unchanged (25.0) -> alarm omitted, temp still delivered.
	eng.Publish(nb.DataFrame{
		Source:    "PLC-1",
		Group:     "g1",
		Timestamp: time.Now(),
		Values: map[string]any{
			"alarm": 0,
			"temp":  25.0,
		},
		Metas: map[string]map[string]any{
			"alarm": {"attribute": nb.TagAttrRead | nb.TagAttrSubscribe},
			"temp":  {"attribute": nb.TagAttrRead},
		},
	})

	// Frame 3: only subscribe tag unchanged -> whole frame suppressed from fan-out,
	// yet ReadLatest still keeps the latest snapshot.
	eng.Publish(nb.DataFrame{
		Source:    "PLC-1",
		Group:     "g1",
		Timestamp: time.Now(),
		Values: map[string]any{
			"alarm": 0,
		},
		Metas: map[string]map[string]any{
			"alarm": {"attribute": nb.TagAttrRead | nb.TagAttrSubscribe},
		},
	})

	// Frame 4: alarm changes 0 -> 1 -> delivered!
	eng.Publish(nb.DataFrame{
		Source:    "PLC-1",
		Group:     "g1",
		Timestamp: time.Now(),
		Values: map[string]any{
			"alarm": 1,
		},
		Metas: map[string]map[string]any{
			"alarm": {"attribute": nb.TagAttrRead | nb.TagAttrSubscribe},
		},
	})

	deadline := time.Now().Add(2 * time.Second)
	for len(capPlug.snapshot()) < 3 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	time.Sleep(60 * time.Millisecond)

	got := capPlug.snapshot()
	if len(got) != 3 {
		t.Fatalf("expected 3 delivered frames (frame 3 fully suppressed), got %d", len(got))
	}
	if _, hasAlarm := got[0].Values["alarm"]; !hasAlarm {
		t.Fatalf("frame 1 must include initial subscribe tag 'alarm'")
	}
	if _, hasAlarm := got[1].Values["alarm"]; hasAlarm {
		t.Fatalf("frame 2 must omit unchanged subscribe tag 'alarm', got %+v", got[1].Values)
	}
	if _, hasTemp := got[1].Values["temp"]; !hasTemp {
		t.Fatalf("frame 2 must still deliver non-subscribe tag 'temp'")
	}
	if got[2].Values["alarm"] != 1 {
		t.Fatalf("frame 4 expected changed alarm=1, got %+v", got[2].Values)
	}

	// Verify ReadLatest retains full snapshot even after subscribe-only frames.
	latest, ok := eng.ReadLatest("PLC-1", "g1")
	if !ok || latest.Values["alarm"] != 1 {
		t.Fatalf("ReadLatest must hold alarm=1, got ok=%v values=%+v", ok, latest.Values)
	}
}

func TestCopyNodeAndGlobalExportImport(t *testing.T) {
	gin.SetMode(gin.TestMode)
	capPlug := &capturePlugin{}
	eng, err := nb.New(nb.WithPlugins(capPlug))
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	if _, err := eng.CreateNode("app-a", "Capture"); err != nil {
		t.Fatal(err)
	}
	if err := eng.SetNodeSetting("app-a", map[string]any{"host": "10.0.0.1", "password": "secret-password"}); err != nil {
		t.Fatal(err)
	}
	if err := eng.AddSubscription(nb.Subscription{
		App:    "app-a",
		Source: "PLC-01",
		Group:  "g1",
		Params: &nb.SubscriptionParams{Topic: "/custom/topic"},
	}); err != nil {
		t.Fatal(err)
	}

	r := gin.New()
	webui.MountGin(r, "", eng)

	// 1. Clone app via HTTP POST /api/v1/apps/{name}/copy
	copyBody, _ := json.Marshal(map[string]any{"new_name": "app-b"})
	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/api/v1/apps/app-a/copy", bytes.NewReader(copyBody))
	req.Header.Set("Content-Type", "application/json")
	r.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("copyApp status=%d body=%s", w.Code, w.Body.String())
	}

	st, err := eng.GetNodeState("app-b")
	if err != nil {
		t.Fatal(err)
	}
	if st.Running != nb.RunningStateReady {
		t.Fatalf("cloned app should start in READY (2), got %d", st.Running)
	}
	subs, _ := eng.ListSubscriptions("app-b")
	if len(subs) != 1 || subs[0].Params == nil || subs[0].Params.Topic != "/custom/topic" {
		t.Fatalf("cloned subscriptions mismatch: %+v", subs)
	}

	// 2. Export with redact_secrets=true
	w = httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/v2/global/apps?redact_secrets=true", nil))
	if w.Code != http.StatusOK {
		t.Fatalf("exportGlobalApps status=%d body=%s", w.Code, w.Body.String())
	}
	var exported nb.ExportAppsBundle
	if err := json.Unmarshal(w.Body.Bytes(), &exported); err != nil {
		t.Fatal(err)
	}
	if len(exported.Apps) != 2 {
		t.Fatalf("expected 2 exported apps, got %d", len(exported.Apps))
	}
	if exported.Apps[0].Params["password"] != "[REDACTED]" {
		t.Fatalf("expected redacted password, got %v", exported.Apps[0].Params["password"])
	}

	// 3. Import redacted bundle back onto existing app-a: secret must be preserved (not overwritten with [REDACTED])
	// and replace=true with only app-a must drop app-b.
	importPayload := map[string]any{
		"version": "1.0",
		"replace": true,
		"apps": []nb.ExportedApp{
			{
				Name:       "app-a",
				Plugin:     "Capture",
				Configured: true,
				Running:    false,
				Params:     map[string]any{"host": "10.0.0.2", "password": "[REDACTED]"},
				Subscriptions: []nb.Subscription{
					{Source: "PLC-01", Group: "g2"},
				},
			},
			{
				Name:       "app-c",
				Plugin:     "Capture",
				Configured: true,
				Running:    true,
				Params:     map[string]any{"host": "10.0.0.3"},
			},
		},
	}
	impRaw, _ := json.Marshal(importPayload)
	w = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPut, "/api/v2/global/apps", bytes.NewReader(impRaw))
	req.Header.Set("Content-Type", "application/json")
	r.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("importGlobalApps status=%d body=%s", w.Code, w.Body.String())
	}
	var impRes nb.ImportAppsResult
	_ = json.Unmarshal(w.Body.Bytes(), &impRes)
	if impRes.Created != 1 || impRes.Updated != 1 {
		t.Fatalf("expected created=1 updated=1, got %+v", impRes)
	}

	// Verify app-b was removed by replace=true
	if _, err := eng.GetNodeState("app-b"); err == nil {
		t.Fatalf("app-b should have been removed in replace mode")
	}
	// Verify app-a kept its original password while updating host
	paramsA, _, _ := eng.GetNodeSetting("app-a")
	if paramsA["host"] != "10.0.0.2" || paramsA["password"] != "secret-password" {
		t.Fatalf("app-a settings mismatch after redacted merge: %+v", paramsA)
	}
}

func TestOpenTelemetryHookAndOTLPExporter(t *testing.T) {
	gin.SetMode(gin.TestMode)

	var (
		otlpMu       sync.Mutex
		receivedURLs []string
		receivedSpan int
	)
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			ResourceSpans []struct {
				ScopeSpans []struct {
					Spans []map[string]any `json:"spans"`
				} `json:"scopeSpans"`
			} `json:"resourceSpans"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		otlpMu.Lock()
		receivedURLs = append(receivedURLs, r.URL.Path)
		for _, rs := range body.ResourceSpans {
			for _, ss := range rs.ScopeSpans {
				receivedSpan += len(ss.Spans)
			}
		}
		otlpMu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer collector.Close()

	var (
		hookMu    sync.Mutex
		hookNames []string
	)
	capPlug := &capturePlugin{}
	eng, err := nb.New(
		nb.WithPlugins(capPlug),
		nb.WithTraceHook(func(sp nb.TraceSpan) {
			hookMu.Lock()
			hookNames = append(hookNames, sp.Name)
			hookMu.Unlock()
		}),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()
	eng.EmbedSource("PLC-01", "g1").OnWrite(func(_ nb.WriteRequest) error { return nil })

	_, _ = eng.CreateNode("cap-otel", "Capture")
	_ = eng.SetNodeSetting("cap-otel", map[string]any{"host": "127.0.0.1"})
	_ = eng.AddSubscription(nb.Subscription{App: "cap-otel", Source: "PLC-01", Group: "g1"})

	r := gin.New()
	webui.MountGin(r, "", eng)

	// Configure OTel via POST /api/v2/otel
	otelPayload, _ := json.Marshal(nb.OTelConfig{
		Action:         "start",
		CollectorURL:   collector.URL,
		ServiceName:    "test-gw",
		ControlFlag:    true,
		DataFlag:       true,
		DataSampleRate: 1.0,
	})
	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/api/v2/otel", bytes.NewReader(otelPayload))
	req.Header.Set("Content-Type", "application/json")
	r.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("setOtelConfig status=%d body=%s", w.Code, w.Body.String())
	}

	// Emit both data publish and control write spans
	eng.Publish(nb.DataFrame{
		Source:    "PLC-01",
		Group:     "g1",
		Timestamp: time.Now(),
		Values:    map[string]any{"temp": 42.1},
	})
	if err := eng.WriteTag(nb.WriteRequest{
		App:    "http-api",
		Source: "PLC-01",
		Group:  "g1",
		Tag:    "setpoint",
		Value:  50,
	}); err != nil {
		t.Fatal(err)
	}

	// Stop OTel to flush queued spans immediately
	stopPayload, _ := json.Marshal(nb.OTelConfig{Action: "stop"})
	w = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "/api/v2/otel", bytes.NewReader(stopPayload))
	req.Header.Set("Content-Type", "application/json")
	r.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("stop OTel status=%d", w.Code)
	}

	hookMu.Lock()
	gotHooks := append([]string(nil), hookNames...)
	hookMu.Unlock()
	if len(gotHooks) < 2 {
		t.Fatalf("expected trace hook to receive publish/dispatch/write spans, got %v", gotHooks)
	}

	otlpMu.Lock()
	spans := receivedSpan
	urls := append([]string(nil), receivedURLs...)
	otlpMu.Unlock()
	if spans < 2 || len(urls) == 0 || urls[0] != "/v1/traces" {
		t.Fatalf("expected OTLP collector to receive >=2 spans on /v1/traces, got spans=%d urls=%v", spans, urls)
	}
}

func TestOpcuaCertManagementAndReadPaginateWritable(t *testing.T) {
	gin.SetMode(gin.TestMode)
	pkiDir := t.TempDir()

	eng, err := nb.New(nb.WithPlugins(opcuaserver.New(opcuaserver.WithPKIBaseDir(pkiDir))))
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	if _, err := eng.CreateNode("opc-cert-test", "OPC UA Server"); err != nil {
		t.Fatal(err)
	}

	// Register writable vs read-only tag for /api/v2/read/paginate verification
	src := eng.EmbedSource("PLC-01", "g1")
	src.SetWritableTags("g1", "setpoint")
	src.OnWrite(func(_ nb.WriteRequest) error { return nil })
	eng.Publish(nb.DataFrame{
		Source:    "PLC-01",
		Group:     "g1",
		Timestamp: time.Now(),
		Values: map[string]any{
			"temp":     23.4,
			"setpoint": 25.0,
		},
	})

	r := gin.New()
	webui.MountGin(r, "", eng)

	// 1. Verify /api/v2/read/paginate includes writable flag and timestamp
	readReq, _ := json.Marshal(map[string]any{"node": "PLC-01", "group": "g1"})
	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/api/v2/read/paginate", bytes.NewReader(readReq))
	req.Header.Set("Content-Type", "application/json")
	r.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("readTagsPaginate status=%d body=%s", w.Code, w.Body.String())
	}
	var readResp struct {
		Timestamp int64 `json:"timestamp"`
		Tags      []struct {
			Name     string `json:"name"`
			Writable bool   `json:"writable"`
		} `json:"tags"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &readResp); err != nil {
		t.Fatal(err)
	}
	if readResp.Timestamp == 0 || len(readResp.Tags) != 2 {
		t.Fatalf("unexpected readResp: %+v", readResp)
	}
	writableMap := map[string]bool{}
	for _, tg := range readResp.Tags {
		writableMap[tg.Name] = tg.Writable
	}
	if !writableMap["setpoint"] || writableMap["temp"] {
		t.Fatalf("expected setpoint=writable, temp=readonly, got %+v", writableMap)
	}

	// 2. Self-sign server cert via POST /api/v2/certs/self-signed
	ssBody, _ := json.Marshal(map[string]any{"app_name": "opc-cert-test", "days_valid": 365})
	w = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "/api/v2/certs/self-signed", bytes.NewReader(ssBody))
	req.Header.Set("Content-Type", "application/json")
	r.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("selfSignServerCert status=%d body=%s", w.Code, w.Body.String())
	}

	// 3. Export DER via GET /api/v2/certs/server/export
	w = httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/v2/certs/server/export?app_name=opc-cert-test", nil))
	if w.Code != http.StatusOK || len(w.Body.Bytes()) < 100 {
		t.Fatalf("exportServerCert status=%d len=%d", w.Code, w.Body.Len())
	}
	if _, err := x509.ParseCertificate(w.Body.Bytes()); err != nil {
		t.Fatalf("exported DER is not valid x509: %v", err)
	}

	// 4. Simulate a rejected client certificate placed in {pkiDir}/opc-cert-test/rejected/certs/
	clientDER, clientPEM := makeTestClientCert(t, "UaExpert-Client")
	rejDir := filepath.Join(pkiDir, "opc-cert-test", "rejected", "certs")
	if err := os.MkdirAll(rejDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(rejDir, "client.der"), clientDER, 0o644); err != nil {
		t.Fatal(err)
	}

	// List client certs -> should show 1 rejected cert (trust_status=0)
	w = httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/v2/certs/client?app_name=opc-cert-test", nil))
	if w.Code != http.StatusOK {
		t.Fatalf("listClientCerts status=%d body=%s", w.Code, w.Body.String())
	}
	var listResp struct {
		Certs []nb.ClientCertInfo `json:"certs"`
	}
	_ = json.Unmarshal(w.Body.Bytes(), &listResp)
	if len(listResp.Certs) != 1 || listResp.Certs[0].TrustStatus != 0 {
		t.Fatalf("expected 1 rejected cert, got %+v", listResp.Certs)
	}
	fp := listResp.Certs[0].Fingerprint

	// Trust the rejected cert -> trust_status becomes 1
	trustBody, _ := json.Marshal(map[string]any{"app_name": "opc-cert-test", "fingerprint": fp})
	w = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "/api/v2/certs/client/trust", bytes.NewReader(trustBody))
	req.Header.Set("Content-Type", "application/json")
	r.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("trustClientCert status=%d body=%s", w.Code, w.Body.String())
	}

	// Delete the trusted cert
	w = httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest(http.MethodDelete, "/api/v2/certs/client?app_name=opc-cert-test&fingerprint="+fp, nil))
	if w.Code != http.StatusNoContent && w.Code != http.StatusOK {
		t.Fatalf("deleteClientCert status=%d body=%s", w.Code, w.Body.String())
	}

	// Upload a client cert directly via PEM -> should appear as trusted (1)
	upBody, _ := json.Marshal(map[string]any{"app_name": "opc-cert-test", "cert": string(clientPEM)})
	w = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "/api/v2/certs/client", bytes.NewReader(upBody))
	req.Header.Set("Content-Type", "application/json")
	r.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("uploadClientCert status=%d body=%s", w.Code, w.Body.String())
	}
	var uploaded nb.ClientCertInfo
	_ = json.Unmarshal(w.Body.Bytes(), &uploaded)
	if uploaded.TrustStatus != 1 {
		t.Fatalf("uploaded client cert should be trusted (1), got %+v", uploaded)
	}

	// Path traversal fingerprint must be rejected
	w = httptest.NewRecorder()
	r.ServeHTTP(w, httptest.NewRequest(http.MethodDelete, "/api/v2/certs/client?app_name=opc-cert-test&fingerprint=../../etc/passwd", nil))
	if w.Code == http.StatusOK || w.Code == http.StatusNoContent {
		t.Fatalf("expected invalid fingerprint to fail, got status=%d", w.Code)
	}
}

func makeTestClientCert(t *testing.T, cn string) (der []byte, pemBytes []byte) {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(42),
		Subject:      pkix.Name{CommonName: cn},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
	}
	der, err = x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	pemBytes = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	return der, pemBytes
}
