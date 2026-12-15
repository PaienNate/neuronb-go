package northbound_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	nb "github.com/PaienNate/neuronb-go"
	"github.com/PaienNate/neuronb-go/api"
	"github.com/PaienNate/neuronb-go/plugins/ekuiper"
	"github.com/PaienNate/neuronb-go/plugins/kafka"
	"github.com/PaienNate/neuronb-go/plugins/monitor"
	"github.com/PaienNate/neuronb-go/plugins/mqtt"
	"github.com/PaienNate/neuronb-go/plugins/mqttv2"
	"github.com/PaienNate/neuronb-go/plugins/webhook"
	"github.com/PaienNate/neuronb-go/webui"
)

func TestSchemaOrderPreserved(t *testing.T) {
	fields := mqtt.New().Schema()
	if len(fields) < 10 {
		t.Fatalf("expected mqtt schema fields, got %d", len(fields))
	}
	if fields[0].Key != "version" || fields[1].Key != "client-id" || fields[2].Key != "qos" {
		t.Fatalf("schema order not preserved: got %q, %q, %q", fields[0].Key, fields[1].Key, fields[2].Key)
	}

	expanded := nb.ExpandSchemaDefaults(fields)
	cid, _ := expanded[1].Default.(string)
	if cid == "neuron_${random_str}" || len(cid) < 10 {
		t.Fatalf("expected ${random_str} to be expanded, got %q", cid)
	}

	kFields := kafka.New().Schema()
	if len(kFields) < 5 || kFields[0].Key != "broker" || kFields[1].Key != "topic" {
		t.Fatalf("kafka schema order unexpected: first=%q second=%q", kFields[0].Key, kFields[1].Key)
	}
}

func TestEngineFanoutAndPersistence(t *testing.T) {
	var receivedCount atomic.Int32
	var lastPayload atomic.Value

	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		lastPayload.Store(string(body))
		receivedCount.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer receiver.Close()

	storePath := filepath.Join(t.TempDir(), "nb-state.json")
	engine, err := nb.New(
		nb.WithStore(nb.NewJSONFileStore(storePath)),
		nb.WithPlugins(mqtt.New(), kafka.New(), webhook.New()),
		nb.WithAutoDiscover(true),
	)
	if err != nil {
		t.Fatalf("new engine: %v", err)
	}

	engine.RegisterSource("MQTT-Parser", "telemetry")

	if _, err := engine.CreateNode("wh-1", "Webhook"); err != nil {
		t.Fatalf("create node: %v", err)
	}
	if err := engine.SetNodeSetting("wh-1", map[string]any{
		"url":        receiver.URL,
		"format":     nb.UploadFormatValues,
		"timeout-ms": 2000,
	}); err != nil {
		t.Fatalf("set setting: %v", err)
	}
	if err := engine.AddSubscription(nb.Subscription{
		App:    "wh-1",
		Source: "MQTT-Parser",
		Group:  "telemetry",
	}); err != nil {
		t.Fatalf("add sub: %v", err)
	}

	engine.PublishValues("MQTT-Parser", "telemetry", map[string]any{
		"temp": 42.5,
		"rpm":  1500,
	})

	deadline := time.Now().Add(3 * time.Second)
	for receivedCount.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if receivedCount.Load() != 1 {
		t.Fatalf("expected 1 webhook delivery, got %d", receivedCount.Load())
	}

	raw, _ := lastPayload.Load().(string)
	var parsed map[string]any
	if err := json.Unmarshal([]byte(raw), &parsed); err != nil {
		t.Fatalf("invalid json payload %q: %v", raw, err)
	}
	if parsed["node"] != "MQTT-Parser" || parsed["group"] != "telemetry" {
		t.Fatalf("unexpected payload metadata: %v", parsed)
	}

	// Verify rename migrates subscriptions cleanly.
	if _, err := engine.RenameNode("wh-1", "wh-renamed"); err != nil {
		t.Fatalf("rename node: %v", err)
	}
	subs, err := engine.ListSubscriptions("wh-renamed")
	if err != nil || len(subs) != 1 || subs[0].App != "wh-renamed" {
		t.Fatalf("expected subscription migrated after rename, got %+v err=%v", subs, err)
	}
	_ = engine.Close()

	// Reload from JSONFileStore and verify durable restoration.
	reloaded, err := nb.New(
		nb.WithStore(nb.NewJSONFileStore(storePath)),
		nb.WithPlugins(mqtt.New(), kafka.New(), webhook.New()),
	)
	if err != nil {
		t.Fatalf("reload engine: %v", err)
	}
	defer reloaded.Close()

	nodes := reloaded.ListNodes()
	if len(nodes) != 1 || nodes[0].Name != "wh-renamed" || nodes[0].Running != nb.RunningStateRunning {
		t.Fatalf("unexpected reloaded nodes: %+v", nodes)
	}
}

func TestHumaGinAPIEndpoints(t *testing.T) {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	engine, err := nb.New(nb.WithPlugins(mqtt.New(), kafka.New(), webhook.New()))
	if err != nil {
		t.Fatalf("new engine: %v", err)
	}
	defer engine.Close()

	engine.RegisterSource("MQTT-Parser", "telemetry", "alarm")
	api.MountGin(r, "", engine)

	// 1. Create MQTT app via Huma POST /api/v1/apps
	reqBody := bytes.NewBufferString(`{"name":"mqtt-app-1","plugin":"MQTT"}`)
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/api/v1/apps", reqBody)
	req.Header.Set("Content-Type", "application/json")
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("create app status=%d body=%s", rec.Code, rec.Body.String())
	}

	// 2. Fetch schema via GET /api/v1/schemas/mqtt
	rec = httptest.NewRecorder()
	r.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/schemas/mqtt", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("get schema status=%d body=%s", rec.Code, rec.Body.String())
	}

	// 3. Subscribe via POST /api/v1/apps/mqtt-app-1/subscriptions
	subBody := bytes.NewBufferString(`{"source":"MQTT-Parser","group":"telemetry","params":{"topic":"/demo/t1"}}`)
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "/api/v1/apps/mqtt-app-1/subscriptions", subBody)
	req.Header.Set("Content-Type", "application/json")
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusNoContent && rec.Code != http.StatusOK {
		t.Fatalf("add sub status=%d body=%s", rec.Code, rec.Body.String())
	}

	// 4. List subscriptions via GET /api/v1/apps/mqtt-app-1/subscriptions
	rec = httptest.NewRecorder()
	r.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/apps/mqtt-app-1/subscriptions", nil))
	if rec.Code != http.StatusOK || !bytes.Contains(rec.Body.Bytes(), []byte("/demo/t1")) {
		t.Fatalf("list subs status=%d body=%s", rec.Code, rec.Body.String())
	}
}

func TestEmbeddedWebUIMountGin(t *testing.T) {
	gin.SetMode(gin.TestMode)
	r := gin.New()
	engine, err := nb.New(nb.WithPlugins(mqtt.New(), kafka.New(), webhook.New()))
	if err != nil {
		t.Fatalf("new engine: %v", err)
	}
	defer engine.Close()

	// Mount under sub-path "/northbound" to verify both embedded UI and prefixed Huma API.
	webui.MountGin(r, "/northbound", engine)

	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/northbound/", nil))
	if rec.Code != http.StatusOK || !bytes.Contains(rec.Body.Bytes(), []byte(`<div id="app"></div>`)) {
		t.Fatalf("embedded UI status=%d body=%s", rec.Code, rec.Body.String())
	}

	rec = httptest.NewRecorder()
	r.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/northbound/api/v1/plugins", nil))
	if rec.Code != http.StatusOK || !bytes.Contains(rec.Body.Bytes(), []byte(`"MQTT"`)) {
		t.Fatalf("prefixed plugins API status=%d body=%s", rec.Code, rec.Body.String())
	}

	rec = httptest.NewRecorder()
	r.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/northbound/openapi.json", nil))
	if rec.Code != http.StatusOK || !bytes.Contains(rec.Body.Bytes(), []byte(`"listApps"`)) {
		t.Fatalf("prefixed openapi.json status=%d", rec.Code)
	}
}

func TestCustomSchemaAndProtobuf(t *testing.T) {
	tpl := `{
		"ts": "${timestamp}",
		"dev": "${node}",
		"grp": "${group}",
		"const_num": 42,
		"nested": {
			"vals": "${tag_values}",
			"tags": "${tags}",
			"errs": "${tag_error_values}",
			"err_arr": "${tag_errors}",
			"static_kv": "${static_tag_values}",
			"static_arr": "${static_tags}"
		}
	}`
	nodes, err := nb.ParseCustomSchema(tpl)
	if err != nil {
		t.Fatalf("parse valid custom schema: %v", err)
	}

	frame := nb.DataFrame{
		Source:    "MQTT-Parser",
		Group:     "telemetry",
		Timestamp: time.UnixMilli(1700000000123),
		Values:    map[string]any{"temp": 26.5},
		Errors:    map[string]int{"bad_sensor": 2001},
		Metas:     map[string]map[string]any{"temp": {"unit": "C"}},
	}
	sub := nb.Subscription{
		App:    "mqtt-1",
		Source: "MQTT-Parser",
		Group:  "telemetry",
		Params: &nb.SubscriptionParams{StaticTags: map[string]any{"site": "SZ"}},
	}

	out, err := nb.EncodeCustomSchema(nodes, true, frame, sub)
	if err != nil {
		t.Fatalf("encode custom schema: %v", err)
	}

	var decoded map[string]any
	if err := json.Unmarshal(out, &decoded); err != nil {
		t.Fatalf("custom schema output is not valid json: %s err=%v", string(out), err)
	}
	if ts, ok := decoded["ts"].(float64); !ok || int64(ts) != 1700000000123 {
		t.Fatalf("expected integer timestamp 1700000000123, got %T %v", decoded["ts"], decoded["ts"])
	}
	if decoded["dev"] != "MQTT-Parser" || decoded["const_num"].(float64) != 42 {
		t.Fatalf("unexpected decoded top fields: %v", decoded)
	}

	// Reject unknown placeholder
	if _, err := nb.ParseCustomSchema(`{"bad": "${unknown_var}"}`); err == nil {
		t.Fatal("expected error for unsupported placeholder")
	}
	// Reject >3 levels nesting
	if _, err := nb.ParseCustomSchema(`{"a":{"b":{"c":{"d":1}}}}`); err == nil {
		t.Fatal("expected error for nesting depth > 3")
	}

	// Protobuf wire format
	pbBytes := nb.EncodeProtobufReport(true, frame, sub)
	if len(pbBytes) == 0 || !bytes.Contains(pbBytes, []byte("MQTT-Parser")) {
		t.Fatalf("unexpected protobuf report bytes len=%d", len(pbBytes))
	}
}

func TestSingletonMonitorAndPluginConfigs(t *testing.T) {
	engine, err := nb.New(nb.WithPlugins(
		monitor.New(),
		mqtt.New(),
		mqttv2.New(),
		mqtt.NewAWSIoT(),
		mqtt.NewAzureIoT(),
		kafka.New(),
		ekuiper.New(),
		webhook.New(),
	))
	if err != nil {
		t.Fatalf("new engine: %v", err)
	}
	defer engine.Close()

	// 1. Singleton "monitor" node is automatically created and protected from rename/delete/duplicate creation.
	mon, err := engine.GetNode("monitor")
	if err != nil || !mon.Single {
		t.Fatalf("expected singleton monitor node, got %+v err=%v", mon, err)
	}
	if err := engine.DeleteNode("monitor"); err == nil {
		t.Fatal("expected deleting singleton monitor to fail")
	}
	if _, err := engine.RenameNode("monitor", "monitor-2"); err == nil {
		t.Fatal("expected renaming singleton monitor to fail")
	}
	if _, err := engine.CreateNode("monitor-dup", "Monitor"); err == nil {
		t.Fatal("expected manual creation of singleton Monitor plugin to fail")
	}

	// 2. Kafka SCRAM-SHA-256 SASL config applies cleanly.
	if _, err := engine.CreateNode("kf-1", "Kafka"); err != nil {
		t.Fatalf("create kafka node: %v", err)
	}
	if err := engine.SetNodeSetting("kf-1", map[string]any{
		"broker":            "127.0.0.1:19092",
		"topic":             "industrial-telemetry",
		"security-protocol": 1, // SASL_PLAINTEXT
		"sasl-mechanism":    1, // SCRAM-SHA-256
		"sasl-username":     "alice",
		"sasl-password":     "secret",
	}); err != nil {
		t.Fatalf("kafka SASL setting failed: %v", err)
	}

	// 3. MQTT cache-mem-size > cache-disk-size is rejected per Neuron C validation rules.
	if _, err := engine.CreateNode("mq-1", "MQTT"); err != nil {
		t.Fatalf("create mqtt node: %v", err)
	}
	if err := engine.SetNodeSetting("mq-1", map[string]any{
		"host":            "127.0.0.1",
		"port":            1883,
		"client-id":       "c1",
		"offline-cache":   true,
		"cache-mem-size":  64,
		"cache-disk-size": 16,
	}); err == nil {
		t.Fatal("expected error when cache-mem-size > cache-disk-size")
	}
}

func TestMQTTFormatsMatchEMQXDocs(t *testing.T) {
	frame := nb.DataFrame{
		Source:    "modbus",
		Group:     "grp",
		Timestamp: time.UnixMilli(1650006388943),
		Values: map[string]any{
			"tag_bool":   true,
			"tag_int":    123,
			"tag_float":  1.23,
			"tag_string": "abcd",
		},
		Errors: map[string]int{
			"tag_err": 2014,
		},
	}
	sub := nb.Subscription{
		App:    "mqtt-1",
		Source: "modbus",
		Group:  "grp",
		Params: &nb.SubscriptionParams{
			StaticTags: map[string]any{
				"location": "sh",
				"tag_int":  999, // duplicate name tests overwrite vs append behavior
				"extra":    []int{1, 2}, // complex type must serialize as JSON string per docs/schema.c
			},
		},
	}

	// 1. Values-format: includes timestamp, node, group, values, errors, metas; static_tags overwrites same name
	raw, err := nb.FormatPayload(nb.UploadFormatValues, "", true, frame, sub)
	if err != nil {
		t.Fatalf("values-format failed: %v", err)
	}
	var valDoc map[string]any
	if err := json.Unmarshal(raw, &valDoc); err != nil {
		t.Fatalf("unmarshal values-format: %v", err)
	}
	if _, ok := valDoc["metas"].(map[string]any); !ok {
		t.Fatalf("values-format missing metas object: %s", string(raw))
	}
	vals := valDoc["values"].(map[string]any)
	if vals["tag_int"].(float64) != 999 || vals["location"] != "sh" || vals["extra"] != "[1,2]" {
		t.Fatalf("values-format static tag merge mismatch: %v", vals)
	}
	errs := valDoc["errors"].(map[string]any)
	if errs["tag_err"].(float64) != 2014 {
		t.Fatalf("values-format errors mismatch: %v", errs)
	}

	// 2. Tags-format: tags array appends static_tags (duplicate name appears twice) and respects upload_err=false
	raw, err = nb.FormatPayload(nb.UploadFormatTags, "", false, frame, sub)
	if err != nil {
		t.Fatalf("tags-format failed: %v", err)
	}
	var tagsDoc struct {
		Tags []map[string]any `json:"tags"`
	}
	if err := json.Unmarshal(raw, &tagsDoc); err != nil {
		t.Fatalf("unmarshal tags-format: %v", err)
	}
	// 4 driver values + 3 static tags = 7 items (no error tag because upload_err=false)
	if len(tagsDoc.Tags) != 7 {
		t.Fatalf("expected 7 tags in tags-format (4 values + 3 static), got %d: %s", len(tagsDoc.Tags), string(raw))
	}
	for _, item := range tagsDoc.Tags {
		if _, hasErr := item["error"]; hasErr {
			t.Fatalf("unexpected error tag when upload_err=false: %v", item)
		}
	}

	// 3. ECP-format: emits "tags" with name/value/type (1=bool,2=int,3=float,4=string), never emits errors
	raw, err = nb.FormatPayload(nb.UploadFormatECP, "", true, frame, nb.Subscription{App: "mqtt-1", Source: "modbus", Group: "grp"})
	if err != nil {
		t.Fatalf("ecp-format failed: %v", err)
	}
	var ecpDoc struct {
		Tags []struct {
			Name  string `json:"name"`
			Value any    `json:"value"`
			Type  int    `json:"type"`
		} `json:"tags"`
	}
	if err := json.Unmarshal(raw, &ecpDoc); err != nil {
		t.Fatalf("unmarshal ecp-format: %v", err)
	}
	if len(ecpDoc.Tags) != 4 {
		t.Fatalf("expected 4 valid tags in ecp-format (excluding error tag), got %d: %s", len(ecpDoc.Tags), string(raw))
	}
	gotTypes := map[string]int{}
	for _, item := range ecpDoc.Tags {
		gotTypes[item.Name] = item.Type
	}
	if gotTypes["tag_bool"] != 1 || gotTypes["tag_int"] != 2 || gotTypes["tag_float"] != 3 || gotTypes["tag_string"] != 4 {
		t.Fatalf("unexpected ecp types: %v (raw=%s)", gotTypes, string(raw))
	}

	// 4. All-error frame with upload_err=false (or ECP-format) returns ErrSkipPublish
	errOnlyFrame := nb.DataFrame{
		Source:    "modbus",
		Group:     "grp",
		Timestamp: time.Now(),
		Errors:    map[string]int{"bad": 2014},
	}
	if _, err := nb.FormatPayload(nb.UploadFormatValues, "", false, errOnlyFrame, nb.Subscription{}); !errors.Is(err, nb.ErrSkipPublish) {
		t.Fatalf("expected ErrSkipPublish for values-format when all errored & upload_err=false, got %v", err)
	}
	if _, err := nb.FormatPayload(nb.UploadFormatECP, "", true, errOnlyFrame, nb.Subscription{}); !errors.Is(err, nb.ErrSkipPublish) {
		t.Fatalf("expected ErrSkipPublish for ecp-format when all errored, got %v", err)
	}
}

func TestSourceHandleAndEmbedSource(t *testing.T) {
	engine, err := nb.New(nb.WithPlugins(webhook.New()))
	if err != nil {
		t.Fatalf("new engine: %v", err)
	}
	defer engine.Close()

	// 1. EmbedSource defaults to always online & running.
	embedded := engine.EmbedSource("InMem-Parser", "telemetry")
	link, running := embedded.State()
	if link != nb.LinkStateConnected || running != nb.RunningStateRunning {
		t.Fatalf("expected EmbedSource online+running, got link=%d running=%d", link, running)
	}

	// 2. Source starts disconnected+ready until SetState is called.
	ext := engine.Source("External-PLC").RegisterGroups("g1")
	link, running = ext.State()
	if link != nb.LinkStateDisconnected || running != nb.RunningStateReady {
		t.Fatalf("expected Source disconnected+ready, got link=%d running=%d", link, running)
	}
	ext.SetState(nb.LinkStateConnected, nb.RunningStateRunning)
	link, running = ext.State()
	if link != nb.LinkStateConnected || running != nb.RunningStateRunning {
		t.Fatalf("expected SetState to update state, got link=%d running=%d", link, running)
	}

	// 3. ListSources exposes live state for MQTT driver state reporting.
	foundExt := false
	for _, s := range engine.ListSources() {
		if s.Name == "External-PLC" {
			foundExt = true
			if s.Link != nb.LinkStateConnected || s.Running != nb.RunningStateRunning {
				t.Fatalf("ListSources state mismatch: %+v", s)
			}
		}
	}
	if !foundExt {
		t.Fatal("External-PLC missing from ListSources")
	}

	// 4. Per-source OnWrite routing takes precedence over global OnWrite, and SourceStateObserver fires on SetState.
	var (
		srcCalled    atomic.Bool
		globalCalled atomic.Bool
		stateEvents  atomic.Int32
		capturedHook nb.RuntimeHooks
	)
	probePlugin := &stateWriteProbePlugin{
		onInit: func(h nb.RuntimeHooks) { capturedHook = h },
		onState: func(src string, l nb.LinkState, r nb.RunningState) {
			if src == "External-PLC" && l == nb.LinkStateDisconnected && r == nb.RunningStateStopped {
				stateEvents.Add(1)
			}
		},
	}
	eng2, err := nb.New(nb.WithPlugins(probePlugin))
	if err != nil {
		t.Fatalf("new probe engine: %v", err)
	}
	defer eng2.Close()
	if _, err := eng2.CreateNode("probe-1", "Probe"); err != nil {
		t.Fatalf("create probe node: %v", err)
	}
	if err := eng2.SetNodeSetting("probe-1", map[string]any{}); err != nil {
		t.Fatalf("start probe node: %v", err)
	}

	eSrc := eng2.EmbedSource("InMem-Parser", "telemetry").OnWrite(func(req nb.WriteRequest) error {
		srcCalled.Store(true)
		return nil
	})
	ext2 := eng2.Source("External-PLC").RegisterGroups("g1").SetState(nb.LinkStateConnected, nb.RunningStateRunning)
	eng2.OnWrite(func(req nb.WriteRequest) error {
		globalCalled.Store(true)
		return nil
	})

	if err := capturedHook.OnWrite(nb.WriteRequest{Source: eSrc.Name(), Group: "telemetry", Tag: "t", Value: 1}); err != nil {
		t.Fatalf("per-source write failed: %v", err)
	}
	if !srcCalled.Load() || globalCalled.Load() {
		t.Fatalf("expected per-source handler only: src=%v global=%v", srcCalled.Load(), globalCalled.Load())
	}

	if err := capturedHook.OnWrite(nb.WriteRequest{Source: ext2.Name(), Group: "g1", Tag: "t", Value: 2}); err != nil {
		t.Fatalf("fallback global write failed: %v", err)
	}
	if !globalCalled.Load() {
		t.Fatal("expected fallback global OnWrite to be invoked for External-PLC")
	}

	ext2.SetState(nb.LinkStateDisconnected, nb.RunningStateStopped)
	if stateEvents.Load() != 1 {
		t.Fatalf("expected SourceStateObserver to fire once, got %d", stateEvents.Load())
	}
}

type stateWriteProbePlugin struct {
	onInit  func(nb.RuntimeHooks)
	onState func(string, nb.LinkState, nb.RunningState)
}

func (p *stateWriteProbePlugin) Meta() nb.PluginMeta {
	return nb.PluginMeta{Name: "Probe", SchemaName: "probe", Kind: nb.PluginKindCustom}
}
func (p *stateWriteProbePlugin) Schema() []nb.SchemaField { return nil }
func (p *stateWriteProbePlugin) NewInstance(_ string, hooks nb.RuntimeHooks) nb.PluginInstance {
	if p.onInit != nil {
		p.onInit(hooks)
	}
	return &stateWriteProbeInstance{onState: p.onState}
}

type stateWriteProbeInstance struct {
	onState func(string, nb.LinkState, nb.RunningState)
}

func (i *stateWriteProbeInstance) ApplyConfig(map[string]any) error                 { return nil }
func (i *stateWriteProbeInstance) Start(context.Context) error                      { return nil }
func (i *stateWriteProbeInstance) Stop() error                                      { return nil }
func (i *stateWriteProbeInstance) Publish(context.Context, nb.DataFrame, nb.Subscription) error { return nil }
func (i *stateWriteProbeInstance) LinkState() nb.LinkState                          { return nb.LinkStateConnected }
func (i *stateWriteProbeInstance) ExtraMetrics() []nb.MetricItem                    { return nil }
func (i *stateWriteProbeInstance) OnSourceStateChanged(src string, l nb.LinkState, r nb.RunningState) {
	if i.onState != nil {
		i.onState(src, l, r)
	}
}
