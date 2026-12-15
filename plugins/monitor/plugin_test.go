package monitor

import (
	"context"
	"encoding/json"
	"sync"
	"testing"

	nb "github.com/PaienNate/neuronb-go"
)

func TestMonitorHeartbeatIncludesRealSourceAndNorthStates(t *testing.T) {
	inst := New().NewInstance("monitor", nb.RuntimeHooks{
		ListSources: func() []nb.SourceMeta {
			return []nb.SourceMeta{
				{Name: "src-online", Link: nb.LinkStateConnected, Running: nb.RunningStateRunning},
				{Name: "src-offline", Link: nb.LinkStateDisconnected, Running: nb.RunningStateReady},
			}
		},
		GetSourceState: func(source string) (nb.LinkState, nb.RunningState) {
			if source == "src-offline" {
				return nb.LinkStateDisconnected, nb.RunningStateReady
			}
			return nb.LinkStateConnected, nb.RunningStateRunning
		},
		ListNodeStates: func() []nb.NodeStateSnapshot {
			return []nb.NodeStateSnapshot{
				{Node: "mqtt-cloud", Link: nb.LinkStateConnected, Running: nb.RunningStateRunning},
				{Node: "opcua-1", Link: nb.LinkStateDisconnected, Running: nb.RunningStateStopped},
			}
		},
	}).(*instance)

	raw := inst.buildHeartbeatPayload()
	var hb struct {
		Timestamp int64 `json:"timestamp"`
		States    []struct {
			Node    string `json:"node"`
			Link    int    `json:"link"`
			Running int    `json:"running"`
		} `json:"states"`
	}
	if err := json.Unmarshal(raw, &hb); err != nil {
		t.Fatalf("unmarshal heartbeat: %v", err)
	}
	if hb.Timestamp <= 0 || len(hb.States) != 4 {
		t.Fatalf("unexpected heartbeat: %+v", hb)
	}
	byNode := make(map[string][2]int)
	for _, s := range hb.States {
		byNode[s.Node] = [2]int{s.Link, s.Running}
	}
	if byNode["src-offline"] != [2]int{0, 2} {
		t.Fatalf("expected src-offline=(0,2), got %v", byNode["src-offline"])
	}
	if byNode["mqtt-cloud"] != [2]int{1, 3} {
		t.Fatalf("expected mqtt-cloud=(1,3), got %v", byNode["mqtt-cloud"])
	}
	if byNode["opcua-1"] != [2]int{0, 4} {
		t.Fatalf("expected opcua-1=(0,4), got %v", byNode["opcua-1"])
	}
}

type fakeAuditPlugin struct {
	mu     sync.Mutex
	events []nb.AuditEvent
}

func (f *fakeAuditPlugin) Meta() nb.PluginMeta {
	return nb.PluginMeta{Name: "FakeMonitor", SchemaName: "fake-monitor", Single: true, SingleName: "fake-monitor"}
}
func (f *fakeAuditPlugin) Schema() []nb.SchemaField { return nil }
func (f *fakeAuditPlugin) NewInstance(_ string, _ nb.RuntimeHooks) nb.PluginInstance {
	return f
}
func (f *fakeAuditPlugin) ApplyConfig(map[string]any) error                     { return nil }
func (f *fakeAuditPlugin) Start(context.Context) error                          { return nil }
func (f *fakeAuditPlugin) Stop() error                                          { return nil }
func (f *fakeAuditPlugin) Publish(context.Context, nb.DataFrame, nb.Subscription) error { return nil }
func (f *fakeAuditPlugin) LinkState() nb.LinkState                              { return nb.LinkStateConnected }
func (f *fakeAuditPlugin) ExtraMetrics() []nb.MetricItem                        { return nil }
func (f *fakeAuditPlugin) OnAuditEvent(ev nb.AuditEvent) {
	f.mu.Lock()
	f.events = append(f.events, ev)
	f.mu.Unlock()
}

type noopPlugin struct{}

func (n *noopPlugin) Meta() nb.PluginMeta {
	return nb.PluginMeta{Name: "Noop", SchemaName: "noop"}
}
func (n *noopPlugin) Schema() []nb.SchemaField                           { return nil }
func (n *noopPlugin) NewInstance(string, nb.RuntimeHooks) nb.PluginInstance { return n }
func (n *noopPlugin) ApplyConfig(map[string]any) error                   { return nil }
func (n *noopPlugin) Start(context.Context) error                        { return nil }
func (n *noopPlugin) Stop() error                                        { return nil }
func (n *noopPlugin) Publish(context.Context, nb.DataFrame, nb.Subscription) error { return nil }
func (n *noopPlugin) LinkState() nb.LinkState                            { return nb.LinkStateConnected }
func (n *noopPlugin) ExtraMetrics() []nb.MetricItem                      { return nil }

func TestEngineAuditEventsAndSecretRedaction(t *testing.T) {
	audit := &fakeAuditPlugin{}
	eng, err := nb.New(nb.WithPlugins(audit, &noopPlugin{}))
	if err != nil {
		t.Fatalf("new engine: %v", err)
	}
	defer eng.Close()

	// Start fake monitor singleton.
	if err := eng.SetNodeSetting("fake-monitor", map[string]any{}); err != nil {
		t.Fatalf("start fake-monitor: %v", err)
	}
	audit.mu.Lock()
	audit.events = nil
	audit.mu.Unlock()

	if _, err := eng.CreateNode("app1", "Noop"); err != nil {
		t.Fatalf("create node: %v", err)
	}
	if err := eng.SetNodeSetting("app1", map[string]any{
		"host":     "10.0.0.1",
		"password": "super-secret-password",
		"key":      "PRIVATE-KEY-DATA",
		"users":    `[{"username":"u","password":"p"}]`,
	}); err != nil {
		t.Fatalf("set setting: %v", err)
	}
	if err := eng.AddSubscription(nb.Subscription{App: "app1", Source: "dev1", Group: "g1"}); err != nil {
		t.Fatalf("add sub: %v", err)
	}
	if err := eng.UpdateSubscription(nb.Subscription{App: "app1", Source: "dev1", Group: "g1", Params: &nb.SubscriptionParams{Topic: "t/1"}}); err != nil {
		t.Fatalf("update sub: %v", err)
	}
	if err := eng.DeleteSubscription("app1", "dev1", "g1"); err != nil {
		t.Fatalf("del sub: %v", err)
	}
	if _, err := eng.ControlNode("app1", false); err != nil {
		t.Fatalf("stop node: %v", err)
	}
	if err := eng.DeleteNode("app1"); err != nil {
		t.Fatalf("delete node: %v", err)
	}

	audit.mu.Lock()
	defer audit.mu.Unlock()
	wantSuffixes := []string{
		"/node/add",
		"/node/setting",
		"/group/subscribe",
		"/group/update/subscribe",
		"/group/unsubscribe",
		"/node/ctl",
		"/node/delete",
	}
	if len(audit.events) != len(wantSuffixes) {
		t.Fatalf("got %d audit events, want %d: %+v", len(audit.events), len(wantSuffixes), audit.events)
	}
	for idx, want := range wantSuffixes {
		if audit.events[idx].Suffix != want {
			t.Fatalf("event[%d] suffix=%q, want %q", idx, audit.events[idx].Suffix, want)
		}
	}
	// Verify /node/setting redacted all secrets.
	params := audit.events[1].Payload["params"].(map[string]any)
	if params["host"] != "10.0.0.1" {
		t.Fatalf("expected host intact, got %v", params["host"])
	}
	for _, secretKey := range []string{"password", "key", "users"} {
		if params[secretKey] != "[REDACTED]" {
			t.Fatalf("expected %s to be [REDACTED], got %v", secretKey, params[secretKey])
		}
	}
}
