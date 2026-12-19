package ekuiper

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"go.nanomsg.org/mangos/v3"
	"go.nanomsg.org/mangos/v3/protocol/pair"
	_ "go.nanomsg.org/mangos/v3/transport/tcp"

	nb "github.com/PaienNate/neuronb-go"
)

func freePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen free port: %v", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return port
}

func TestEKuiperPluginNNGPairPublishReverseWriteAndLinkState(t *testing.T) {
	p := New()
	writeCh := make(chan nb.WriteRequest, 8)
	linkCh := make(chan nb.LinkState, 8)
	inst := p.NewInstance("DataProcessing", nb.RuntimeHooks{
		OnWrite: func(req nb.WriteRequest) error {
			writeCh <- req
			return nil
		},
		OnLinkChange: func(state nb.LinkState) {
			linkCh <- state
		},
	})
	port := freePort(t)
	if err := inst.ApplyConfig(map[string]any{"host": "127.0.0.1", "port": port}); err != nil {
		t.Fatalf("apply config: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := inst.Start(ctx); err != nil {
		t.Fatalf("start plugin: %v", err)
	}
	defer inst.Stop()

	cli, err := pair.NewSocket()
	if err != nil {
		t.Fatalf("new pair socket: %v", err)
	}
	_ = cli.SetOption(mangos.OptionRecvDeadline, 3*time.Second)
	if err := cli.Dial(fmt.Sprintf("tcp://127.0.0.1:%d", port)); err != nil {
		t.Fatalf("dial nng pair listener: %v", err)
	}

	deadline := time.Now().Add(3 * time.Second)
	for inst.LinkState() != nb.LinkStateConnected && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if inst.LinkState() != nb.LinkStateConnected {
		t.Fatal("plugin did not become connected after pair client dialed")
	}

	frame := nb.DataFrame{
		Source:    "workshop01_meter01",
		Group:     "electrical_readings",
		Timestamp: time.UnixMilli(1700000000123),
		Values:    map[string]any{"current": 12.5, "voltage": 25},
		Errors:    map[string]int{"phase": 2014},
		Metas:     map[string]map[string]any{"current": {"unit": "A"}},
	}
	sub := nb.Subscription{
		App: "DataProcessing", Source: "workshop01_meter01", Group: "electrical_readings",
		Params: &nb.SubscriptionParams{StaticTags: map[string]any{"ignored": true}},
	}
	if err := inst.Publish(ctx, frame, sub); err != nil {
		t.Fatalf("publish: %v", err)
	}
	msg, err := cli.Recv()
	if err != nil {
		t.Fatalf("recv frame from plugin: %v", err)
	}
	var got map[string]any
	if err := json.Unmarshal(msg, &got); err != nil {
		t.Fatalf("unmarshal published payload %q: %v", msg, err)
	}
	if got["node_name"] != "workshop01_meter01" || got["group_name"] != "electrical_readings" {
		t.Fatalf("unexpected node_name/group_name: %v", got)
	}
	if ts, _ := got["timestamp"].(float64); int64(ts) != 1700000000123 {
		t.Fatalf("unexpected timestamp: %v", got["timestamp"])
	}
	values, _ := got["values"].(map[string]any)
	if _, hasIgnored := values["ignored"]; hasIgnored {
		t.Fatalf("static tags must not be merged into eKuiper payload: %v", values)
	}
	if _, hasPhase := values["phase"]; hasPhase {
		t.Fatalf("errored tag must not appear in values: %v", values)
	}
	if values["current"] != 12.5 {
		t.Fatalf("unexpected values: %v", values)
	}
	errs, _ := got["errors"].(map[string]any)
	if errs["phase"] != float64(2014) {
		t.Fatalf("unexpected errors: %v", errs)
	}
	metas, _ := got["metas"].(map[string]any)
	if _, ok := metas["current"]; !ok {
		t.Fatalf("unexpected metas: %v", metas)
	}

	// singular reverse write (eKuiper Neuron sink)
	if err := cli.Send([]byte(`{"node_name":"workshop01_meter01","group_name":"electrical_readings","tag_name":"setpoint","value":42}`)); err != nil {
		t.Fatalf("send singular write: %v", err)
	}
	select {
	case req := <-writeCh:
		if req.Source != "workshop01_meter01" || req.Group != "electrical_readings" || req.Tag != "setpoint" || req.Value != int64(42) {
			t.Fatalf("unexpected singular write request: %+v", req)
		}
		if req.App != "DataProcessing" {
			t.Fatalf("unexpected app in write request: %+v", req)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting singular write callback")
	}

	// plural reverse write with Neuron OTel trace header (0x0A 0xCE + 16B traceID + 8B spanID)
	body := append([]byte{0x0A, 0xCE}, make([]byte, 24)...)
	body = append(body, []byte(`{"node_name":"workshop01_meter01","group_name":"electrical_readings","tags":[{"tag_name":"a","value":true},{"tag_name":"b","value":12.25}]}`)...)
	if err := cli.Send(body); err != nil {
		t.Fatalf("send plural write: %v", err)
	}
	var gotReqs []nb.WriteRequest
	for len(gotReqs) < 2 {
		select {
		case req := <-writeCh:
			gotReqs = append(gotReqs, req)
		case <-time.After(3 * time.Second):
			t.Fatalf("timed out waiting plural writes; got %+v", gotReqs)
		}
	}
	if gotReqs[0].Tag != "a" || gotReqs[0].Value != true || gotReqs[1].Tag != "b" || gotReqs[1].Value != 12.25 {
		t.Fatalf("unexpected plural write requests: %+v", gotReqs)
	}

	_ = cli.Close()
	deadline = time.Now().Add(3 * time.Second)
	for inst.LinkState() != nb.LinkStateDisconnected && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if inst.LinkState() != nb.LinkStateDisconnected {
		t.Fatal("plugin did not report disconnected after client closed")
	}
}

func TestDecodeWriteRequestsValidation(t *testing.T) {
	cases := []struct {
		name    string
		payload string
		wantErr bool
	}{
		{"empty", ``, true},
		{"bad json", `{`, true},
		{"missing node", `{"group_name":"g","tag_name":"t","value":1}`, true},
		{"missing tag", `{"node_name":"n","group_name":"g","value":1}`, true},
		{"missing value", `{"node_name":"n","group_name":"g","tag_name":"t"}`, true},
		{"valid plural empty", `{"node_name":"n","group_name":"g","tags":[]}`, false},
	}
	for _, tc := range cases {
		_, err := decodeWriteRequests([]byte(tc.payload))
		if (err != nil) != tc.wantErr {
			t.Errorf("%s: err=%v wantErr=%v", tc.name, err, tc.wantErr)
		}
	}
}

func TestApplyConfigValidation(t *testing.T) {
	p := New()
	inst := p.NewInstance("n", nb.RuntimeHooks{})
	if err := inst.ApplyConfig(map[string]any{"host": "127.0.0.1", "port": 80}); err == nil {
		t.Fatal("expected invalid port error")
	}
	if err := inst.ApplyConfig(map[string]any{"host": "", "port": 7081}); err == nil {
		t.Fatal("expected empty host error")
	}
}

func waitForLinkState(t *testing.T, inst nb.PluginInstance, want nb.LinkState) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for inst.LinkState() != want && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if inst.LinkState() != want {
		t.Fatalf("plugin link state %v, want %v", inst.LinkState(), want)
	}
}

func TestPublishTraceHeader(t *testing.T) {
	p := New()
	inst := p.NewInstance("DataProcessing", nb.RuntimeHooks{})
	port := freePort(t)
	if err := inst.ApplyConfig(map[string]any{"host": "127.0.0.1", "port": port}); err != nil {
		t.Fatalf("apply config: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := inst.Start(ctx); err != nil {
		t.Fatalf("start plugin: %v", err)
	}
	defer inst.Stop()

	cli, err := pair.NewSocket()
	if err != nil {
		t.Fatalf("new pair socket: %v", err)
	}
	_ = cli.SetOption(mangos.OptionRecvDeadline, 3*time.Second)
	if err := cli.Dial(fmt.Sprintf("tcp://127.0.0.1:%d", port)); err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer cli.Close()
	waitForLinkState(t, inst, nb.LinkStateConnected)

	frame := nb.DataFrame{
		Source:    "workshop01_meter01",
		Group:     "electrical_readings",
		Timestamp: time.UnixMilli(1700000000123),
		Values:    map[string]any{"current": 12.5},
	}
	traceID := [16]byte{
		0x00, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07,
		0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f,
	}
	traceCtx := nb.WithTraceID(ctx, traceID)
	if err := inst.Publish(traceCtx, frame, nb.Subscription{}); err != nil {
		t.Fatalf("publish with trace: %v", err)
	}
	wire, err := cli.Recv()
	if err != nil {
		t.Fatalf("recv traced frame: %v", err)
	}
	if len(wire) < traceHeaderLen {
		t.Fatalf("traced message too short: %d", len(wire))
	}
	if wire[0] != 0x0A || wire[1] != 0xCE {
		t.Fatalf("unexpected trace header magic: %x", wire[:2])
	}
	if !bytes.Equal(wire[2:18], traceID[:]) {
		t.Fatalf("trace ID mismatch: got %x want %x", wire[2:18], traceID)
	}
	if bytes.Equal(wire[18:26], make([]byte, 8)) {
		t.Fatal("span ID should not be all zero")
	}
	var parsed map[string]any
	if err := json.Unmarshal(wire[traceHeaderLen:], &parsed); err != nil {
		t.Fatalf("traced payload json invalid: %v (%q)", err, wire[traceHeaderLen:])
	}
	if parsed["node_name"] != "workshop01_meter01" || parsed["group_name"] != "electrical_readings" {
		t.Fatalf("unexpected traced payload: %v", parsed)
	}

	// Without an active trace context the payload must remain bare JSON.
	if err := inst.Publish(context.Background(), frame, nb.Subscription{}); err != nil {
		t.Fatalf("publish untraced: %v", err)
	}
	wire, err = cli.Recv()
	if err != nil {
		t.Fatalf("recv untraced frame: %v", err)
	}
	if len(wire) >= 2 && wire[0] == 0x0A && wire[1] == 0xCE {
		t.Fatal("untraced publish unexpectedly contained a trace header")
	}
	if err := json.Unmarshal(wire, &parsed); err != nil {
		t.Fatalf("untraced payload json invalid: %v", err)
	}
}

func TestDecodeWriteRequestsPrecision(t *testing.T) {
	reqs, err := decodeWriteRequests([]byte(`{"node_name":"n","group_name":"g","tag_name":"t","value":42,"precision":2}`))
	if err != nil || len(reqs) != 1 {
		t.Fatalf("decode singular precision: reqs=%+v err=%v", reqs, err)
	}
	if v, ok := reqs[0].Value.(float64); !ok || v != 42 {
		t.Fatalf("precision > 0 should produce float64(42), got %T(%v)", reqs[0].Value, reqs[0].Value)
	}

	for _, payload := range []string{
		`{"node_name":"n","group_name":"g","tag_name":"t","value":42}`,
		`{"node_name":"n","group_name":"g","tag_name":"t","value":42,"precision":0}`,
		`{"node_name":"n","group_name":"g","tag_name":"t","value":42,"precision":-2}`,
	} {
		reqs, err := decodeWriteRequests([]byte(payload))
		if err != nil || len(reqs) != 1 {
			t.Fatalf("decode %s: reqs=%+v err=%v", payload, reqs, err)
		}
		if v, ok := reqs[0].Value.(int64); !ok || v != 42 {
			t.Fatalf("%s should produce int64(42), got %T(%v)", payload, reqs[0].Value, reqs[0].Value)
		}
	}

	reqs, err = decodeWriteRequests([]byte(`{"node_name":"n","group_name":"g","tag_name":"t","value":12.5,"precision":2}`))
	if err != nil || len(reqs) != 1 {
		t.Fatalf("decode float precision: reqs=%+v err=%v", reqs, err)
	}
	if v, ok := reqs[0].Value.(float64); !ok || v != 12.5 {
		t.Fatalf("float value must stay float64(12.5), got %T(%v)", reqs[0].Value, reqs[0].Value)
	}

	reqs, err = decodeWriteRequests([]byte(`{"node_name":"n","group_name":"g","tags":[{"tag_name":"a","value":7,"precision":2},{"tag_name":"b","value":7},{"tag_name":"c","value":"x","precision":2}]}`))
	if err != nil || len(reqs) != 3 {
		t.Fatalf("decode plural precision: reqs=%+v err=%v", reqs, err)
	}
	if v, ok := reqs[0].Value.(float64); !ok || v != 7 {
		t.Fatalf("plural tag a should be float64(7), got %T(%v)", reqs[0].Value, reqs[0].Value)
	}
	if v, ok := reqs[1].Value.(int64); !ok || v != 7 {
		t.Fatalf("plural tag b should be int64(7), got %T(%v)", reqs[1].Value, reqs[1].Value)
	}
	if v, ok := reqs[2].Value.(string); !ok || v != "x" {
		t.Fatalf("plural non-numeric tag c should stay string x, got %T(%v)", reqs[2].Value, reqs[2].Value)
	}
}

func metricValue(t *testing.T, items []nb.MetricItem, key string) any {
	t.Helper()
	for _, item := range items {
		if item.Key == key {
			return item.Value
		}
	}
	t.Fatalf("metric %q not found in %+v", key, items)
	return nil
}

func assertMetricInt64(t *testing.T, items []nb.MetricItem, key string, want int64) {
	t.Helper()
	got := metricValue(t, items, key)
	if v, ok := got.(int64); !ok || v != want {
		t.Fatalf("metric %s = %T(%v), want int64(%d)", key, got, got, want)
	}
}

func TestRollingCounterWindows(t *testing.T) {
	base := time.Unix(1700000000, 0)
	var c rollingCounter
	c.Add(base, 3)
	c.Add(base, 4)
	c.Add(base.Add(time.Second), 2)
	if got := c.Sum(base, 5*time.Second); got != 7 {
		t.Fatalf("sum at base (5s) = %d, want 7 (future buckets excluded)", got)
	}
	if got := c.Sum(base.Add(time.Second), 5*time.Second); got != 9 {
		t.Fatalf("sum at base+1s (5s) = %d, want 9", got)
	}
	if got := c.Sum(base.Add(4*time.Second), 5*time.Second); got != 9 {
		t.Fatalf("sum at base+4s (5s) = %d, want 9", got)
	}
	if got := c.Sum(base.Add(5*time.Second), 5*time.Second); got != 2 {
		t.Fatalf("sum at base+5s (5s) = %d, want 2 (base bucket expired)", got)
	}
	if got := c.Sum(base.Add(29*time.Second), 30*time.Second); got != 9 {
		t.Fatalf("sum at base+29s (30s) = %d, want 9", got)
	}
	if got := c.Sum(base.Add(30*time.Second), 30*time.Second); got != 2 {
		t.Fatalf("sum at base+30s (30s) = %d, want 2", got)
	}
	if got := c.Sum(base.Add(599*time.Second), 600*time.Second); got != 9 {
		t.Fatalf("sum at base+599s (600s) = %d, want 9", got)
	}
	if got := c.Sum(base.Add(600*time.Second), 600*time.Second); got != 2 {
		t.Fatalf("sum at base+600s (600s) = %d, want 2", got)
	}
	if got := c.Sum(base.Add(601*time.Second), 600*time.Second); got != 0 {
		t.Fatalf("sum at base+601s (600s) = %d, want 0", got)
	}
	if got := c.Sum(base.Add(1800*time.Second), 1800*time.Second); got != 2 {
		t.Fatalf("sum at base+1800s (1800s) = %d, want 2", got)
	}
	if got := c.Sum(base.Add(1801*time.Second), 1800*time.Second); got != 0 {
		t.Fatalf("sum at base+1801s (1800s) = %d, want 0", got)
	}
}

func TestEKuiperRollingAndDisconnectMetrics(t *testing.T) {
	p := New()
	writeCh := make(chan nb.WriteRequest, 8)
	inst := p.NewInstance("DataProcessing", nb.RuntimeHooks{
		OnWrite: func(req nb.WriteRequest) error {
			writeCh <- req
			return nil
		},
	}).(*instance)

	base := time.Unix(1700000000, 0)
	var clockNano atomic.Int64
	clockNano.Store(base.UnixNano())
	inst.stats.setClock(func() time.Time { return time.Unix(0, clockNano.Load()) })

	port := freePort(t)
	if err := inst.ApplyConfig(map[string]any{"host": "127.0.0.1", "port": port}); err != nil {
		t.Fatalf("apply config: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := inst.Start(ctx); err != nil {
		t.Fatalf("start plugin: %v", err)
	}
	defer inst.Stop()

	cli, err := pair.NewSocket()
	if err != nil {
		t.Fatalf("new pair socket: %v", err)
	}
	_ = cli.SetOption(mangos.OptionRecvDeadline, 3*time.Second)
	if err := cli.Dial(fmt.Sprintf("tcp://127.0.0.1:%d", port)); err != nil {
		t.Fatalf("dial: %v", err)
	}
	waitForLinkState(t, inst, nb.LinkStateConnected)

	frame := nb.DataFrame{
		Source:    "workshop01_meter01",
		Group:     "electrical_readings",
		Timestamp: time.UnixMilli(1700000000123),
		Values:    map[string]any{"current": 12.5},
	}
	if err := inst.Publish(ctx, frame, nb.Subscription{}); err != nil {
		t.Fatalf("publish: %v", err)
	}
	msg, err := cli.Recv()
	if err != nil {
		t.Fatalf("recv: %v", err)
	}
	sendLen := int64(len(msg))

	items := inst.ExtraMetrics()
	assertMetricInt64(t, items, "recv_msgs_total", 0)
	for _, suffix := range []string{"5s", "30s", "60s"} {
		assertMetricInt64(t, items, "last_"+suffix+"_trans_data_msgs", 1)
		assertMetricInt64(t, items, "last_"+suffix+"_send_bytes", sendLen)
		assertMetricInt64(t, items, "last_"+suffix+"_recv_msgs", 0)
		assertMetricInt64(t, items, "last_"+suffix+"_recv_bytes", 0)
	}

	writePayload := []byte(`{"node_name":"workshop01_meter01","group_name":"electrical_readings","tag_name":"setpoint","value":42}`)
	if err := cli.Send(writePayload); err != nil {
		t.Fatalf("send reverse write: %v", err)
	}
	select {
	case <-writeCh:
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for reverse write callback")
	}

	items = inst.ExtraMetrics()
	assertMetricInt64(t, items, "recv_msgs_total", 1)
	for _, suffix := range []string{"5s", "30s", "60s"} {
		assertMetricInt64(t, items, "last_"+suffix+"_recv_msgs", 1)
		assertMetricInt64(t, items, "last_"+suffix+"_recv_bytes", int64(len(writePayload)))
	}

	// Advance 10s: 5s windows expire, 30s and 60s still include the traffic.
	clockNano.Store(base.Add(10 * time.Second).UnixNano())
	items = inst.ExtraMetrics()
	for _, suffix := range []string{"5s"} {
		assertMetricInt64(t, items, "last_"+suffix+"_trans_data_msgs", 0)
		assertMetricInt64(t, items, "last_"+suffix+"_send_bytes", 0)
		assertMetricInt64(t, items, "last_"+suffix+"_recv_msgs", 0)
		assertMetricInt64(t, items, "last_"+suffix+"_recv_bytes", 0)
	}
	for _, suffix := range []string{"30s", "60s"} {
		assertMetricInt64(t, items, "last_"+suffix+"_trans_data_msgs", 1)
		assertMetricInt64(t, items, "last_"+suffix+"_send_bytes", sendLen)
		assertMetricInt64(t, items, "last_"+suffix+"_recv_msgs", 1)
		assertMetricInt64(t, items, "last_"+suffix+"_recv_bytes", int64(len(writePayload)))
	}

	// Advance to 35s: 30s expires, 60s still includes the traffic.
	clockNano.Store(base.Add(35 * time.Second).UnixNano())
	items = inst.ExtraMetrics()
	assertMetricInt64(t, items, "last_30s_trans_data_msgs", 0)
	assertMetricInt64(t, items, "last_60s_trans_data_msgs", 1)
	assertMetricInt64(t, items, "last_30s_recv_msgs", 0)
	assertMetricInt64(t, items, "last_60s_recv_msgs", 1)

	// Advance to 65s: all rolling message windows expire.
	clockNano.Store(base.Add(65 * time.Second).UnixNano())
	items = inst.ExtraMetrics()
	for _, suffix := range []string{"5s", "30s", "60s"} {
		assertMetricInt64(t, items, "last_"+suffix+"_trans_data_msgs", 0)
		assertMetricInt64(t, items, "last_"+suffix+"_send_bytes", 0)
		assertMetricInt64(t, items, "last_"+suffix+"_recv_msgs", 0)
		assertMetricInt64(t, items, "last_"+suffix+"_recv_bytes", 0)
	}

	if err := cli.Close(); err != nil {
		t.Fatalf("close pair client: %v", err)
	}
	waitForLinkState(t, inst, nb.LinkStateDisconnected)
	items = inst.ExtraMetrics()
	assertMetricInt64(t, items, "last_60s_disconnections", 1)
	assertMetricInt64(t, items, "last_600s_disconnections", 1)
	assertMetricInt64(t, items, "last_1800s_disconnections", 1)

	// Disconnection happened at base+65s; verify 60s/600s/1800s expiry.
	clockNano.Store(base.Add(125 * time.Second).UnixNano())
	items = inst.ExtraMetrics()
	assertMetricInt64(t, items, "last_60s_disconnections", 0)
	assertMetricInt64(t, items, "last_600s_disconnections", 1)
	assertMetricInt64(t, items, "last_1800s_disconnections", 1)

	clockNano.Store(base.Add(665 * time.Second).UnixNano())
	items = inst.ExtraMetrics()
	assertMetricInt64(t, items, "last_60s_disconnections", 0)
	assertMetricInt64(t, items, "last_600s_disconnections", 0)
	assertMetricInt64(t, items, "last_1800s_disconnections", 1)

	clockNano.Store(base.Add(1865 * time.Second).UnixNano())
	items = inst.ExtraMetrics()
	assertMetricInt64(t, items, "last_60s_disconnections", 0)
	assertMetricInt64(t, items, "last_600s_disconnections", 0)
	assertMetricInt64(t, items, "last_1800s_disconnections", 0)
}
