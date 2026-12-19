package northbound_test

import (
	"bytes"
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
	"github.com/PaienNate/neuronb-go/plugins/ekuiper"
)

func engineEKuiperFreePort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen free port: %v", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	return port
}

func engineEKuiperMetricValue(t *testing.T, items []nb.MetricItem, key string) any {
	t.Helper()
	for _, item := range items {
		if item.Key == key {
			return item.Value
		}
	}
	t.Fatalf("metric %q not found in %+v", key, items)
	return nil
}

func TestEngineEKuiperTraceHeaderAndOfficialMetrics(t *testing.T) {
	port := engineEKuiperFreePort(t)
	var publishSpans atomic.Int32
	engine, err := nb.New(
		nb.WithPlugins(ekuiper.New()),
		nb.WithTraceHook(func(span nb.TraceSpan) {
			if span.Name == "northbound.publish" {
				publishSpans.Add(1)
			}
		}),
	)
	if err != nil {
		t.Fatalf("new engine: %v", err)
	}
	defer engine.Close()

	engine.RegisterSource("workshop01_meter01", "electrical_readings")
	if _, err := engine.CreateNode("DataProcessing", "eKuiper"); err != nil {
		t.Fatalf("create eKuiper node: %v", err)
	}
	if err := engine.SetNodeSetting("DataProcessing", map[string]any{
		"host": "127.0.0.1",
		"port": port,
	}); err != nil {
		t.Fatalf("set eKuiper node setting: %v", err)
	}
	if err := engine.AddSubscription(nb.Subscription{
		App:    "DataProcessing",
		Source: "workshop01_meter01",
		Group:  "electrical_readings",
	}); err != nil {
		t.Fatalf("add subscription: %v", err)
	}

	// Attach a fake eKuiper Neuron source (NNG pair client).
	cli, err := pair.NewSocket()
	if err != nil {
		t.Fatalf("new pair socket: %v", err)
	}
	_ = cli.SetOption(mangos.OptionRecvDeadline, 3*time.Second)
	if err := cli.Dial(fmt.Sprintf("tcp://127.0.0.1:%d", port)); err != nil {
		t.Fatalf("dial eKuiper listener: %v", err)
	}
	defer cli.Close()

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if snap, err := engine.GetNodeState("DataProcessing"); err == nil && snap.Link == nb.LinkStateConnected {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if snap, err := engine.GetNodeState("DataProcessing"); err != nil || snap.Link != nb.LinkStateConnected {
		t.Fatalf("eKuiper node not connected: snap=%+v err=%v", snap, err)
	}

	engine.PublishValues("workshop01_meter01", "electrical_readings", map[string]any{"current": 12.5})
	wire, err := cli.Recv()
	if err != nil {
		t.Fatalf("recv traced eKuiper frame: %v", err)
	}
	if len(wire) < 26 || wire[0] != 0x0A || wire[1] != 0xCE {
		t.Fatalf("engine did not propagate trace header: %x", wire)
	}
	payload := wire[26:]
	var decoded map[string]any
	if err := json.Unmarshal(payload, &decoded); err != nil {
		t.Fatalf("payload after trace header invalid: %v (%q)", err, payload)
	}
	if decoded["node_name"] != "workshop01_meter01" || decoded["group_name"] != "electrical_readings" {
		t.Fatalf("unexpected eKuiper frame: %v", decoded)
	}
	if publishSpans.Load() == 0 {
		t.Fatal("expected northbound.publish trace span")
	}

	deadline = time.Now().Add(3 * time.Second)
	var metrics []nb.MetricItem
	for time.Now().Before(deadline) {
		metrics, err = engine.GetNodeMetrics("DataProcessing")
		if err == nil {
			if v, ok := engineEKuiperMetricValue(t, metrics, "send_msgs_total").(int64); ok && v == 1 {
				break
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	if err != nil {
		t.Fatalf("get node metrics: %v", err)
	}
	if v := engineEKuiperMetricValue(t, metrics, "send_msgs_total"); v != int64(1) {
		t.Fatalf("send_msgs_total = %T(%v), want int64(1)", v, v)
	}
	if v := engineEKuiperMetricValue(t, metrics, "send_msg_errors_total"); v != int64(0) {
		t.Fatalf("send_msg_errors_total = %T(%v), want int64(0)", v, v)
	}
	if v := engineEKuiperMetricValue(t, metrics, "recv_msgs_total"); v != int64(0) {
		t.Fatalf("recv_msgs_total = %T(%v), want int64(0)", v, v)
	}
	if v := engineEKuiperMetricValue(t, metrics, "last_5s_trans_data_msgs"); v != int64(1) {
		t.Fatalf("last_5s_trans_data_msgs = %T(%v), want int64(1)", v, v)
	}
	if v := engineEKuiperMetricValue(t, metrics, "last_5s_send_bytes"); v != int64(len(payload)) {
		t.Fatalf("last_5s_send_bytes = %T(%v), want int64(%d)", v, v, len(payload))
	}
	if v := engineEKuiperMetricValue(t, metrics, "last_60s_recv_msgs"); v != int64(0) {
		t.Fatalf("last_60s_recv_msgs = %T(%v), want int64(0)", v, v)
	}
	for _, key := range []string{"last_60s_disconnections", "last_600s_disconnections", "last_1800s_disconnections"} {
		if v := engineEKuiperMetricValue(t, metrics, key); v != int64(0) {
			t.Fatalf("%s = %T(%v), want int64(0)", key, v, v)
		}
	}

	// A reverse write from eKuiper increments receive metrics and is appended to
	// the API metric list with the official Neuron key names.
	writeReqs := make(chan nb.WriteRequest, 1)
	engine.OnWrite(func(req nb.WriteRequest) error {
		writeReqs <- req
		return nil
	})
	writePayload := []byte(`{"node_name":"workshop01_meter01","group_name":"electrical_readings","tag_name":"setpoint","value":42,"precision":2}`)
	if err := cli.Send(writePayload); err != nil {
		t.Fatalf("send reverse write: %v", err)
	}
	select {
	case req := <-writeReqs:
		if req.Tag != "setpoint" {
			t.Fatalf("unexpected reverse write: %+v", req)
		}
		if v, ok := req.Value.(float64); !ok || v != 42 {
			t.Fatalf("reverse write precision should produce float64(42), got %T(%v)", req.Value, req.Value)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for reverse write")
	}
	metrics, err = engine.GetNodeMetrics("DataProcessing")
	if err != nil {
		t.Fatalf("get node metrics after write: %v", err)
	}
	if v := engineEKuiperMetricValue(t, metrics, "recv_msgs_total"); v != int64(1) {
		t.Fatalf("recv_msgs_total = %T(%v), want int64(1)", v, v)
	}
	if v := engineEKuiperMetricValue(t, metrics, "last_5s_recv_msgs"); v != int64(1) {
		t.Fatalf("last_5s_recv_msgs = %T(%v), want int64(1)", v, v)
	}
	if v := engineEKuiperMetricValue(t, metrics, "last_5s_recv_bytes"); v != int64(len(writePayload)) {
		t.Fatalf("last_5s_recv_bytes = %T(%v), want int64(%d)", v, v, len(writePayload))
	}

	if err := cli.Close(); err != nil {
		t.Fatalf("close pair client: %v", err)
	}
	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if snap, err := engine.GetNodeState("DataProcessing"); err == nil && snap.Link == nb.LinkStateDisconnected {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	metrics, err = engine.GetNodeMetrics("DataProcessing")
	if err != nil {
		t.Fatalf("get node metrics after disconnect: %v", err)
	}
	if v := engineEKuiperMetricValue(t, metrics, "last_60s_disconnections"); v != int64(1) {
		t.Fatalf("last_60s_disconnections = %T(%v), want int64(1)", v, v)
	}
	if !bytes.Contains([]byte(fmt.Sprintf("%+v", metrics)), []byte("last_1800s_disconnections")) {
		t.Fatalf("official disconnect rolling metrics missing: %+v", metrics)
	}
}
