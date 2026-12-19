package ekuiper

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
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
