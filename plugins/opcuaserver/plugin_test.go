package opcuaserver_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"testing"
	"time"

	uaclient "github.com/bamchoh/uastack/client"
	uaserver "github.com/bamchoh/uastack/server"
	"github.com/bamchoh/uastack/ua"

	nb "github.com/PaienNate/neuronb-go"
	"github.com/PaienNate/neuronb-go/plugins/opcuaserver"
)

func TestOPCUAServerBrowseReadWriteAndUnsubscribe(t *testing.T) {
	pkiDir := t.TempDir()
	p := opcuaserver.New(opcuaserver.WithPKIBaseDir(pkiDir))

	writeCh := make(chan nb.WriteRequest, 2)
	inst := p.NewInstance("opcua-1", nb.RuntimeHooks{
		OnWrite: func(req nb.WriteRequest) error {
			writeCh <- req
			return nil
		},
	})

	if err := inst.ApplyConfig(map[string]any{
		"host":            "127.0.0.1",
		"port":            0,
		"security-policy": 0, // None
		"allow-anonymous": false,
		"users":           `[{"username":"scada","password":"secret"}]`,
	}); err != nil {
		t.Fatalf("apply config: %v", err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := inst.Start(ctx); err != nil {
		t.Fatalf("start opcua server: %v", err)
	}
	defer inst.Stop()

	type endpointGetter interface{ EndpointURL() string }
	epURL := inst.(endpointGetter).EndpointURL()
	if epURL == "" {
		t.Fatal("expected non-empty opc.tcp endpoint URL")
	}

	sub := nb.Subscription{
		App:    "opcua-1",
		Source: "PLC-01",
		Group:  "telemetry",
		Params: &nb.SubscriptionParams{
			StaticTags: map[string]any{"location": "sh"},
		},
	}
	inst.(nb.SubscriptionObserver).OnSubscriptionsChanged([]nb.Subscription{sub})

	if err := inst.Publish(ctx, nb.DataFrame{
		Source:    "PLC-01",
		Group:     "telemetry",
		Timestamp: time.Now(),
		Values: map[string]any{
			"temperature": 26.5,
			"count":       100,
			"running":     true,
		},
	}, sub); err != nil {
		t.Fatalf("publish to opcua server: %v", err)
	}

	// Connect with real pure-Go OPC UA client using username/password auth.
	cli, err := uaclient.Dial(ctx, epURL, uaclient.Config{
		Identity: uaclient.UserName("scada", "secret"),
	})
	if err != nil {
		t.Fatalf("opcua client dial %s: %v", epURL, err)
	}
	defer cli.Close(context.Background())

	// 1. Read values using exact EMQX Neuron NodeId convention: ns=1;s={source}.{group}.{tag}
	tempNID := ua.NewStringNodeId(1, "PLC-01.telemetry.temperature")
	dv, err := cli.ReadValue(ctx, tempNID)
	if err != nil {
		t.Fatalf("read temperature: %v", err)
	}
	if dv.Status != ua.StatusGood || dv.Value.Value().(float64) != 26.5 {
		t.Fatalf("unexpected temperature DataValue: status=%v val=%v", dv.Status, dv.Value.Value())
	}

	locNID := ua.NewStringNodeId(1, "PLC-01.telemetry.location")
	dvLoc, err := cli.ReadValue(ctx, locNID)
	if err != nil {
		t.Fatalf("read static tag location: %v", err)
	}
	if dvLoc.Status != ua.StatusGood || dvLoc.Value.Value().(string) != "sh" {
		t.Fatalf("unexpected location DataValue: status=%v val=%v", dvLoc.Status, dvLoc.Value.Value())
	}

	// 2. Write value from OPC UA client -> triggers Engine.OnWrite callback!
	if err := cli.WriteValue(ctx, tempNID, ua.NewVariant(31.2)); err != nil {
		t.Fatalf("write temperature: %v", err)
	}
	select {
	case req := <-writeCh:
		if req.Source != "PLC-01" || req.Group != "telemetry" || req.Tag != "temperature" || req.Value.(float64) != 31.2 {
			t.Fatalf("unexpected write request: %+v", req)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for OPC UA Write callback")
	}

	// 3. Unsubscribing removes group & tag nodes from address space.
	inst.(nb.SubscriptionObserver).OnSubscriptionsChanged(nil)
	dvGone, err := cli.ReadValue(ctx, tempNID)
	if err == nil && dvGone.Status == ua.StatusGood {
		t.Fatalf("expected temperature node to be removed after unsubscribe, got %+v", dvGone)
	}
}

func readAccessLevel(t *testing.T, ctx context.Context, cli *uaclient.Client, nid ua.NodeId) byte {
	t.Helper()
	resp, err := cli.Read(ctx, &ua.ReadRequest{
		NodesToRead: []ua.ReadValueId{{
			NodeId:      nid,
			AttributeId: ua.AttributeIdAccessLevel,
		}},
	})
	if err != nil {
		t.Fatalf("read AccessLevel %v: %v", nid, err)
	}
	if len(resp.Results) != 1 || resp.Results[0].Status != ua.StatusGood {
		t.Fatalf("read AccessLevel %v bad result: %+v", nid, resp.Results)
	}
	b, ok := resp.Results[0].Value.Value().(byte)
	if !ok {
		t.Fatalf("expected byte AccessLevel for %v, got %T (%v)", nid, resp.Results[0].Value.Value(), resp.Results[0].Value.Value())
	}
	return b
}

func TestOPCUAServerReadOnlyAndTagLevelAccessLevel(t *testing.T) {
	pkiDir := t.TempDir()
	eng, err := nb.New(nb.WithPlugins(opcuaserver.New(opcuaserver.WithPKIBaseDir(pkiDir))))
	if err != nil {
		t.Fatalf("new engine: %v", err)
	}
	defer eng.Close()

	// Source 1: PLC-RO has NO OnWrite handler -> all tags must be strictly read-only in OPC UA.
	roSrc := eng.EmbedSource("PLC-RO", "telemetry")

	// Source 2: PLC-RW has OnWrite + explicit writable allowlist ["setpoint"].
	writeCh := make(chan nb.WriteRequest, 4)
	rwSrc := eng.EmbedSource("PLC-RW", "ctrl", "meta_grp")
	rwSrc.OnWrite(func(req nb.WriteRequest) error {
		writeCh <- req
		return nil
	})
	rwSrc.SetWritableTags("ctrl", "setpoint")

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve free port: %v", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	_ = ln.Close()
	epURL := fmt.Sprintf("opc.tcp://127.0.0.1:%d", port)

	if _, err := eng.CreateNode("opcua-acl", "OPC UA Server"); err != nil {
		t.Fatalf("create node: %v", err)
	}
	if err := eng.SetNodeSetting("opcua-acl", map[string]any{
		"host":            "127.0.0.1",
		"port":            port,
		"security-policy": 0,
		"allow-anonymous": true,
	}); err != nil {
		t.Fatalf("set setting: %v", err)
	}
	for _, sub := range []nb.Subscription{
		{App: "opcua-acl", Source: "PLC-RO", Group: "telemetry"},
		{App: "opcua-acl", Source: "PLC-RW", Group: "ctrl", Params: &nb.SubscriptionParams{StaticTags: map[string]any{"site": "A"}}},
		{App: "opcua-acl", Source: "PLC-RW", Group: "meta_grp"},
	} {
		if err := eng.AddSubscription(sub); err != nil {
			t.Fatalf("subscribe %+v: %v", sub, err)
		}
	}

	roSrc.Publish("telemetry", map[string]any{"temp": 21.5, "cmd": 0})
	rwSrc.Publish("ctrl", map[string]any{"temperature": 42.0, "setpoint": 50.0})
	rwSrc.PublishFrame(nb.DataFrame{
		Group:     "meta_grp",
		Timestamp: time.Now(),
		Values:    map[string]any{"sensor": 10.0, "valve": 1, "attr_ro": 99},
		Metas: map[string]map[string]any{
			"sensor":  {"writable": false},
			"valve":   {"attribute": nb.TagAttrReadWrite},
			"attr_ro": {"attribute": nb.TagAttrRead},
		},
	})

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cli, err := uaclient.Dial(ctx, epURL, uaclient.Config{})
	if err != nil {
		t.Fatalf("dial %s: %v", epURL, err)
	}
	defer cli.Close(context.Background())

	// Wait until async fan-out finishes creating all nodes.
	roTempNID := ua.NewStringNodeId(1, "PLC-RO.telemetry.temp")
	roCmdNID := ua.NewStringNodeId(1, "PLC-RO.telemetry.cmd")
	rwTempNID := ua.NewStringNodeId(1, "PLC-RW.ctrl.temperature")
	rwSetNID := ua.NewStringNodeId(1, "PLC-RW.ctrl.setpoint")
	rwSiteNID := ua.NewStringNodeId(1, "PLC-RW.ctrl.site")
	metaSensorNID := ua.NewStringNodeId(1, "PLC-RW.meta_grp.sensor")
	metaValveNID := ua.NewStringNodeId(1, "PLC-RW.meta_grp.valve")
	metaAttrRONID := ua.NewStringNodeId(1, "PLC-RW.meta_grp.attr_ro")

	deadline := time.Now().Add(3 * time.Second)
	for {
		if dv, err := cli.ReadValue(ctx, metaAttrRONID); err == nil && dv.Status == ua.StatusGood {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for OPC UA nodes to populate")
		}
		time.Sleep(25 * time.Millisecond)
	}

	readOnly := byte(uaserver.AccessCurrentRead)
	readWrite := byte(uaserver.AccessCurrentRead | uaserver.AccessCurrentWrite)

	// 1. Source with NO OnWrite -> AccessLevel must be CurrentRead ONLY.
	if got := readAccessLevel(t, ctx, cli, roTempNID); got != readOnly {
		t.Fatalf("PLC-RO.telemetry.temp AccessLevel=%d, want %d (read-only)", got, readOnly)
	}
	if got := readAccessLevel(t, ctx, cli, roCmdNID); got != readOnly {
		t.Fatalf("PLC-RO.telemetry.cmd AccessLevel=%d, want %d (read-only)", got, readOnly)
	}
	if err := cli.WriteValue(ctx, roTempNID, ua.NewVariant(99.0)); err == nil {
		t.Fatal("expected OPC UA write to PLC-RO.telemetry.temp to fail")
	}

	// 2. Source with OnWrite + SetWritableTags("ctrl", "setpoint").
	if got := readAccessLevel(t, ctx, cli, rwTempNID); got != readOnly {
		t.Fatalf("PLC-RW.ctrl.temperature AccessLevel=%d, want %d (read-only)", got, readOnly)
	}
	if got := readAccessLevel(t, ctx, cli, rwSetNID); got != readWrite {
		t.Fatalf("PLC-RW.ctrl.setpoint AccessLevel=%d, want %d (read-write)", got, readWrite)
	}
	if got := readAccessLevel(t, ctx, cli, rwSiteNID); got != readOnly {
		t.Fatalf("PLC-RW.ctrl.site static tag AccessLevel=%d, want %d (read-only)", got, readOnly)
	}
	// Engine.WriteTag must also reject non-writable tags with ErrTagNotWritable (2012).
	if err := eng.WriteTag(nb.WriteRequest{Source: "PLC-RW", Group: "ctrl", Tag: "temperature", Value: 12.3}); !errors.Is(err, nb.ErrTagNotWritable) {
		t.Fatalf("expected ErrTagNotWritable for PLC-RW.ctrl.temperature, got %v", err)
	} else if code := nb.WriteErrorCode(err); code != 2012 {
		t.Fatalf("expected Neuron error code 2012, got %d", code)
	}
	// Writing allowed tag "setpoint" over OPC UA succeeds.
	if err := cli.WriteValue(ctx, rwSetNID, ua.NewVariant(55.5)); err != nil {
		t.Fatalf("write PLC-RW.ctrl.setpoint: %v", err)
	}
	select {
	case req := <-writeCh:
		if req.Source != "PLC-RW" || req.Tag != "setpoint" || req.Value.(float64) != 55.5 {
			t.Fatalf("unexpected write req: %+v", req)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for setpoint write callback")
	}

	// 3. Inline DataFrame.Metas writability hints.
	if got := readAccessLevel(t, ctx, cli, metaSensorNID); got != readOnly {
		t.Fatalf("meta_grp.sensor AccessLevel=%d, want %d", got, readOnly)
	}
	if got := readAccessLevel(t, ctx, cli, metaValveNID); got != readWrite {
		t.Fatalf("meta_grp.valve AccessLevel=%d, want %d", got, readWrite)
	}
	if got := readAccessLevel(t, ctx, cli, metaAttrRONID); got != readOnly {
		t.Fatalf("meta_grp.attr_ro AccessLevel=%d, want %d", got, readOnly)
	}

	// 4. Dynamic runtime policy flip: enable OnWrite + SetWritableTags on PLC-RO without publishing a new frame.
	roSrc.OnWrite(func(req nb.WriteRequest) error {
		writeCh <- req
		return nil
	})
	roSrc.SetWritableTags("telemetry", "cmd")

	if got := readAccessLevel(t, ctx, cli, roCmdNID); got != readWrite {
		t.Fatalf("expected PLC-RO.telemetry.cmd to dynamically flip to read-write (%d), got %d", readWrite, got)
	}
	if got := readAccessLevel(t, ctx, cli, roTempNID); got != readOnly {
		t.Fatalf("expected PLC-RO.telemetry.temp to remain read-only (%d), got %d", readOnly, got)
	}
	// Value must be preserved across AccessLevel refresh.
	if dv, err := cli.ReadValue(ctx, roCmdNID); err != nil || dv.Status != ua.StatusGood || dv.Value.Value().(int64) != 0 {
		t.Fatalf("expected PLC-RO.telemetry.cmd value preserved (0), got dv=%+v err=%v", dv, err)
	}

	// 5. Removing write handler dynamically reverts node back to read-only.
	roSrc.OnWrite(nil)
	if got := readAccessLevel(t, ctx, cli, roCmdNID); got != readOnly {
		t.Fatalf("expected PLC-RO.telemetry.cmd to revert to read-only (%d), got %d", readOnly, got)
	}
}

func TestOPCUAServerWildcardEndpointAndPortConflictWarning(t *testing.T) {
	pkiDir := t.TempDir()
	eng, err := nb.New(nb.WithPlugins(opcuaserver.New(opcuaserver.WithPKIBaseDir(pkiDir))))
	if err != nil {
		t.Fatalf("new engine: %v", err)
	}
	defer eng.Close()

	// 1. Binding 0.0.0.0:0 must advertise a routable IPv4 (never "[::]" or "0.0.0.0").
	p := opcuaserver.New(opcuaserver.WithPKIBaseDir(t.TempDir()))
	inst := p.NewInstance("wildcard-opcua", nb.RuntimeHooks{})
	if err := inst.ApplyConfig(map[string]any{"host": "0.0.0.0", "port": 0, "security-policy": 0}); err != nil {
		t.Fatalf("apply config: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := inst.Start(ctx); err != nil {
		t.Fatalf("start wildcard opcua: %v", err)
	}
	defer inst.Stop()
	ep := inst.(interface{ EndpointURL() string }).EndpointURL()
	if ep == "" || ep == "opc.tcp://[::]:0" {
		t.Fatalf("invalid wildcard EndpointURL: %q", ep)
	}
	if host, _, err := net.SplitHostPort(ep[len("opc.tcp://"):]); err != nil || host == "::" || host == "0.0.0.0" {
		t.Fatalf("expected routable IPv4 advertise host in EndpointURL, got %q (err=%v)", ep, err)
	}

	// 2. Port conflict on SetNodeSetting keeps config saved (READY) AND surfaces nb.ErrStartFailed.
	busyLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("occupy port: %v", err)
	}
	defer busyLn.Close()
	busyPort := busyLn.Addr().(*net.TCPAddr).Port

	if _, err := eng.CreateNode("opcua-conflict", "OPC UA Server"); err != nil {
		t.Fatalf("create node: %v", err)
	}
	err = eng.SetNodeSetting("opcua-conflict", map[string]any{
		"host":            "127.0.0.1",
		"port":            busyPort,
		"security-policy": 0,
	})
	if !errors.Is(err, nb.ErrStartFailed) {
		t.Fatalf("expected ErrStartFailed on port conflict, got %v", err)
	}
	// Config must still be saved and state must be READY.
	_, configured, err := eng.GetNodeSetting("opcua-conflict")
	if err != nil || !configured {
		t.Fatalf("expected config to remain saved after ErrStartFailed, configured=%v err=%v", configured, err)
	}
	st, err := eng.GetNodeState("opcua-conflict")
	if err != nil || st.Running != nb.RunningStateReady {
		t.Fatalf("expected READY state after start failure, got %+v err=%v", st, err)
	}
}
