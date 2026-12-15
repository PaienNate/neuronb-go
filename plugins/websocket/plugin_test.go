package websocket_test

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	socketio "github.com/PaienNate/pineutil/evsocket/v2"

	nb "github.com/PaienNate/neuronb-go"
	wsplugin "github.com/PaienNate/neuronb-go/plugins/websocket"
)

func TestWebSocketClientModePublishAndReverseWrite(t *testing.T) {
	receivedCh := make(chan string, 4)
	writeRespCh := make(chan string, 2)
	serverSM := socketio.NewSocketInstance()
	defer serverSM.Shutdown()

	var serverSideUUID string
	connectedCh := make(chan string, 1)
	serverSM.On(socketio.EventConnect, func(p *socketio.EventPayload) {
		select {
		case connectedCh <- p.SocketUUID:
		default:
		}
	})
	serverSM.On(socketio.EventMessage, func(p *socketio.EventPayload) {
		txt := string(p.Data)
		if strings.Contains(txt, `"uuid"`) {
			writeRespCh <- txt
		} else {
			receivedCh <- txt
		}
	})

	srv := httptest.NewServer(serverSM.New())
	defer srv.Close()
	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")

	writeGotCh := make(chan nb.WriteRequest, 1)
	engine, err := nb.New(nb.WithPlugins(wsplugin.New()))
	if err != nil {
		t.Fatalf("new engine: %v", err)
	}
	defer engine.Close()

	engine.OnWrite(func(req nb.WriteRequest) error {
		writeGotCh <- req
		return nil
	})
	engine.RegisterSource("plc-1", "grp-1")

	if _, err := engine.CreateNode("ws-client-1", "WebSocket"); err != nil {
		t.Fatalf("create node: %v", err)
	}
	if err := engine.AddSubscription(nb.Subscription{
		App:    "ws-client-1",
		Source: "plc-1",
		Group:  "grp-1",
		Params: &nb.SubscriptionParams{StaticTags: map[string]any{"site": "SZ"}},
	}); err != nil {
		t.Fatalf("add sub: %v", err)
	}
	if err := engine.SetNodeSetting("ws-client-1", map[string]any{
		"mode":   0,
		"format": nb.UploadFormatValues,
		"url":    wsURL,
	}); err != nil {
		t.Fatalf("set setting: %v", err)
	}

	select {
	case serverSideUUID = <-connectedCh:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for websocket client connection")
	}

	// Wait briefly for LinkStateConnected to settle on client side
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		st, _ := engine.GetNodeState("ws-client-1")
		if st.Link == nb.LinkStateConnected {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

	engine.PublishValues("plc-1", "grp-1", map[string]any{"temp": 42.5})

	select {
	case msg := <-receivedCh:
		var doc map[string]any
		if err := json.Unmarshal([]byte(msg), &doc); err != nil {
			t.Fatalf("invalid json received: %v (%s)", err, msg)
		}
		vals := doc["values"].(map[string]any)
		if vals["temp"].(float64) != 42.5 || vals["site"] != "SZ" {
			t.Fatalf("unexpected payload values: %s", msg)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for published websocket message")
	}

	// Reverse write command from server -> client -> Engine.OnWrite
	cmd := `{"uuid":"req-1","node":"plc-1","group":"grp-1","tag":"setpoint","value":88}`
	if err := serverSM.EmitTo(serverSideUUID, []byte(cmd), socketio.TextMessage); err != nil {
		t.Fatalf("emit write cmd: %v", err)
	}
	select {
	case req := <-writeGotCh:
		if req.Source != "plc-1" || req.Tag != "setpoint" || req.Value.(float64) != 88 {
			t.Fatalf("unexpected write request: %+v", req)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for reverse write callback")
	}
	select {
	case resp := <-writeRespCh:
		if !strings.Contains(resp, `"error":0`) {
			t.Fatalf("unexpected write response: %s", resp)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for write response")
	}
}

func TestWebSocketServerModeBroadcast(t *testing.T) {
	p := wsplugin.New()
	inst := p.NewInstance("ws-srv", nb.RuntimeHooks{})
	if err := inst.ApplyConfig(map[string]any{
		"mode":        1,
		"format":      nb.UploadFormatTags,
		"listen-addr": "127.0.0.1:0",
		"listen-path": "/ws",
	}); err != nil {
		t.Fatalf("apply config: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := inst.Start(ctx); err != nil {
		t.Fatalf("start server: %v", err)
	}
	defer inst.Stop()

	type addrGetter interface{ BoundAddr() string }
	bound := inst.(addrGetter).BoundAddr()

	clientSM := socketio.NewSocketInstance()
	defer clientSM.Shutdown()

	gotCh := make(chan string, 2)
	cws := clientSM.NewClient("ws://"+bound+"/ws", socketio.ClientOptions{})
	cws.OnTextMessage = func(m string) { gotCh <- m }
	if err := cws.Connect(); err != nil {
		t.Fatalf("client connect to ws server: %v", err)
	}

	// Wait until server registers the client
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if inst.LinkState() == nb.LinkStateConnected {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

	err := inst.Publish(ctx, nb.DataFrame{
		Source:    "dev-a",
		Group:     "g1",
		Timestamp: time.Now(),
		Values:    map[string]any{"rpm": 1500},
	}, nb.Subscription{App: "ws-srv", Source: "dev-a", Group: "g1"})
	if err != nil {
		t.Fatalf("publish server broadcast: %v", err)
	}

	select {
	case msg := <-gotCh:
		if !strings.Contains(msg, `"name":"rpm"`) || !strings.Contains(msg, `1500`) {
			t.Fatalf("unexpected tags-format payload: %s", msg)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for server mode broadcast")
	}
}
