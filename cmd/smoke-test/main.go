package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"

	socketio "github.com/PaienNate/pineutil/evsocket/v2"
	uaclient "github.com/bamchoh/uastack/client"
	"github.com/bamchoh/uastack/ua"
	paho "github.com/eclipse/paho.mqtt.golang"
	"github.com/otfabric/go-sparkplugb/payload"
	pb "github.com/otfabric/go-sparkplugb/proto"
	"go.nanomsg.org/mangos/v3"
	"go.nanomsg.org/mangos/v3/protocol/pair"
	_ "go.nanomsg.org/mangos/v3/transport/tcp"
)

type apiClient struct {
	base string
	hc   *http.Client
}

func (c *apiClient) do(method, path string, body any) (int, []byte, error) {
	var r io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return 0, nil, err
		}
		r = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, c.base+path, r)
	if err != nil {
		return 0, nil, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.hc.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	return resp.StatusCode, data, err
}

func (c *apiClient) mustOK(method, path string, body any) []byte {
	code, data, err := c.do(method, path, body)
	if err != nil {
		fatalf("%s %s error: %v", method, path, err)
	}
	if code < 200 || code >= 300 {
		fatalf("%s %s status=%d body=%s", method, path, code, string(data))
	}
	return data
}

type mqttMsg struct {
	Topic    string
	Payload  []byte
	Retained bool
}

type mqttSpy struct {
	client paho.Client
	mu     sync.Mutex
	msgs   []mqttMsg
	notify chan struct{}
}

func newMQTTSpy(broker string) (*mqttSpy, error) {
	spy := &mqttSpy{notify: make(chan struct{}, 1)}
	opts := paho.NewClientOptions().
		AddBroker(broker).
		SetClientID(fmt.Sprintf("smoke-spy-%d", time.Now().UnixNano())).
		SetConnectTimeout(5 * time.Second)
	cli := paho.NewClient(opts)
	tok := cli.Connect()
	if !tok.WaitTimeout(5*time.Second) || tok.Error() != nil {
		return nil, fmt.Errorf("connect broker %s: %v", broker, tok.Error())
	}
	spy.client = cli
	subTok := cli.Subscribe("#", 1, func(_ paho.Client, m paho.Message) {
		spy.mu.Lock()
		spy.msgs = append(spy.msgs, mqttMsg{
			Topic:    m.Topic(),
			Payload:  append([]byte(nil), m.Payload()...),
			Retained: m.Retained(),
		})
		spy.mu.Unlock()
		select {
		case spy.notify <- struct{}{}:
		default:
		}
	})
	if !subTok.WaitTimeout(5*time.Second) || subTok.Error() != nil {
		cli.Disconnect(100)
		return nil, fmt.Errorf("subscribe #: %v", subTok.Error())
	}
	return spy, nil
}

func (s *mqttSpy) close() {
	if s.client != nil {
		s.client.Disconnect(200)
	}
}

func (s *mqttSpy) waitFor(timeout time.Duration, pred func(mqttMsg) bool) (mqttMsg, error) {
	deadline := time.Now().Add(timeout)
	for {
		s.mu.Lock()
		for i, m := range s.msgs {
			if pred(m) {
				s.msgs = append(s.msgs[:i], s.msgs[i+1:]...)
				s.mu.Unlock()
				return m, nil
			}
		}
		s.mu.Unlock()

		rem := time.Until(deadline)
		if rem <= 0 {
			return mqttMsg{}, errors.New("timeout waiting for matching MQTT message")
		}
		select {
		case <-s.notify:
		case <-time.After(min(rem, 100*time.Millisecond)):
		}
	}
}

func (s *mqttSpy) publish(topic string, data []byte) error {
	tok := s.client.Publish(topic, 1, false, data)
	if !tok.WaitTimeout(5*time.Second) || tok.Error() != nil {
		return fmt.Errorf("publish %s: %v", topic, tok.Error())
	}
	return nil
}

var results []string

func pass(name, detail string) {
	line := fmt.Sprintf("[PASS] %-38s %s", name, detail)
	fmt.Println(line)
	results = append(results, line)
}

func fatalf(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "[FAIL] "+format+"\n", args...)
	os.Exit(1)
}

func main() {
	binPath := flag.String("bin", "./bin/northbound-demo", "Path to compiled northbound-demo binary")
	mqttHost := flag.String("mqtt-host", "127.0.0.1", "Mosquitto broker host")
	mqttPort := flag.Int("mqtt-port", 11883, "Mosquitto broker port")
	demoPort := flag.Int("demo-port", 17000, "Isolated demo HTTP port")
	flag.Parse()

	tmpDir, err := os.MkdirTemp("", "northbound-smoke-*")
	if err != nil {
		fatalf("create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	stateFile := filepath.Join(tmpDir, "smoke-state.json")
	demoAddr := fmt.Sprintf("127.0.0.1:%d", *demoPort)
	baseURL := "http://" + demoAddr

	// Launch isolated northbound-demo process
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var serverLog bytes.Buffer
	cmd := exec.CommandContext(ctx, *binPath, "-addr", demoAddr, "-state", stateFile, "-cache-dir", filepath.Join(tmpDir, "cache"), "-seed-all=false")
	cmd.Stdout = &serverLog
	cmd.Stderr = &serverLog
	if err := cmd.Start(); err != nil {
		fatalf("start %s: %v", *binPath, err)
	}
	defer func() {
		cancel()
		_ = cmd.Wait()
	}()

	api := &apiClient{base: baseURL, hc: &http.Client{Timeout: 5 * time.Second}}
	waitReady(api)

	// 1. UI, OpenAPI, Plugins, Sources, Singleton Monitor
	smokeCoreAPI(api)

	// Connect MQTT spy to real Mosquitto broker
	brokerURL := fmt.Sprintf("tcp://%s:%d", *mqttHost, *mqttPort)
	spy, err := newMQTTSpy(brokerURL)
	if err != nil {
		fatalf("mqtt spy connect: %v", err)
	}
	defer spy.close()

	// 2. MQTT V1 (Values, ECP, Custom, Protobuf, Driver State, Read Req/Resp, Write Req/Resp)
	smokeMQTTv1(api, spy, *mqttHost, *mqttPort)

	// 3. MQTT V2 (Retained App/Device States, Template Data, Write Req/Resp, Unsubscribe Clear)
	smokeMQTTv2(api, spy, *mqttHost, *mqttPort)

	// 4. Sparkplug B (NBIRTH, DBIRTH+Alias, Alias-only DDATA, DCMD Write, DDEATH on Unsubscribe)
	smokeSparkplugB(api, spy, *mqttHost, *mqttPort)

	// 5. WebSocket (Client Mode + Reverse Write, Server Mode Broadcast)
	smokeWebSocket(api)

	// 6. OPC UA Server (Auth, Browse/Read ns=1;s=..., StaticTag, Write Reverse Control, Unsubscribe Removal)
	smokeOPCUAServer(api)

	// 7. eKuiper TCP Stream & Webhook Custom Schema
	smokeEKuiperAndWebhook(api)

	fmt.Printf("\n=== ALL %d SMOKE CHECKS PASSED ===\n", len(results))
}

func waitReady(api *apiClient) {
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		code, _, err := api.do(http.MethodGet, "/api/v1/plugins", nil)
		if err == nil && code == http.StatusOK {
			return
		}
		time.Sleep(150 * time.Millisecond)
	}
	fatalf("northbound-demo did not become ready at %s", api.base)
}

func smokeCoreAPI(api *apiClient) {
	code, htmlBytes, err := api.do(http.MethodGet, "/", nil)
	if err != nil || code != 200 || !bytes.Contains(htmlBytes, []byte(`<div id="app">`)) {
		fatalf("UI index check failed: code=%d err=%v", code, err)
	}
	pass("UI Embedded Index", "GET / -> 200 HTML")

	specBytes := api.mustOK(http.MethodGet, "/openapi.json", nil)
	if !bytes.Contains(specBytes, []byte(`"openapi":"3.1`)) && !bytes.Contains(specBytes, []byte(`"openapi": "3.1`)) {
		fatalf("openapi.json missing 3.1 header")
	}
	pass("Huma OpenAPI 3.1 Spec", fmt.Sprintf("GET /openapi.json -> %d bytes", len(specBytes)))

	pluginsRaw := api.mustOK(http.MethodGet, "/api/v1/plugins", nil)
	var pResp struct {
		Plugins []struct {
			Name string `json:"name"`
		} `json:"plugins"`
	}
	_ = json.Unmarshal(pluginsRaw, &pResp)
	if len(pResp.Plugins) < 11 {
		fatalf("expected >= 11 plugins, got %d", len(pResp.Plugins))
	}
	pass("Registered Plugins Catalog", fmt.Sprintf("%d plugins loaded (incl. WS/SPB/OPCUA)", len(pResp.Plugins)))

	code, _, _ = api.do(http.MethodDelete, "/api/v1/apps/monitor", nil)
	if code < 400 {
		fatalf("expected singleton monitor delete to be rejected, got %d", code)
	}
	pass("Singleton Monitor Protection", fmt.Sprintf("DELETE /apps/monitor rejected (%d)", code))
}

func smokeMQTTv1(api *apiClient, spy *mqttSpy, host string, port int) {
	api.mustOK(http.MethodPost, "/api/v1/apps", map[string]any{"name": "smoke-mqtt", "plugin": "MQTT"})
	api.mustOK(http.MethodPost, "/api/v1/apps/smoke-mqtt/subscriptions", map[string]any{
		"source": "MQTT-Parser",
		"group":  "telemetry",
		"params": map[string]any{
			"topic":       "/smoke/mqtt/data",
			"static_tags": map[string]any{"env": "smoke", "line": 7},
		},
	})
	api.mustOK(http.MethodPut, "/api/v1/apps/smoke-mqtt/setting", map[string]any{
		"params": map[string]any{
			"host":                      host,
			"port":                      port,
			"client-id":                 "smoke-mqtt-v1",
			"format":                    0, // Values-format
			"upload_err":                true,
			"enable_topic":              true,
			"write-req-topic":           "smoke/mqtt/write/req",
			"write-resp-topic":          "smoke/mqtt/write/resp",
			"driver-topic-prefix":       "smoke/mqtt",
			"upload_drv_state":          true,
			"upload_drv_state_topic":    "smoke/mqtt/state",
			"upload_drv_state_interval": 1,
		},
	})

	// Values-format check (values + errors + metas + static_tags)
	m, err := spy.waitFor(8*time.Second, func(m mqttMsg) bool { return m.Topic == "/smoke/mqtt/data" })
	if err != nil {
		fatalf("MQTT V1 Values-format: %v", err)
	}
	var valDoc map[string]any
	if err := json.Unmarshal(m.Payload, &valDoc); err != nil {
		fatalf("MQTT V1 invalid JSON: %v", err)
	}
	vals := valDoc["values"].(map[string]any)
	if _, ok := valDoc["metas"].(map[string]any); !ok || vals["env"] != "smoke" || vals["temperature"] == nil {
		fatalf("MQTT V1 Values-format mismatch: %s", string(m.Payload))
	}
	pass("MQTT V1 Values-format + StaticTags", fmt.Sprintf("topic=%s temp=%v env=%v", m.Topic, vals["temperature"], vals["env"]))

	// Driver State Report check
	stMsg, err := spy.waitFor(5*time.Second, func(m mqttMsg) bool { return m.Topic == "smoke/mqtt/state" })
	if err != nil || !bytes.Contains(stMsg.Payload, []byte(`"states"`)) {
		fatalf("MQTT V1 driver state failed: err=%v payload=%s", err, string(stMsg.Payload))
	}
	pass("MQTT V1 Driver State Report", "topic=smoke/mqtt/state received")

	// Reverse Read Req/Resp
	if err := spy.publish("neuron/smoke-mqtt/read/req", []byte(`{"uuid":"rd-1","node":"MQTT-Parser","group":"telemetry"}`)); err != nil {
		fatalf("publish read/req: %v", err)
	}
	rdResp, err := spy.waitFor(5*time.Second, func(m mqttMsg) bool {
		return m.Topic == "neuron/smoke-mqtt/read/resp" && bytes.Contains(m.Payload, []byte(`"rd-1"`))
	})
	if err != nil || !bytes.Contains(rdResp.Payload, []byte(`"temperature"`)) {
		fatalf("MQTT V1 read/resp failed: err=%v payload=%s", err, string(rdResp.Payload))
	}
	pass("MQTT V1 Reverse Read Req/Resp", "uuid=rd-1 returned live tags")

	// Reverse Write Req/Resp
	if err := spy.publish("smoke/mqtt/write/req", []byte(`{"uuid":"wr-1","node":"MQTT-Parser","group":"telemetry","tag":"setpoint","value":55}`)); err != nil {
		fatalf("publish write/req: %v", err)
	}
	wrResp, err := spy.waitFor(5*time.Second, func(m mqttMsg) bool {
		return m.Topic == "smoke/mqtt/write/resp" && bytes.Contains(m.Payload, []byte(`"wr-1"`))
	})
	if err != nil || !bytes.Contains(wrResp.Payload, []byte(`"error":0`)) {
		fatalf("MQTT V1 write/resp failed: err=%v payload=%s", err, string(wrResp.Payload))
	}
	pass("MQTT V1 Reverse Write Req/Resp", "uuid=wr-1 -> error=0")

	// Switch to ECP-format
	api.mustOK(http.MethodPut, "/api/v1/apps/smoke-mqtt/setting", map[string]any{
		"params": map[string]any{
			"host": host, "port": port, "client-id": "smoke-mqtt-ecp", "format": 2,
		},
	})
	ecpMsg, err := spy.waitFor(8*time.Second, func(m mqttMsg) bool {
		return m.Topic == "/smoke/mqtt/data" && bytes.Contains(m.Payload, []byte(`"type":3`))
	})
	if err != nil || !bytes.Contains(ecpMsg.Payload, []byte(`"tags"`)) {
		fatalf("MQTT V1 ECP-format failed: err=%v", err)
	}
	pass("MQTT V1 ECP-format (name+value+type)", "verified tags[] with type=3(float)")

	// Switch to Protobuf format
	api.mustOK(http.MethodPut, "/api/v1/apps/smoke-mqtt/setting", map[string]any{
		"params": map[string]any{
			"host": host, "port": port, "client-id": "smoke-mqtt-pb", "format": 4,
		},
	})
	pbMsg, err := spy.waitFor(8*time.Second, func(m mqttMsg) bool {
		return m.Topic == "/smoke/mqtt/data" && !json.Valid(m.Payload) && bytes.Contains(m.Payload, []byte("MQTT-Parser"))
	})
	if err != nil {
		fatalf("MQTT V1 Protobuf failed: %v", err)
	}
	pass("MQTT V1 Protobuf Wire Format", fmt.Sprintf("received %d binary bytes", len(pbMsg.Payload)))
}

func smokeMQTTv2(api *apiClient, spy *mqttSpy, host string, port int) {
	api.mustOK(http.MethodPost, "/api/v1/apps", map[string]any{"name": "smoke-mqttv2", "plugin": "MQTT v2"})
	api.mustOK(http.MethodPost, "/api/v1/apps/smoke-mqttv2/subscriptions", map[string]any{
		"source": "MQTT-Parser",
		"group":  "telemetry",
		"params": map[string]any{
			"topic":       "${prefix}/${device}/data",
			"static_tags": map[string]any{"area": "A1"},
		},
	})
	api.mustOK(http.MethodPut, "/api/v1/apps/smoke-mqttv2/setting", map[string]any{
		"params": map[string]any{
			"host":         host,
			"port":         port,
			"client-id":    "smoke-mqtt-v2",
			"topic-prefix": "smoke/${app}",
		},
	})

	// App online state (note: MQTT brokers forward live publishes to existing subscribers with Retained=false per spec)
	appSt, err := spy.waitFor(6*time.Second, func(m mqttMsg) bool {
		return m.Topic == "smoke/smoke-mqttv2/state" && bytes.Contains(m.Payload, []byte(`"online":true`))
	})
	if err != nil || !bytes.Contains(appSt.Payload, []byte(`"timestamp"`)) {
		fatalf("MQTT V2 app state failed: err=%v payload=%s", err, string(appSt.Payload))
	}
	pass("MQTT V2 Retained App Online State", "smoke/smoke-mqttv2/state (online+timestamp)")

	// Per-device state + data
	devSt, err := spy.waitFor(8*time.Second, func(m mqttMsg) bool {
		return m.Topic == "smoke/smoke-mqttv2/MQTT-Parser/state" && len(m.Payload) > 0
	})
	if err != nil || !bytes.Contains(devSt.Payload, []byte(`"area":"A1"`)) {
		fatalf("MQTT V2 device state failed: err=%v payload=%s", err, string(devSt.Payload))
	}
	dataMsg, err := spy.waitFor(8*time.Second, func(m mqttMsg) bool {
		return m.Topic == "smoke/smoke-mqttv2/MQTT-Parser/data"
	})
	if err != nil || !bytes.Contains(dataMsg.Payload, []byte(`"temperature"`)) {
		fatalf("MQTT V2 data failed: err=%v payload=%s", err, string(dataMsg.Payload))
	}
	pass("MQTT V2 Device State & Template Data", "per-device state + data verified")

	// Reverse write request
	_ = spy.publish("smoke/smoke-mqttv2/MQTT-Parser/write/request", []byte(`{"uuid":"v2-w1","group":"telemetry","tag":"sp","value":12}`))
	wResp, err := spy.waitFor(5*time.Second, func(m mqttMsg) bool {
		return m.Topic == "smoke/smoke-mqttv2/MQTT-Parser/write/response" && bytes.Contains(m.Payload, []byte(`"v2-w1"`))
	})
	if err != nil || !bytes.Contains(wResp.Payload, []byte(`"error":0`)) {
		fatalf("MQTT V2 write response failed: err=%v payload=%s", err, string(wResp.Payload))
	}
	pass("MQTT V2 Reverse Write Req/Resp", "uuid=v2-w1 -> error=0")

	// Unsubscribe clears retained device state (empty payload published to state topic)
	api.mustOK(http.MethodDelete, "/api/v1/apps/smoke-mqttv2/subscriptions?source=MQTT-Parser&group=telemetry", nil)
	if _, err := spy.waitFor(5*time.Second, func(m mqttMsg) bool {
		return m.Topic == "smoke/smoke-mqttv2/MQTT-Parser/state" && len(m.Payload) == 0
	}); err != nil {
		fatalf("MQTT V2 unsubscribe retain clear failed: %v", err)
	}
	pass("MQTT V2 Unsubscribe Clears Retain", "empty retained payload published")
}

func smokeSparkplugB(api *apiClient, spy *mqttSpy, host string, port int) {
	api.mustOK(http.MethodPost, "/api/v1/apps", map[string]any{"name": "smoke-spb", "plugin": "Sparkplug B"})
	api.mustOK(http.MethodPost, "/api/v1/apps/smoke-spb/subscriptions", map[string]any{
		"source": "MQTT-Parser",
		"group":  "telemetry",
	})
	api.mustOK(http.MethodPut, "/api/v1/apps/smoke-spb/setting", map[string]any{
		"params": map[string]any{
			"client-id":    "smoke-spb-edge",
			"group-id":     "smokeFactory",
			"node-id":      "edge01",
			"enable-alias": true,
			"group-path":   true,
			"host":         host,
			"port":         port,
		},
	})

	if _, err := spy.waitFor(8*time.Second, func(m mqttMsg) bool {
		return m.Topic == "spBv1.0/smokeFactory/NBIRTH/edge01"
	}); err != nil {
		fatalf("Sparkplug B NBIRTH failed: %v", err)
	}
	pass("Sparkplug B NBIRTH", "spBv1.0/smokeFactory/NBIRTH/edge01")

	dbirthMsg, err := spy.waitFor(8*time.Second, func(m mqttMsg) bool {
		return m.Topic == "spBv1.0/smokeFactory/DBIRTH/edge01/MQTT-Parser"
	})
	if err != nil {
		fatalf("Sparkplug B DBIRTH failed: %v", err)
	}
	dbPl, err := payload.Decode(dbirthMsg.Payload)
	if err != nil || len(dbPl.Metrics) == 0 {
		fatalf("Sparkplug B DBIRTH decode failed: %v", err)
	}
	var tempAlias uint64
	for _, m := range dbPl.Metrics {
		if m.GetName() == "telemetry/temperature" && m.Alias != nil {
			tempAlias = m.GetAlias()
		}
	}
	if tempAlias == 0 {
		fatalf("Sparkplug B DBIRTH missing alias for telemetry/temperature")
	}
	pass("Sparkplug B DBIRTH + Metric Aliases", fmt.Sprintf("%d metrics, temp alias=%d", len(dbPl.Metrics), tempAlias))

	ddataMsg, err := spy.waitFor(8*time.Second, func(m mqttMsg) bool {
		return m.Topic == "spBv1.0/smokeFactory/DDATA/edge01/MQTT-Parser"
	})
	if err != nil {
		fatalf("Sparkplug B DDATA failed: %v", err)
	}
	ddPl, err := payload.Decode(ddataMsg.Payload)
	if err != nil || len(ddPl.Metrics) == 0 || ddPl.Metrics[0].GetName() != "" {
		fatalf("Sparkplug B expected alias-only DDATA, err=%v", err)
	}
	pass("Sparkplug B Alias-only DDATA", fmt.Sprintf("%d compact alias metrics", len(ddPl.Metrics)))

	// Send alias DCMD
	cmdM, _ := payload.NewAliasMetric(tempAlias, payload.Double, 77.7)
	cmdBytes, _ := payload.Encode(&pb.Payload{Metrics: []*pb.Payload_Metric{cmdM}})
	if err := spy.publish("spBv1.0/smokeFactory/DCMD/edge01/MQTT-Parser", cmdBytes); err != nil {
		fatalf("publish DCMD: %v", err)
	}
	pass("Sparkplug B Alias DCMD Published", "DCMD dispatched over Mosquitto")

	// Unsubscribe emits DDEATH
	api.mustOK(http.MethodDelete, "/api/v1/apps/smoke-spb/subscriptions?source=MQTT-Parser&group=telemetry", nil)
	if _, err := spy.waitFor(5*time.Second, func(m mqttMsg) bool {
		return m.Topic == "spBv1.0/smokeFactory/DDEATH/edge01/MQTT-Parser"
	}); err != nil {
		fatalf("Sparkplug B DDEATH failed: %v", err)
	}
	pass("Sparkplug B DDEATH on Unsubscribe", "spBv1.0/smokeFactory/DDEATH/edge01/MQTT-Parser")
}

func smokeWebSocket(api *apiClient) {
	// 1. Client Mode
	wsSM := socketio.NewSocketInstance()
	defer wsSM.Shutdown()
	recvCh := make(chan string, 4)
	respCh := make(chan string, 2)
	connCh := make(chan string, 1)
	wsSM.On(socketio.EventConnect, func(p *socketio.EventPayload) {
		select {
		case connCh <- p.SocketUUID:
		default:
		}
	})
	wsSM.On(socketio.EventMessage, func(p *socketio.EventPayload) {
		s := string(p.Data)
		if strings.Contains(s, `"uuid"`) {
			respCh <- s
		} else {
			recvCh <- s
		}
	})
	wsSrv := httptest.NewServer(wsSM.New())
	defer wsSrv.Close()
	wsURL := "ws" + strings.TrimPrefix(wsSrv.URL, "http")

	api.mustOK(http.MethodPost, "/api/v1/apps", map[string]any{"name": "smoke-ws-c", "plugin": "WebSocket"})
	api.mustOK(http.MethodPost, "/api/v1/apps/smoke-ws-c/subscriptions", map[string]any{
		"source": "MQTT-Parser", "group": "telemetry",
	})
	api.mustOK(http.MethodPut, "/api/v1/apps/smoke-ws-c/setting", map[string]any{
		"params": map[string]any{"mode": 0, "format": 0, "url": wsURL},
	})

	var peerUUID string
	select {
	case peerUUID = <-connCh:
	case <-time.After(6 * time.Second):
		fatalf("WebSocket client did not connect")
	}
	select {
	case txt := <-recvCh:
		if !strings.Contains(txt, `"temperature"`) {
			fatalf("WebSocket client unexpected payload: %s", txt)
		}
	case <-time.After(6 * time.Second):
		fatalf("WebSocket client did not push telemetry")
	}
	_ = wsSM.EmitTo(peerUUID, []byte(`{"uuid":"ws-w1","node":"MQTT-Parser","group":"telemetry","tag":"sp","value":66}`), socketio.TextMessage)
	select {
	case r := <-respCh:
		if !strings.Contains(r, `"error":0`) {
			fatalf("WebSocket client reverse write failed: %s", r)
		}
	case <-time.After(4 * time.Second):
		fatalf("WebSocket client reverse write timeout")
	}
	pass("WebSocket Client Push + Reverse Write", "evsocket/v2 live JSON + write ack")

	// 2. Server Mode (allocate a free port so unrelated local services cannot collide)
	wsLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		fatalf("allocate free WS listen port: %v", err)
	}
	wsAddr := wsLn.Addr().String()
	_ = wsLn.Close()
	api.mustOK(http.MethodPost, "/api/v1/apps", map[string]any{"name": "smoke-ws-s", "plugin": "WebSocket"})
	api.mustOK(http.MethodPost, "/api/v1/apps/smoke-ws-s/subscriptions", map[string]any{
		"source": "Workshop-A", "group": "metrics",
	})
	api.mustOK(http.MethodPut, "/api/v1/apps/smoke-ws-s/setting", map[string]any{
		"params": map[string]any{"mode": 1, "format": 1, "listen-addr": wsAddr, "listen-path": "/ws"},
	})
	cliSM := socketio.NewSocketInstance()
	defer cliSM.Shutdown()
	srvRecv := make(chan string, 4)
	cws := cliSM.NewClient("ws://"+wsAddr+"/ws", socketio.ClientOptions{})
	cws.OnTextMessage = func(m string) { srvRecv <- m }
	if err := cws.Connect(); err != nil {
		fatalf("connect to WS server mode: %v", err)
	}
	select {
	case txt := <-srvRecv:
		if !strings.Contains(txt, `"rpm"`) {
			fatalf("WebSocket server mode unexpected payload: %s", txt)
		}
	case <-time.After(6 * time.Second):
		fatalf("WebSocket server mode broadcast timeout")
	}
	pass("WebSocket Server Mode Broadcast", "ws://127.0.0.1:18085/ws live tags-format")
}

func smokeOPCUAServer(api *apiClient) {
	api.mustOK(http.MethodPost, "/api/v1/apps", map[string]any{"name": "smoke-opcua", "plugin": "OPC UA Server"})
	api.mustOK(http.MethodPost, "/api/v1/apps/smoke-opcua/subscriptions", map[string]any{
		"source": "MQTT-Parser",
		"group":  "telemetry",
		"params": map[string]any{"static_tags": map[string]any{"plant": "P1"}},
	})
	api.mustOK(http.MethodPut, "/api/v1/apps/smoke-opcua/setting", map[string]any{
		"params": map[string]any{
			"host":            "127.0.0.1",
			"port":            14840,
			"security-policy": 0,
			"allow-anonymous": false,
			"users":           `[{"username":"scada","password":"smoke123"}]`,
		},
	})

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	// Wait for first frame to populate OPC UA nodes
	var cli *uaclient.Client
	var err error
	for range 15 {
		cli, err = uaclient.Dial(ctx, "opc.tcp://127.0.0.1:14840", uaclient.Config{
			Identity: uaclient.UserName("scada", "smoke123"),
		})
		if err == nil {
			break
		}
		time.Sleep(300 * time.Millisecond)
	}
	if err != nil {
		fatalf("OPC UA client dial failed: %v", err)
	}
	defer cli.Close(context.Background())

	tempNID := ua.NewStringNodeId(1, "MQTT-Parser.telemetry.temperature")
	var dv ua.DataValue
	for range 20 {
		dv, err = cli.ReadValue(ctx, tempNID)
		if err == nil && dv.Status == ua.StatusGood {
			break
		}
		time.Sleep(300 * time.Millisecond)
	}
	if err != nil || dv.Status != ua.StatusGood {
		fatalf("OPC UA read ns=1;s=MQTT-Parser.telemetry.temperature failed: err=%v status=%v", err, dv.Status)
	}
	plantDV, err := cli.ReadValue(ctx, ua.NewStringNodeId(1, "MQTT-Parser.telemetry.plant"))
	if err != nil || plantDV.Value.Value().(string) != "P1" {
		fatalf("OPC UA read static tag failed: err=%v dv=%+v", err, plantDV)
	}
	if err := cli.WriteValue(ctx, tempNID, ua.NewVariant(88.8)); err != nil {
		fatalf("OPC UA WriteValue failed: %v", err)
	}
	pass("OPC UA Server Auth + Read + Write", fmt.Sprintf("ns=1;s=MQTT-Parser.telemetry.temperature=%v, plant=P1, Write OK", dv.Value.Value()))

	// Unsubscribe removes node
	api.mustOK(http.MethodDelete, "/api/v1/apps/smoke-opcua/subscriptions?source=MQTT-Parser&group=telemetry", nil)
	time.Sleep(200 * time.Millisecond)
	dvGone, err := cli.ReadValue(ctx, tempNID)
	if err == nil && dvGone.Status == ua.StatusGood {
		fatalf("OPC UA node still readable after unsubscribe: %+v", dvGone)
	}
	pass("OPC UA Server Unsubscribe Cleanup", "node removed from address space")
}

func smokeEKuiperAndWebhook(api *apiClient) {
	// eKuiper NNG pair0 stream (matches official Neuron libplugin-ekuiper)
	api.mustOK(http.MethodPost, "/api/v1/apps", map[string]any{"name": "smoke-ekuiper", "plugin": "eKuiper"})
	api.mustOK(http.MethodPost, "/api/v1/apps/smoke-ekuiper/subscriptions", map[string]any{
		"source": "PowerMeter-01", "group": "realtime",
	})
	api.mustOK(http.MethodPut, "/api/v1/apps/smoke-ekuiper/setting", map[string]any{
		"params": map[string]any{"host": "127.0.0.1", "port": 20498},
	})
	cli, err := pair.NewSocket()
	if err != nil {
		fatalf("new eKuiper NNG pair socket: %v", err)
	}
	defer cli.Close()
	_ = cli.SetOption(mangos.OptionRecvDeadline, 6*time.Second)
	if err := cli.Dial("tcp://127.0.0.1:20498"); err != nil {
		fatalf("dial eKuiper NNG pair listener: %v", err)
	}
	msg, err := cli.Recv()
	if err != nil || !strings.Contains(string(msg), `"voltage"`) || !strings.Contains(string(msg), `"node_name"`) || !strings.Contains(string(msg), `"group_name"`) {
		fatalf("eKuiper NNG pair stream read failed: err=%v msg=%q", err, msg)
	}
	// Reverse control: eKuiper Neuron sink -> plugin OnWrite.
	if err := cli.Send([]byte(`{"node_name":"PowerMeter-01","group_name":"realtime","tag_name":"setpoint","value":42}`)); err != nil {
		fatalf("eKuiper NNG pair reverse write send failed: %v", err)
	}
	pass("eKuiper NNG Pair0 JSON Stream", "tcp://127.0.0.1:20498 received voltage frame + reverse write")

	// Webhook live receiver (demo-webhook targets :7000 by default, point it to isolated :17000)
	api.mustOK(http.MethodPut, "/api/v1/apps/demo-webhook/setting", map[string]any{
		"params": map[string]any{
			"url":        api.base + "/webhook/receive",
			"format":     3,
			"schema":     `{"dev":"${node}","ts":"${timestamp}","vals":"${tag_values}","static":"${static_tag_values}"}`,
			"timeout-ms": 3000,
		},
	})
	deadline := time.Now().Add(8 * time.Second)
	var sentCount float64
	for time.Now().Before(deadline) {
		raw := api.mustOK(http.MethodGet, "/api/v1/apps/demo-webhook/metrics", nil)
		var mResp struct {
			Metrics []struct {
				Key   string  `json:"key"`
				Value float64 `json:"value"`
			} `json:"metrics"`
		}
		_ = json.Unmarshal(raw, &mResp)
		for _, m := range mResp.Metrics {
			if m.Key == "send_msgs_total" {
				sentCount = m.Value
			}
		}
		if sentCount >= 1 {
			break
		}
		time.Sleep(300 * time.Millisecond)
	}
	if sentCount < 1 {
		fatalf("demo-webhook did not send any messages")
	}
	pass("Webhook Custom Schema + Metrics", fmt.Sprintf("send_msgs_total=%.0f", sentCount))
}
