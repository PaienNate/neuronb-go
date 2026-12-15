package sparkplugb_test

import (
	"context"
	"crypto/tls"
	"strings"
	"sync"
	"testing"
	"time"

	spbmqtt "github.com/otfabric/go-sparkplugb/mqtt"
	"github.com/otfabric/go-sparkplugb/payload"
	pb "github.com/otfabric/go-sparkplugb/proto"

	nb "github.com/PaienNate/neuronb-go"
	"github.com/PaienNate/neuronb-go/plugins/sparkplugb"
)

type publishedPacket struct {
	topic   string
	payload []byte
}

type mockTransport struct {
	mu      sync.Mutex
	subs    map[string]spbmqtt.MessageHandler
	pubCh   chan publishedPacket
	offline bool
}

func newMockTransport() *mockTransport {
	return &mockTransport{
		subs:  make(map[string]spbmqtt.MessageHandler),
		pubCh: make(chan publishedPacket, 32),
	}
}

func (m *mockTransport) Connect(_ context.Context, _ spbmqtt.ConnectOpts) error {
	return nil
}

func (m *mockTransport) Publish(_ context.Context, topic string, _ byte, _ bool, data []byte) error {
	m.mu.Lock()
	off := m.offline
	m.mu.Unlock()
	if off {
		return spbmqtt.ErrConnectionLost
	}
	m.pubCh <- publishedPacket{topic: topic, payload: append([]byte(nil), data...)}
	return nil
}

func (m *mockTransport) Subscribe(_ context.Context, topic string, _ byte, h spbmqtt.MessageHandler) error {
	m.mu.Lock()
	m.subs[topic] = h
	m.mu.Unlock()
	return nil
}

func (m *mockTransport) Disconnect(_ context.Context) error {
	return nil
}

func (m *mockTransport) deliver(topic string, data []byte) {
	m.mu.Lock()
	var handlers []spbmqtt.MessageHandler
	for pattern, h := range m.subs {
		if mqttTopicMatches(pattern, topic) {
			handlers = append(handlers, h)
		}
	}
	m.mu.Unlock()
	for _, h := range handlers {
		h(topic, data)
	}
}

func mqttTopicMatches(pattern, topic string) bool {
	if pattern == topic {
		return true
	}
	pParts := strings.Split(pattern, "/")
	tParts := strings.Split(topic, "/")
	for i := 0; i < len(pParts); i++ {
		if pParts[i] == "#" {
			return true
		}
		if i >= len(tParts) {
			return false
		}
		if pParts[i] != "+" && pParts[i] != tParts[i] {
			return false
		}
	}
	return len(pParts) == len(tParts)
}

func TestSparkplugBLifecycleAliasDCMDAndDDEATH(t *testing.T) {
	tr := newMockTransport()
	spbPlugin := sparkplugb.NewWithTransportFactory(func(_ *tls.Config) spbmqtt.Transport {
		return tr
	})

	writeCh := make(chan nb.WriteRequest, 2)
	engine, err := nb.New(nb.WithPlugins(spbPlugin))
	if err != nil {
		t.Fatalf("new engine: %v", err)
	}
	defer engine.Close()

	engine.OnWrite(func(req nb.WriteRequest) error {
		writeCh <- req
		return nil
	})
	engine.RegisterSource("PLC-01", "telemetry")

	if _, err := engine.CreateNode("spb-uns", "Sparkplug B"); err != nil {
		t.Fatalf("create node: %v", err)
	}
	if err := engine.AddSubscription(nb.Subscription{
		App:    "spb-uns",
		Source: "PLC-01",
		Group:  "telemetry",
	}); err != nil {
		t.Fatalf("add sub: %v", err)
	}
	if err := engine.SetNodeSetting("spb-uns", map[string]any{
		"client-id":    "spb-test",
		"group-id":     "factoryA",
		"node-id":      "gw01",
		"enable-alias": true,
		"group-path":   true,
		"host":         "127.0.0.1",
		"port":         1883,
	}); err != nil {
		t.Fatalf("set setting: %v", err)
	}

	// 1. Expect NBIRTH upon connection.
	pkt := waitPacket(t, tr.pubCh, "NBIRTH")
	if pkt.topic != "spBv1.0/factoryA/NBIRTH/gw01" {
		t.Fatalf("expected NBIRTH topic, got %s", pkt.topic)
	}

	// 2. First publish triggers DBIRTH with name + alias.
	engine.PublishValues("PLC-01", "telemetry", map[string]any{"temp": 25.5})
	pkt = waitPacket(t, tr.pubCh, "DBIRTH")
	if pkt.topic != "spBv1.0/factoryA/DBIRTH/gw01/PLC-01" {
		t.Fatalf("expected DBIRTH topic, got %s", pkt.topic)
	}
	birthPl, err := payload.Decode(pkt.payload)
	if err != nil {
		t.Fatalf("decode DBIRTH: %v", err)
	}
	if len(birthPl.Metrics) != 1 || birthPl.Metrics[0].GetName() != "telemetry/temp" || birthPl.Metrics[0].Alias == nil {
		t.Fatalf("unexpected DBIRTH metrics: %+v", birthPl.Metrics)
	}
	tempAlias := birthPl.Metrics[0].GetAlias()

	// 3. Second publish with same tag set triggers alias-only DDATA (name omitted).
	engine.PublishValues("PLC-01", "telemetry", map[string]any{"temp": 26.8})
	pkt = waitPacket(t, tr.pubCh, "DDATA")
	if pkt.topic != "spBv1.0/factoryA/DDATA/gw01/PLC-01" {
		t.Fatalf("expected DDATA topic, got %s", pkt.topic)
	}
	dataPl, err := payload.Decode(pkt.payload)
	if err != nil {
		t.Fatalf("decode DDATA: %v", err)
	}
	if len(dataPl.Metrics) != 1 || dataPl.Metrics[0].GetName() != "" || dataPl.Metrics[0].GetAlias() != tempAlias {
		t.Fatalf("expected alias-only DDATA metric, got name=%q alias=%d", dataPl.Metrics[0].GetName(), dataPl.Metrics[0].GetAlias())
	}

	// 4. Reverse DCMD using alias triggers Engine.OnWrite with resolved Source/Group/Tag.
	cmdMetric, err := payload.NewAliasMetric(tempAlias, payload.Double, 30.0)
	if err != nil {
		t.Fatalf("new alias metric: %v", err)
	}
	cmdBytes, err := payload.Encode(&pb.Payload{Metrics: []*pb.Payload_Metric{cmdMetric}})
	if err != nil {
		t.Fatalf("encode DCMD: %v", err)
	}
	tr.deliver("spBv1.0/factoryA/DCMD/gw01/PLC-01", cmdBytes)

	select {
	case req := <-writeCh:
		if req.Source != "PLC-01" || req.Group != "telemetry" || req.Tag != "temp" || req.Value.(float64) != 30.0 {
			t.Fatalf("unexpected DCMD write request: %+v", req)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for DCMD write callback")
	}

	// 5. Removing subscription emits DDEATH for PLC-01.
	if err := engine.DeleteSubscription("spb-uns", "PLC-01", "telemetry"); err != nil {
		t.Fatalf("delete sub: %v", err)
	}
	pkt = waitPacket(t, tr.pubCh, "DDEATH")
	if pkt.topic != "spBv1.0/factoryA/DDEATH/gw01/PLC-01" {
		t.Fatalf("expected DDEATH topic, got %s", pkt.topic)
	}
}

func waitPacket(t *testing.T, ch <-chan publishedPacket, label string) publishedPacket {
	t.Helper()
	select {
	case pkt := <-ch:
		return pkt
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for %s packet", label)
		return publishedPacket{}
	}
}
