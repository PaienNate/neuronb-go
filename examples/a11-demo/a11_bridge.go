package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	paho "github.com/eclipse/paho.mqtt.golang"

	nb "github.com/PaienNate/neuronb-go"
)

// A11DataTopic matches platform_datacenter's gateway device telemetry topic:
// v1/{gatewayId}/{category}/{deviceGuid}/data
const A11DataTopic = "v1/+/+/+/data"

// A11SourceConfig defines the runtime-configurable MQTT source connection for A11 telemetry.
type A11SourceConfig struct {
	BrokerURL          string `json:"broker_url"`
	ClientID           string `json:"client_id"`
	Username           string `json:"username"`
	Password           string `json:"password"`
	Topic              string `json:"topic"`
	AutoConvertTypes   bool   `json:"auto_convert_types"`
	Simulate           bool   `json:"simulate"`
	InsecureSkipVerify bool   `json:"insecure_skip_verify"`
}

// A11IncomingSample captures a recently received v1/+/+/+/data message for live UI preview.
type A11IncomingSample struct {
	Time         int64          `json:"time"`
	Topic        string         `json:"topic"`
	GatewayID    string         `json:"gateway_id"`
	Category     string         `json:"category"`
	DeviceGUID   string         `json:"device_guid"`
	Group        string         `json:"group"`
	RawPayload   string         `json:"raw_payload"`
	ParsedValues map[string]any `json:"parsed_values,omitempty"`
	Error        string         `json:"error,omitempty"`
}

// A11DiscoveredDevice summarizes an auto-discovered A11 device and its groups.
type A11DiscoveredDevice struct {
	DeviceGUID string   `json:"device_guid"`
	GatewayID  string   `json:"gateway_id"`
	Category   string   `json:"category"`
	Model      string   `json:"model"`
	Groups     []string `json:"groups"`
	LastSeen   int64    `json:"last_seen"`
}

// A11BridgeStatus is returned by GET /api/a11/source/status for live monitoring on /source.
type A11BridgeStatus struct {
	Config         A11SourceConfig       `json:"config"`
	Connected      bool                  `json:"connected"`
	LastError      string                `json:"last_error"`
	ConnectedAt    int64                 `json:"connected_at"`
	ReceivedMsgs   int64                 `json:"received_msgs"`
	ParsedFrames   int64                 `json:"parsed_frames"`
	ParseErrors    int64                 `json:"parse_errors"`
	LastMsgAt      int64                 `json:"last_msg_at"`
	Devices        []A11DiscoveredDevice `json:"devices"`
	RecentIncoming []A11IncomingSample   `json:"recent_incoming"`
}

// A11TagValue mirrors platform_datacenter's model.InsertForwardRequest ({"val": "..."}).
type A11TagValue struct {
	Val json.RawMessage `json:"val"`
}

// A11ForwardDataRequest mirrors A11_PLATFORM_APP/service/platform_datacenter/model/data.go ForwardDataRequest.
type A11ForwardDataRequest struct {
	Mid         string                  `json:"mid"`
	DataType    string                  `json:"type"`
	Timestamp   string                  `json:"timestamp"`
	Module      string                  `json:"module"`
	Mark        string                  `json:"mark"`
	DeviceID    string                  `json:"deviceId"`
	Model       string                  `json:"model"`
	DataQuality *int                    `json:"data_quality,omitempty"`
	Data        map[string]*A11TagValue `json:"data"`
	Token       string                  `json:"token"`
}

// A11TopicMeta holds structured identifiers parsed from v1/{gatewayId}/{category}/{deviceGuid}/data.
type A11TopicMeta struct {
	GatewayID  string
	Category   string
	DeviceGUID string
	ModelName  string
}

// ParseA11Topic extracts gatewayId, category, deviceGuid, and modelName using the exact
// convention in platform_datacenter/controller/v1/data/data.go.
func ParseA11Topic(topic string) (A11TopicMeta, error) {
	parts := strings.Split(topic, "/")
	if len(parts) != 5 || parts[0] != "v1" || parts[4] != "data" {
		return A11TopicMeta{}, fmt.Errorf("invalid A11 data topic %q: expected v1/{gateway}/{category}/{deviceGuid}/data", topic)
	}
	gw := strings.TrimSpace(parts[1])
	cat := strings.TrimSpace(parts[2])
	dev := strings.TrimSpace(parts[3])
	if gw == "" || dev == "" {
		return A11TopicMeta{}, fmt.Errorf("empty gateway or deviceGuid in topic %q", topic)
	}
	modelName := deriveA11ModelName(dev)
	return A11TopicMeta{
		GatewayID:  gw,
		Category:   cat,
		DeviceGUID: dev,
		ModelName:  modelName,
	}, nil
}

func deriveA11ModelName(devGUID string) string {
	split := strings.Split(devGUID, "_")
	if len(split) <= 1 {
		return devGUID
	}
	return strings.Join(split[:len(split)-1], "_")
}

// ParseA11Payload decodes both single-object (ForwardDataRequest) and array ([]ForwardDataRequest)
// formats accepted by platform_datacenter/controller/v1/data/data.go, converting them into
// northbound.DataFrame slices ready for Engine.Publish.
func ParseA11Payload(topic string, payload []byte, autoConvertTypes bool) (A11TopicMeta, []nb.DataFrame, error) {
	tmeta, err := ParseA11Topic(topic)
	if err != nil {
		return A11TopicMeta{}, nil, err
	}
	trimmed := bytes.TrimSpace(payload)
	if len(trimmed) == 0 {
		return tmeta, nil, errors.New("empty payload")
	}

	var records []A11ForwardDataRequest
	if trimmed[0] == '[' {
		if err := json.Unmarshal(trimmed, &records); err != nil {
			return tmeta, nil, fmt.Errorf("unmarshal A11 array payload: %w", err)
		}
	} else if trimmed[0] == '{' {
		var single A11ForwardDataRequest
		if err := json.Unmarshal(trimmed, &single); err != nil {
			return tmeta, nil, fmt.Errorf("unmarshal A11 object payload: %w", err)
		}
		records = []A11ForwardDataRequest{single}
	} else {
		return tmeta, nil, fmt.Errorf("unexpected A11 payload prefix %q", string(trimmed[:1]))
	}

	frames := make([]nb.DataFrame, 0, len(records))
	for _, rec := range records {
		devID := strings.TrimSpace(rec.DeviceID)
		if devID == "" {
			devID = tmeta.DeviceGUID
		}
		modelName := strings.TrimSpace(rec.Model)
		if modelName == "" {
			modelName = deriveA11ModelName(devID)
		}
		group := strings.TrimSpace(rec.Module)
		if group == "" {
			group = "default"
		}

		ts := time.Now()
		if s := strings.TrimSpace(rec.Timestamp); s != "" {
			if ms, err := strconv.ParseInt(s, 10, 64); err == nil && ms > 0 {
				ts = time.UnixMilli(ms)
			}
		}

		values := make(map[string]any, len(rec.Data))
		metas := make(map[string]map[string]any, len(rec.Data))
		for k, item := range rec.Data {
			if item == nil || len(bytes.TrimSpace(item.Val)) == 0 {
				continue
			}
			val, ok := decodeA11Val(item.Val, autoConvertTypes)
			if !ok {
				continue
			}
			values[k] = val
			tagMeta := map[string]any{
				"source_timestamp": ts.UnixMilli(),
			}
			if rec.DataQuality != nil {
				tagMeta["quality"] = *rec.DataQuality
			}
			metas[k] = tagMeta
		}
		if len(values) == 0 {
			continue
		}

		props := map[string]any{
			"gateway_id": tmeta.GatewayID,
			"category":   tmeta.Category,
			"model":      modelName,
			"device_id":  devID,
		}
		if rec.DataType != "" {
			props["data_type"] = rec.DataType
		}
		if rec.Mark != "" {
			props["mark"] = rec.Mark
		}

		frames = append(frames, nb.DataFrame{
			Source:     devID,
			Group:      group,
			Timestamp:  ts,
			Values:     values,
			Metas:      metas,
			Properties: props,
		})
	}
	return tmeta, frames, nil
}

func decodeA11Val(raw json.RawMessage, autoConvert bool) (any, bool) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil, false
	}
	var decoded any
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.UseNumber()
	if err := dec.Decode(&decoded); err != nil {
		return nil, false
	}
	switch v := decoded.(type) {
	case json.Number:
		if i64, err := v.Int64(); err == nil {
			return i64, true
		}
		if f64, err := v.Float64(); err == nil {
			return f64, true
		}
		return v.String(), true
	case string:
		if !autoConvert {
			return v, true
		}
		s := strings.TrimSpace(v)
		if s == "" {
			return "", true
		}
		if s == "true" {
			return true, true
		}
		if s == "false" {
			return false, true
		}
		if !(len(s) > 1 && s[0] == '0' && s[1] != '.') {
			if i64, err := strconv.ParseInt(s, 10, 64); err == nil {
				return i64, true
			}
		}
		if strings.ContainsAny(s, ".eE") {
			if f64, err := strconv.ParseFloat(s, 64); err == nil {
				return f64, true
			}
		}
		return v, true
	default:
		return v, true
	}
}

type discoveredDevState struct {
	meta     A11TopicMeta
	groups   map[string]struct{}
	lastSeen int64
}

// A11Bridge manages a runtime-reconfigurable MQTT source connection subscribing to A11
// v1/+/+/+/data telemetry, auto-registering discovered devices/properties into northbound.Engine,
// bridging reverse writes back to iotp/v1/commandDelivery/{gatewayId}/{category}, and optionally
// driving an in-process A11 gateway simulator.
type A11Bridge struct {
	engine     *nb.Engine
	configPath string

	mu          sync.RWMutex
	cfg         A11SourceConfig
	client      paho.Client
	connected   bool
	connectedAt int64
	lastError   string
	simCancel   context.CancelFunc
	simWg       sync.WaitGroup

	receivedMsgs atomic.Int64
	parsedFrames atomic.Int64
	parseErrors  atomic.Int64
	lastMsgAt    atomic.Int64

	devMu    sync.RWMutex
	knownDev map[string]*discoveredDevState

	recentMu sync.Mutex
	recent   []A11IncomingSample
}

func NewA11Bridge(engine *nb.Engine, configPath string, initialCfg A11SourceConfig) *A11Bridge {
	b := &A11Bridge{
		engine:     engine,
		configPath: configPath,
		cfg:        normalizeSourceConfig(initialCfg),
		knownDev:   make(map[string]*discoveredDevState),
	}
	if configPath != "" {
		if saved, err := loadSourceConfig(configPath); err == nil && saved.BrokerURL != "" {
			b.cfg = normalizeSourceConfig(saved)
		}
	}
	engine.OnWrite(b.handleReverseWrite)
	return b
}

func normalizeSourceConfig(cfg A11SourceConfig) A11SourceConfig {
	cfg.BrokerURL = strings.TrimSpace(cfg.BrokerURL)
	if cfg.BrokerURL != "" && !strings.Contains(cfg.BrokerURL, "://") {
		cfg.BrokerURL = "tcp://" + cfg.BrokerURL
	}
	cfg.ClientID = strings.TrimSpace(cfg.ClientID)
	cfg.Username = strings.TrimSpace(cfg.Username)
	cfg.Topic = strings.TrimSpace(cfg.Topic)
	if cfg.Topic == "" {
		cfg.Topic = A11DataTopic
	}
	return cfg
}

func loadSourceConfig(path string) (A11SourceConfig, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return A11SourceConfig{}, err
	}
	var cfg A11SourceConfig
	if err := json.Unmarshal(raw, &cfg); err != nil {
		return A11SourceConfig{}, err
	}
	return cfg, nil
}

func saveSourceConfig(path string, cfg A11SourceConfig) error {
	if path == "" {
		return nil
	}
	raw, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, raw, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

// Start connects using the bridge's current configuration.
func (b *A11Bridge) Start() error {
	b.mu.RLock()
	cfg := b.cfg
	b.mu.RUnlock()
	if cfg.BrokerURL == "" {
		return nil
	}
	return b.ApplyConfig(cfg)
}

// ApplyConfig disconnects any existing source client/simulator, persists the new config,
// connects to the specified MQTT broker (with optional username/password & TLS), and subscribes.
func (b *A11Bridge) ApplyConfig(in A11SourceConfig) error {
	cfg := normalizeSourceConfig(in)
	if cfg.BrokerURL == "" {
		return errors.New("MQTT Broker 地址不能为空（例如 tcp://192.168.1.10:1883）")
	}

	// Stop previous simulator & client cleanly first.
	b.stopSimulator()
	b.disconnectClientOnly()

	clientID := cfg.ClientID
	if clientID == "" {
		clientID = fmt.Sprintf("a11-nb-bridge-%d", time.Now().UnixNano()%100000)
	}

	opts := paho.NewClientOptions().
		AddBroker(cfg.BrokerURL).
		SetClientID(clientID).
		SetAutoReconnect(true).
		SetConnectRetry(true).
		SetConnectRetryInterval(3 * time.Second).
		SetConnectTimeout(5 * time.Second)

	if cfg.Username != "" {
		opts.SetUsername(cfg.Username)
	}
	if cfg.Password != "" {
		opts.SetPassword(cfg.Password)
	}
	if strings.HasPrefix(cfg.BrokerURL, "ssl://") || strings.HasPrefix(cfg.BrokerURL, "tls://") || strings.HasPrefix(cfg.BrokerURL, "wss://") {
		opts.SetTLSConfig(&tls.Config{
			MinVersion:         tls.VersionTLS12,
			InsecureSkipVerify: cfg.InsecureSkipVerify,
		})
	}

	var client paho.Client
	opts.OnConnect = func(c paho.Client) {
		tok := c.Subscribe(cfg.Topic, 1, b.onMessage)
		if tok.WaitTimeout(5*time.Second) && tok.Error() != nil {
			b.mu.Lock()
			if b.client == c {
				b.lastError = fmt.Sprintf("订阅主题 %s 失败: %v", cfg.Topic, tok.Error())
			}
			b.mu.Unlock()
			log.Printf("[A11Bridge] subscribe %s failed: %v", cfg.Topic, tok.Error())
			return
		}
		b.mu.Lock()
		if b.client == c {
			b.connected = true
			b.connectedAt = time.Now().UnixMilli()
			b.lastError = ""
		}
		b.mu.Unlock()
		log.Printf("[A11Bridge] connected to %s (user=%q) subscribed %s", cfg.BrokerURL, cfg.Username, cfg.Topic)
	}
	opts.OnConnectionLost = func(c paho.Client, err error) {
		b.mu.Lock()
		if b.client == c {
			b.connected = false
			if err != nil {
				b.lastError = err.Error()
			}
		}
		b.mu.Unlock()
		log.Printf("[A11Bridge] connection lost: %v (auto-reconnecting)", err)
	}

	client = paho.NewClient(opts)

	b.mu.Lock()
	b.cfg = cfg
	b.client = client
	b.connected = false
	b.lastError = ""
	b.mu.Unlock()

	_ = saveSourceConfig(b.configPath, cfg)

	tok := client.Connect()
	if !tok.WaitTimeout(5 * time.Second) {
		err := fmt.Errorf("连接 MQTT Broker %s 超时（5s）", cfg.BrokerURL)
		b.mu.Lock()
		b.lastError = err.Error()
		b.mu.Unlock()
		return err
	}
	if err := tok.Error(); err != nil {
		b.mu.Lock()
		b.lastError = err.Error()
		b.mu.Unlock()
		return fmt.Errorf("连接 MQTT Broker %s 失败: %w", cfg.BrokerURL, err)
	}

	b.mu.Lock()
	b.connected = true
	if b.connectedAt == 0 {
		b.connectedAt = time.Now().UnixMilli()
	}
	b.lastError = ""
	b.mu.Unlock()

	if cfg.Simulate {
		b.startSimulator(cfg)
	}
	return nil
}

// Disconnect stops both the simulator and the active MQTT source client.
func (b *A11Bridge) Disconnect() {
	b.stopSimulator()
	b.disconnectClientOnly()
}

// Stop shuts down the bridge cleanly on process exit.
func (b *A11Bridge) Stop() {
	b.Disconnect()
}

func (b *A11Bridge) disconnectClientOnly() {
	b.mu.Lock()
	c := b.client
	b.client = nil
	b.connected = false
	b.mu.Unlock()
	if c != nil {
		c.Disconnect(250)
	}
}

func (b *A11Bridge) startSimulator(cfg A11SourceConfig) {
	b.stopSimulator()
	simCtx, cancel := context.WithCancel(context.Background())
	b.mu.Lock()
	b.simCancel = cancel
	b.mu.Unlock()

	b.simWg.Add(1)
	go func() {
		defer b.simWg.Done()
		runA11GatewaySimulator(simCtx, cfg)
	}()
}

func (b *A11Bridge) stopSimulator() {
	b.mu.Lock()
	cancel := b.simCancel
	b.simCancel = nil
	b.mu.Unlock()
	if cancel != nil {
		cancel()
	}
	b.simWg.Wait()
}

// ClearRecent clears the recent incoming payload preview list.
func (b *A11Bridge) ClearRecent() {
	b.recentMu.Lock()
	b.recent = nil
	b.recentMu.Unlock()
}

// Status returns a live snapshot of config, connection state, counters, discovered devices, and recent messages.
func (b *A11Bridge) Status() A11BridgeStatus {
	b.mu.RLock()
	cfg := b.cfg
	connected := b.connected && b.client != nil && b.client.IsConnectionOpen()
	lastErr := b.lastError
	connectedAt := b.connectedAt
	b.mu.RUnlock()

	b.devMu.RLock()
	devs := make([]A11DiscoveredDevice, 0, len(b.knownDev))
	for guid, st := range b.knownDev {
		grps := make([]string, 0, len(st.groups))
		for g := range st.groups {
			grps = append(grps, g)
		}
		sort.Strings(grps)
		devs = append(devs, A11DiscoveredDevice{
			DeviceGUID: guid,
			GatewayID:  st.meta.GatewayID,
			Category:   st.meta.Category,
			Model:      st.meta.ModelName,
			Groups:     grps,
			LastSeen:   st.lastSeen,
		})
	}
	b.devMu.RUnlock()
	sort.Slice(devs, func(i, j int) bool { return devs[i].DeviceGUID < devs[j].DeviceGUID })

	b.recentMu.Lock()
	recent := make([]A11IncomingSample, len(b.recent))
	copy(recent, b.recent)
	b.recentMu.Unlock()

	return A11BridgeStatus{
		Config:         cfg,
		Connected:      connected,
		LastError:      lastErr,
		ConnectedAt:    connectedAt,
		ReceivedMsgs:   b.receivedMsgs.Load(),
		ParsedFrames:   b.parsedFrames.Load(),
		ParseErrors:    b.parseErrors.Load(),
		LastMsgAt:      b.lastMsgAt.Load(),
		Devices:        devs,
		RecentIncoming: recent,
	}
}

func (b *A11Bridge) onMessage(_ paho.Client, msg paho.Message) {
	nowMs := time.Now().UnixMilli()
	b.receivedMsgs.Add(1)
	b.lastMsgAt.Store(nowMs)

	b.mu.RLock()
	autoConvert := b.cfg.AutoConvertTypes
	b.mu.RUnlock()

	rawStr := string(msg.Payload())
	if len(rawStr) > 2048 {
		rawStr = rawStr[:2048] + "...(truncated)"
	}

	tmeta, frames, err := ParseA11Payload(msg.Topic(), msg.Payload(), autoConvert)
	if err != nil {
		b.parseErrors.Add(1)
		b.recordIncoming(A11IncomingSample{
			Time:       nowMs,
			Topic:      msg.Topic(),
			RawPayload: rawStr,
			Error:      err.Error(),
		})
		return
	}
	for _, f := range frames {
		b.parsedFrames.Add(1)
		b.ensureSourceRegistered(tmeta, f, nowMs)
		b.engine.Publish(f)
		b.recordIncoming(A11IncomingSample{
			Time:         nowMs,
			Topic:        msg.Topic(),
			GatewayID:    tmeta.GatewayID,
			Category:     tmeta.Category,
			DeviceGUID:   f.Source,
			Group:        f.Group,
			RawPayload:   rawStr,
			ParsedValues: f.Values,
		})
	}
}

func (b *A11Bridge) recordIncoming(sample A11IncomingSample) {
	const maxSamples = 12
	b.recentMu.Lock()
	b.recent = append([]A11IncomingSample{sample}, b.recent...)
	if len(b.recent) > maxSamples {
		b.recent = b.recent[:maxSamples]
	}
	b.recentMu.Unlock()
}

func (b *A11Bridge) ensureSourceRegistered(tmeta A11TopicMeta, frame nb.DataFrame, nowMs int64) {
	b.devMu.Lock()
	st, exists := b.knownDev[frame.Source]
	metaChanged := false
	if !exists {
		st = &discoveredDevState{
			meta:     tmeta,
			groups:   map[string]struct{}{frame.Group: {}},
			lastSeen: nowMs,
		}
		b.knownDev[frame.Source] = st
		metaChanged = true
	} else {
		metaChanged = st.meta != tmeta
		st.meta = tmeta
		st.groups[frame.Group] = struct{}{}
		st.lastSeen = nowMs
	}
	b.devMu.Unlock()

	handle := b.engine.EmbedSource(frame.Source, frame.Group)
	if !exists || metaChanged {
		handle.SetProperties(frame.Properties)
	}
	// Expose NeuronEX-compatible metadata to taosExplorer: node plugin/protocol and
	// per-tag Neuron type codes inferred from the live A11 payload.
	handle.SetPlugin("A11 MQTT")
	if tags := inferA11TagMetas(frame); len(tags) > 0 {
		handle.SetTagMeta(frame.Group, tags...)
	}
}

func inferA11TagMetas(frame nb.DataFrame) []nb.TagMeta {
	if len(frame.Values) == 0 {
		return nil
	}
	names := make([]string, 0, len(frame.Values))
	for name := range frame.Values {
		names = append(names, name)
	}
	sort.Strings(names)
	out := make([]nb.TagMeta, 0, len(names))
	for _, name := range names {
		tp := nb.InferTagType(frame.Values[name])
		out = append(out, nb.TagMeta{
			Name:         name,
			Type:         tp,
			Attribute:    int(nb.TagAttrRead | nb.TagAttrSubscribe),
			Description:  "A11 telemetry",
			ResolvedType: tp,
		})
	}
	return out
}

func (b *A11Bridge) handleReverseWrite(req nb.WriteRequest) error {
	b.devMu.RLock()
	st, ok := b.knownDev[req.Source]
	var meta A11TopicMeta
	if ok {
		meta = st.meta
	}
	b.devMu.RUnlock()
	if !ok {
		return fmt.Errorf("unknown A11 device %q: no gateway routing cached yet", req.Source)
	}

	b.mu.RLock()
	client := b.client
	b.mu.RUnlock()
	if client == nil || !client.IsConnectionOpen() {
		return errors.New("A11 MQTT bridge is not connected")
	}

	cmdTopic := fmt.Sprintf("iotp/v1/commandDelivery/%s/%s", meta.GatewayID, meta.Category)
	cmdBody, err := json.Marshal(map[string]any{
		"source_app": req.App,
		"devId":      req.Source,
		"gatewayId":  meta.GatewayID,
		"module":     req.Group,
		"tag":        req.Tag,
		"value":      fmt.Sprint(req.Value),
		"timestamp":  time.Now().UnixMilli(),
	})
	if err != nil {
		return err
	}
	tok := client.Publish(cmdTopic, 1, false, cmdBody)
	if !tok.WaitTimeout(3 * time.Second) {
		return errors.New("publish A11 command timeout")
	}
	if err := tok.Error(); err != nil {
		return err
	}
	log.Printf("[A11Bridge Reverse Write] -> %s payload=%s", cmdTopic, string(cmdBody))
	return nil
}

// runA11GatewaySimulator publishes authentic A11 v1/{gatewayId}/{category}/{deviceGuid}/data
// messages into the configured MQTT broker so users can test immediately even without physical gateways.
func runA11GatewaySimulator(ctx context.Context, cfg A11SourceConfig) {
	opts := paho.NewClientOptions().
		AddBroker(cfg.BrokerURL).
		SetClientID(fmt.Sprintf("a11-gw-sim-%d", time.Now().UnixNano()%100000)).
		SetAutoReconnect(true)
	if cfg.Username != "" {
		opts.SetUsername(cfg.Username)
	}
	if cfg.Password != "" {
		opts.SetPassword(cfg.Password)
	}
	if strings.HasPrefix(cfg.BrokerURL, "ssl://") || strings.HasPrefix(cfg.BrokerURL, "tls://") || strings.HasPrefix(cfg.BrokerURL, "wss://") {
		opts.SetTLSConfig(&tls.Config{
			MinVersion:         tls.VersionTLS12,
			InsecureSkipVerify: cfg.InsecureSkipVerify,
		})
	}

	client := paho.NewClient(opts)
	if tok := client.Connect(); !tok.WaitTimeout(5*time.Second) || tok.Error() != nil {
		log.Printf("[A11 Simulator] connect %s failed: %v", cfg.BrokerURL, tok.Error())
		return
	}
	defer client.Disconnect(200)

	client.Subscribe("iotp/v1/commandDelivery/+/+", 1, func(_ paho.Client, m paho.Message) {
		log.Printf("[A11 Gateway Simulator Received Command] topic=%s payload=%s", m.Topic(), string(m.Payload()))
	})

	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	seq := 0
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			seq++
			tsStr := fmt.Sprintf("%d", now.UnixMilli())

			plcBatch := []map[string]any{
				{
					"mid":       fmt.Sprintf("m-%d", seq),
					"type":      "data",
					"timestamp": tsStr,
					"module":    "running_params",
					"mark":      "",
					"deviceId":  demoPLCDevID,
					"model":     "siemens_s7_1200",
					"data": map[string]any{
						"temperature":  map[string]any{"val": fmt.Sprintf("%.2f", 38.5+4.2*math.Sin(float64(seq)/4.0))},
						"pressure":     map[string]any{"val": fmt.Sprintf("%.2f", 1.25+0.08*math.Cos(float64(seq)/3.0))},
						"motor_rpm":    map[string]any{"val": fmt.Sprintf("%d", 1450+(seq%6)*15)},
						"running_flag": map[string]any{"val": "true"},
						"seq":          map[string]any{"val": fmt.Sprintf("%d", seq)},
					},
					"token": "",
				},
			}
			if b, err := json.Marshal(plcBatch); err == nil {
				client.Publish("v1/FT84321554903/plc/"+demoPLCDevID+"/data", 1, false, b)
			}

			hostSingle := map[string]any{
				"mid":       "",
				"timestamp": tsStr,
				"module":    "baseline_check",
				"mark":      "",
				"deviceId":  demoHostDevID,
				"model":     "middle_industry_host_security_guard_system",
				"data": map[string]any{
					"dev_ip":        map[string]any{"val": "10.201.250.1"},
					"dev_mac":       map[string]any{"val": "00-0C-29-B5-45-8E"},
					"dev_name":      map[string]any{"val": "ad_win7_64"},
					"policy_name":   map[string]any{"val": "baseline-sec-01"},
					"policy_result": map[string]any{"val": "通过"},
					"score":         map[string]any{"val": fmt.Sprintf("%d", 95+(seq%6))},
					"score_level":   map[string]any{"val": "安全合规"},
				},
				"token": "",
			}
			if b, err := json.Marshal(hostSingle); err == nil {
				client.Publish("v1/FT84321554903/host/"+demoHostDevID+"/data", 1, false, b)
			}

			wellBatch := []map[string]any{
				{
					"mid":       fmt.Sprintf("w-%d", seq),
					"timestamp": tsStr,
					"module":    "realtime_status",
					"deviceId":  demoWellDevID,
					"model":     "oil_well_pump",
					"data": map[string]any{
						"stroke_freq": map[string]any{"val": fmt.Sprintf("%.2f", 4.5+0.3*math.Sin(float64(seq)/5.0))},
						"load_max":    map[string]any{"val": fmt.Sprintf("%.1f", 68.4+float64(seq%5)*0.6)},
						"load_min":    map[string]any{"val": fmt.Sprintf("%.1f", 24.1+float64(seq%3)*0.4)},
						"current_a":   map[string]any{"val": fmt.Sprintf("%.2f", 18.2+0.5*math.Cos(float64(seq)/4.0))},
					},
				},
			}
			if b, err := json.Marshal(wellBatch); err == nil {
				client.Publish("v1/FT99001122334/cyjj/"+demoWellDevID+"/data", 1, false, b)
			}
		}
	}
}
