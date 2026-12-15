package mqtt

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	_ "embed"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	paho "github.com/eclipse/paho.mqtt.golang"

	nb "github.com/PaienNate/neuronb-go"
)

//go:embed mqtt.json
var mqttSchemaJSON []byte

//go:embed aws-iot.json
var awsSchemaJSON []byte

//go:embed azure-iot.json
var azureSchemaJSON []byte

var (
	parsedMQTTSchema  = nb.MustParseNeuronSchema(mqttSchemaJSON)
	parsedAWSSchema   = nb.MustParseNeuronSchema(awsSchemaJSON)
	parsedAzureSchema = nb.MustParseNeuronSchema(azureSchemaJSON)
)

type variantMode int

const (
	modeStandardMQTT variantMode = iota
	modeAWSIoT
	modeAzureIoT
)

type pluginVariant struct {
	meta   nb.PluginMeta
	schema []nb.SchemaField
	mode   variantMode
}

// New returns the built-in 1:1 Neuron-compatible MQTT northbound plugin.
func New() nb.Plugin {
	return &pluginVariant{
		meta: nb.PluginMeta{
			Name:             "MQTT",
			SchemaName:       "mqtt",
			Description:      "Northbound MQTT plugin bases on NanoSDK.",
			DescriptionZh:    "基于 NanoSDK 的北向应用 MQTT 插件",
			Kind:             nb.PluginKindSystem,
			SupportsTopic:    true,
			SupportsBatchSub: true,
		},
		schema: parsedMQTTSchema,
		mode:   modeStandardMQTT,
	}
}

// NewAWSIoT returns the built-in 1:1 Neuron-compatible AWS IoT northbound plugin.
func NewAWSIoT() nb.Plugin {
	return &pluginVariant{
		meta: nb.PluginMeta{
			Name:             "AWS IoT",
			SchemaName:       "aws-iot",
			Description:      "Northbound AWS IoT Core plugin based on MQTT over mTLS.",
			DescriptionZh:    "基于双向 TLS MQTT 的北向 AWS IoT Core 插件",
			Kind:             nb.PluginKindSystem,
			SupportsTopic:    true,
			SupportsBatchSub: true,
		},
		schema: parsedAWSSchema,
		mode:   modeAWSIoT,
	}
}

// NewAzureIoT returns the built-in 1:1 Neuron-compatible Azure IoT Hub northbound plugin.
func NewAzureIoT() nb.Plugin {
	return &pluginVariant{
		meta: nb.PluginMeta{
			Name:             "Azure IoT",
			SchemaName:       "azure-iot",
			Description:      "Northbound Azure IoT Hub plugin based on MQTT.",
			DescriptionZh:    "基于 MQTT 的北向 Azure IoT Hub 插件",
			Kind:             nb.PluginKindSystem,
			SupportsTopic:    false, // Azure IoT Hub uses fixed devices/{device-id}/messages/events/
			SupportsBatchSub: true,
		},
		schema: parsedAzureSchema,
		mode:   modeAzureIoT,
	}
}

func (p *pluginVariant) Meta() nb.PluginMeta     { return p.meta }
func (p *pluginVariant) Schema() []nb.SchemaField { return p.schema }

func (p *pluginVariant) NewInstance(nodeName string, hooks nb.RuntimeHooks) nb.PluginInstance {
	return &instance{
		nodeName: nodeName,
		hooks:    hooks,
		mode:     p.mode,
	}
}

type mqttConfig struct {
	Host             string
	Port             int
	ClientID         string
	Username         string
	Password         string
	QoS              byte
	Format           int
	CustomSchema     string
	CustomNodes      []nb.CustomSchemaNode
	UploadErr        bool
	EnableTopic      bool
	FixedUploadTopic string
	WriteReqTopic    string
	WriteRespTopic   string
	DriverPrefix     string
	UploadDrvState   bool
	StateTopic       string
	StateIntervalSec int
	OfflineCache     bool
	CacheMemMB       int
	CacheDiskMB      int
	CacheSyncMs      int
	SSL              bool
	CA               string
	Cert             string
	Key              string
}

type instance struct {
	nodeName string
	hooks    nb.RuntimeHooks
	mode     variantMode

	mu           sync.RWMutex
	cfg          mqttConfig
	client       paho.Client
	linked       atomic.Bool
	bgCancel     context.CancelFunc
	bgWg         sync.WaitGroup
	cacheMu      sync.Mutex
	cacheQueue   nb.OfflineQueue
	cacheDropped atomic.Int64
}

func (i *instance) ApplyConfig(params map[string]any) error {
	host := strings.TrimSpace(nb.ConfigString(params, "host", ""))
	if host == "" {
		return errors.New("host is required")
	}

	offlineCache := nb.ConfigBool(params, "offline-cache", false)
	cacheMemMB := nb.ConfigInt(params, "cache-mem-size", 8)
	cacheDiskMB := nb.ConfigInt(params, "cache-disk-size", 64)
	cacheSyncMs := max(10, nb.ConfigInt(params, "cache-sync-interval", 100))
	if offlineCache {
		if cacheMemMB < 1 || cacheDiskMB < 1 {
			return errors.New("cache-mem-size and cache-disk-size must be >= 1")
		}
		if cacheMemMB > cacheDiskMB {
			return fmt.Errorf("cache-mem-size (%d MB) must not exceed cache-disk-size (%d MB)", cacheMemMB, cacheDiskMB)
		}
	}

	var cfg mqttConfig
	switch i.mode {
	case modeAzureIoT:
		// Exact parity with plugins/mqtt/azure_iot_plugin.c
		deviceID := strings.TrimSpace(nb.ConfigString(params, "device-id", ""))
		if deviceID == "" {
			return errors.New("device-id is required")
		}
		authMode := nb.ConfigInt(params, "auth", 0) // 0=SAS, 1=X.509
		ca := nb.ConfigString(params, "ca", "")
		if strings.TrimSpace(ca) == "" {
			return errors.New("CA certificate is required for Azure IoT")
		}
		sas := ""
		cert := nb.ConfigString(params, "cert", "")
		key := nb.ConfigString(params, "key", "")
		if authMode == 0 {
			sas = nb.ConfigString(params, "sas", "")
			if strings.TrimSpace(sas) == "" {
				return errors.New("SAS token is required when authentication is Shared Access Signature")
			}
		} else {
			if strings.TrimSpace(cert) == "" || strings.TrimSpace(key) == "" {
				return errors.New("client certificate and private key are required for X.509 authentication")
			}
		}
		if _, err := buildTLSConfig(ca, cert, key); err != nil {
			return fmt.Errorf("invalid TLS configuration: %w", err)
		}
		cfg = mqttConfig{
			Host:             host,
			Port:             8883,
			ClientID:         deviceID,
			Username:         fmt.Sprintf("%s/%s/?api-version=2021-04-12", host, deviceID),
			Password:         sas,
			QoS:              byte(nb.ConfigInt(params, "qos", 0)),
			Format:           nb.ConfigInt(params, "format", nb.UploadFormatValues),
			UploadErr:        true,
			EnableTopic:      true,
			FixedUploadTopic: fmt.Sprintf("devices/%s/messages/events/", deviceID),
			WriteReqTopic:    fmt.Sprintf("devices/%s/messages/devicebound/#", deviceID),
			WriteRespTopic:   fmt.Sprintf("devices/%s/messages/events/", deviceID),
			OfflineCache:     offlineCache,
			CacheMemMB:       max(1, cacheMemMB),
			CacheDiskMB:      max(1, cacheDiskMB),
			CacheSyncMs:      cacheSyncMs,
			SSL:              true,
			CA:               ca,
			Cert:             cert,
			Key:              key,
		}

	case modeAWSIoT:
		clientID := strings.TrimSpace(nb.ConfigString(params, "client-id", ""))
		if clientID == "" {
			return errors.New("client-id is required")
		}
		port := nb.ConfigInt(params, "port", 8883)
		ssl := nb.ConfigBool(params, "ssl", true)
		ca := nb.ConfigString(params, "ca", "")
		cert := nb.ConfigString(params, "cert", "")
		key := nb.ConfigString(params, "key", "")
		if ssl && strings.TrimSpace(ca) == "" {
			return errors.New("Root CA certificate is required for AWS IoT")
		}
		if ssl {
			if _, err := buildTLSConfig(ca, cert, key); err != nil {
				return fmt.Errorf("invalid TLS configuration: %w", err)
			}
		}
		cfg = mqttConfig{
			Host:           host,
			Port:           port,
			ClientID:       clientID,
			QoS:            byte(nb.ConfigInt(params, "qos", 0)),
			Format:         nb.ConfigInt(params, "format", nb.UploadFormatValues),
			UploadErr:      true,
			EnableTopic:    true,
			WriteReqTopic:  nb.ConfigString(params, "write-req-topic", ""),
			WriteRespTopic: nb.ConfigString(params, "write-resp-topic", ""),
			OfflineCache:   offlineCache,
			CacheMemMB:     max(1, cacheMemMB),
			CacheDiskMB:    max(1, cacheDiskMB),
			CacheSyncMs:    cacheSyncMs,
			SSL:            ssl,
			CA:             ca,
			Cert:           cert,
			Key:            key,
		}

	default:
		port := nb.ConfigInt(params, "port", 1883)
		if port < 1 || port > 65535 {
			return fmt.Errorf("invalid port: %d", port)
		}
		clientID := strings.TrimSpace(nb.ConfigString(params, "client-id", ""))
		if clientID == "" {
			clientID = "neuron_" + i.nodeName
		}
		format := nb.ConfigInt(params, "format", nb.UploadFormatValues)
		customSchema := nb.ConfigString(params, "schema", "")
		var customNodes []nb.CustomSchemaNode
		if format == nb.UploadFormatCustom && strings.TrimSpace(customSchema) != "" {
			nodes, err := nb.ParseCustomSchema(customSchema)
			if err != nil {
				return fmt.Errorf("invalid custom schema: %w", err)
			}
			customNodes = nodes
		}
		ssl := nb.ConfigBool(params, "ssl", false)
		ca := nb.ConfigString(params, "ca", "")
		cert := nb.ConfigString(params, "cert", "")
		key := nb.ConfigString(params, "key", "")
		if ssl && (ca != "" || cert != "") {
			if _, err := buildTLSConfig(ca, cert, key); err != nil {
				return fmt.Errorf("invalid TLS configuration: %w", err)
			}
		}
		cfg = mqttConfig{
			Host:             host,
			Port:             port,
			ClientID:         clientID,
			Username:         nb.ConfigString(params, "username", ""),
			Password:         nb.ConfigString(params, "password", ""),
			QoS:              byte(nb.ConfigInt(params, "qos", 0)),
			Format:           format,
			CustomSchema:     customSchema,
			CustomNodes:      customNodes,
			UploadErr:        nb.ConfigBool(params, "upload_err", true),
			EnableTopic:      nb.ConfigBool(params, "enable_topic", true),
			WriteReqTopic:    nb.ConfigString(params, "write-req-topic", fmt.Sprintf("neuron/%s/write/req", i.nodeName)),
			WriteRespTopic:   nb.ConfigString(params, "write-resp-topic", fmt.Sprintf("neuron/%s/write/resp", i.nodeName)),
			DriverPrefix:     nb.ConfigString(params, "driver-topic-prefix", fmt.Sprintf("neuron/%s", i.nodeName)),
			UploadDrvState:   nb.ConfigBool(params, "upload_drv_state", false),
			StateTopic:       nb.ConfigString(params, "upload_drv_state_topic", fmt.Sprintf("neuron/%s/state/update", i.nodeName)),
			StateIntervalSec: max(1, nb.ConfigInt(params, "upload_drv_state_interval", 1)),
			OfflineCache:     offlineCache,
			CacheMemMB:       max(1, cacheMemMB),
			CacheDiskMB:      max(1, cacheDiskMB),
			CacheSyncMs:      cacheSyncMs,
			SSL:              ssl,
			CA:               ca,
			Cert:             cert,
			Key:              key,
		}
	}

	i.mu.Lock()
	i.cfg = cfg
	i.mu.Unlock()
	return nil
}

func (i *instance) Start(ctx context.Context) error {
	i.mu.Lock()
	cfg := i.cfg
	i.mu.Unlock()

	scheme := "tcp"
	if cfg.SSL {
		scheme = "ssl"
	}
	brokerURL := fmt.Sprintf("%s://%s:%d", scheme, cfg.Host, cfg.Port)

	opts := paho.NewClientOptions().
		AddBroker(brokerURL).
		SetClientID(cfg.ClientID).
		SetAutoReconnect(true).
		SetConnectRetry(true).
		SetConnectRetryInterval(3 * time.Second).
		SetConnectTimeout(5 * time.Second).
		SetKeepAlive(30 * time.Second).
		SetOnConnectHandler(func(c paho.Client) {
			i.linked.Store(true)
			if i.hooks.OnLinkChange != nil {
				i.hooks.OnLinkChange(nb.LinkStateConnected)
			}
			i.subscribeControlTopics(c)
		}).
		SetConnectionLostHandler(func(_ paho.Client, _ error) {
			i.linked.Store(false)
			if i.hooks.OnDisconnect != nil {
				i.hooks.OnDisconnect()
			}
			if i.hooks.OnLinkChange != nil {
				i.hooks.OnLinkChange(nb.LinkStateDisconnected)
			}
		})

	if cfg.Username != "" {
		opts.SetUsername(cfg.Username)
		opts.SetPassword(cfg.Password)
	}
	if cfg.SSL {
		tlsCfg, err := buildTLSConfig(cfg.CA, cfg.Cert, cfg.Key)
		if err != nil {
			return err
		}
		opts.SetTLSConfig(tlsCfg)
	}

	client := paho.NewClient(opts)
	bgCtx, bgCancel := context.WithCancel(ctx)
	i.mu.Lock()
	i.client = client
	i.bgCancel = bgCancel
	i.mu.Unlock()

	tok := client.Connect()
	go func() {
		if tok.WaitTimeout(3*time.Second) && tok.Error() == nil {
			i.linked.Store(true)
			if i.hooks.OnLinkChange != nil {
				i.hooks.OnLinkChange(nb.LinkStateConnected)
			}
		}
	}()

	if cfg.UploadDrvState && cfg.StateTopic != "" {
		i.bgWg.Add(1)
		go i.runStateReporter(bgCtx, cfg)
	}
	if cfg.OfflineCache {
		q, err := i.openCacheQueue(cfg)
		if err != nil {
			bgCancel()
			client.Disconnect(100)
			return err
		}
		i.bgWg.Add(1)
		go i.runCacheSyncer(bgCtx, cfg, q)
	}
	return nil
}

func (i *instance) openCacheQueue(cfg mqttConfig) (nb.OfflineQueue, error) {
	policy := nb.CachePolicy{
		Enabled:      true,
		MaxMemBytes:  int64(cfg.CacheMemMB) * 1024 * 1024,
		MaxDiskBytes: int64(cfg.CacheDiskMB) * 1024 * 1024,
		SyncInterval: time.Duration(cfg.CacheSyncMs) * time.Millisecond,
	}
	var (
		q   nb.OfflineQueue
		err error
	)
	if i.hooks.OpenOfflineQueue != nil {
		q, err = i.hooks.OpenOfflineQueue(policy)
	} else {
		q = nb.NewMemoryOfflineQueue(policy)
	}
	if err != nil {
		return nil, err
	}
	i.cacheMu.Lock()
	old := i.cacheQueue
	i.cacheQueue = q
	i.cacheMu.Unlock()
	if old != nil {
		_ = old.Close()
	}
	return q, nil
}

func (i *instance) getCacheQueue() nb.OfflineQueue {
	i.cacheMu.Lock()
	q := i.cacheQueue
	i.cacheMu.Unlock()
	return q
}

func (i *instance) Stop() error {
	i.mu.Lock()
	client := i.client
	cancel := i.bgCancel
	i.client = nil
	i.bgCancel = nil
	i.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	i.bgWg.Wait()

	i.linked.Store(false)
	if client != nil {
		client.Disconnect(250)
	}
	i.cacheMu.Lock()
	q := i.cacheQueue
	i.cacheQueue = nil
	i.cacheMu.Unlock()
	if q != nil {
		_ = q.Close()
	}
	return nil
}

func (i *instance) subscribeControlTopics(c paho.Client) {
	i.mu.RLock()
	cfg := i.cfg
	i.mu.RUnlock()
	if !cfg.EnableTopic {
		return
	}

	if cfg.WriteReqTopic != "" {
		c.Subscribe(cfg.WriteReqTopic, cfg.QoS, func(_ paho.Client, msg paho.Message) {
			i.handleWriteReq(c, cfg, msg.Payload())
		})
	}
	if i.mode == modeStandardMQTT {
		readReqNoSlash := fmt.Sprintf("neuron/%s/read/req", i.nodeName)
		readRespNoSlash := fmt.Sprintf("neuron/%s/read/resp", i.nodeName)
		c.Subscribe(readReqNoSlash, cfg.QoS, func(_ paho.Client, msg paho.Message) {
			i.handleReadReq(c, cfg, readRespNoSlash, msg.Payload())
		})
		readReqSlash := fmt.Sprintf("/neuron/%s/read/req", i.nodeName)
		readRespSlash := fmt.Sprintf("/neuron/%s/read/resp", i.nodeName)
		c.Subscribe(readReqSlash, cfg.QoS, func(_ paho.Client, msg paho.Message) {
			i.handleReadReq(c, cfg, readRespSlash, msg.Payload())
		})
	}
}

func (i *instance) handleWriteReq(c paho.Client, cfg mqttConfig, payload []byte) {
	resp := i.processWriteReq(payload)
	if len(resp) > 0 && cfg.WriteRespTopic != "" {
		c.Publish(cfg.WriteRespTopic, cfg.QoS, false, resp)
	}
}

func (i *instance) processWriteReq(payload []byte) []byte {
	type tagPair struct {
		Tag   string `json:"tag"`
		Value any    `json:"value"`
	}
	type groupBlock struct {
		Group string    `json:"group"`
		Tags  []tagPair `json:"tags"`
	}
	var req struct {
		UUID   string       `json:"uuid"`
		Node   string       `json:"node"`
		Group  string       `json:"group"`
		Tag    string       `json:"tag"`
		Value  any          `json:"value"`
		Tags   []tagPair    `json:"tags"`
		Groups []groupBlock `json:"groups"`
	}
	if err := json.Unmarshal(payload, &req); err != nil {
		return nil
	}

	type writeOp struct {
		group string
		tag   string
		value any
	}
	var ops []writeOp
	switch {
	case len(req.Groups) > 0:
		for _, gb := range req.Groups {
			for _, item := range gb.Tags {
				ops = append(ops, writeOp{group: gb.Group, tag: item.Tag, value: item.Value})
			}
		}
	case len(req.Tags) > 0:
		for _, item := range req.Tags {
			ops = append(ops, writeOp{group: req.Group, tag: item.Tag, value: item.Value})
		}
	case req.Tag != "":
		ops = append(ops, writeOp{group: req.Group, tag: req.Tag, value: req.Value})
	}

	errCode := 0
	if len(ops) == 0 {
		errCode = 1002
	} else if i.hooks.OnWrite == nil {
		errCode = 2012
	} else {
		for _, op := range ops {
			if err := i.hooks.OnWrite(nb.WriteRequest{
				App:    i.nodeName,
				Source: req.Node,
				Group:  op.group,
				Tag:    op.tag,
				Value:  op.value,
			}); err != nil && errCode == 0 {
				errCode = nb.WriteErrorCode(err)
			}
		}
	}
	resp, _ := json.Marshal(map[string]any{"uuid": req.UUID, "error": errCode})
	return resp
}

func (i *instance) handleReadReq(c paho.Client, cfg mqttConfig, respTopic string, payload []byte) {
	var req struct {
		UUID  string `json:"uuid"`
		Node  string `json:"node"`
		Group string `json:"group"`
	}
	if err := json.Unmarshal(payload, &req); err != nil || i.hooks.ReadLatest == nil {
		return
	}
	frame, ok := i.hooks.ReadLatest(req.Node, req.Group)
	tags := make([]map[string]any, 0)
	if ok {
		valKeys := make([]string, 0, len(frame.Values))
		for k := range frame.Values {
			valKeys = append(valKeys, k)
		}
		sort.Strings(valKeys)
		for _, k := range valKeys {
			tags = append(tags, map[string]any{"name": k, "value": frame.Values[k]})
		}
		errKeys := make([]string, 0, len(frame.Errors))
		for k := range frame.Errors {
			errKeys = append(errKeys, k)
		}
		sort.Strings(errKeys)
		for _, k := range errKeys {
			tags = append(tags, map[string]any{"name": k, "error": frame.Errors[k]})
		}
	}
	resp, _ := json.Marshal(map[string]any{
		"uuid": req.UUID,
		"tags": tags,
	})
	c.Publish(respTopic, cfg.QoS, false, resp)
}

func (i *instance) runStateReporter(ctx context.Context, cfg mqttConfig) {
	defer i.bgWg.Done()
	ticker := time.NewTicker(time.Duration(cfg.StateIntervalSec) * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			i.mu.RLock()
			c := i.client
			i.mu.RUnlock()
			if c == nil || !c.IsConnectionOpen() || i.hooks.ListSources == nil {
				continue
			}
			sources := i.hooks.ListSources()
			states := make([]map[string]any, 0, len(sources))
			for _, s := range sources {
				running := int(s.Running)
				if running == 0 {
					running = int(nb.RunningStateRunning)
				}
				states = append(states, map[string]any{
					"node":    s.Name,
					"link":    int(s.Link),
					"running": running,
				})
			}
			payload, _ := json.Marshal(map[string]any{
				"timestamp": time.Now().UnixMilli(),
				"states":    states,
			})
			c.Publish(cfg.StateTopic, cfg.QoS, false, payload)
		}
	}
}

func (i *instance) runCacheSyncer(ctx context.Context, cfg mqttConfig, q nb.OfflineQueue) {
	defer i.bgWg.Done()
	nb.RunCacheSyncLoop(
		ctx,
		q,
		time.Duration(cfg.CacheSyncMs)*time.Millisecond,
		func() bool {
			i.mu.RLock()
			c := i.client
			i.mu.RUnlock()
			return c != nil && c.IsConnectionOpen()
		},
		func(_ context.Context, item nb.CacheItem) error {
			i.mu.RLock()
			c := i.client
			i.mu.RUnlock()
			if c == nil || !c.IsConnectionOpen() {
				return errors.New("mqtt client is not connected")
			}
			tok := c.Publish(item.Target, item.QoS, false, item.Payload)
			if !tok.WaitTimeout(5 * time.Second) {
				return errors.New("mqtt publish timeout")
			}
			return tok.Error()
		},
		func(item nb.CacheItem) {
			if i.hooks.OnSendBytes != nil {
				i.hooks.OnSendBytes(int64(len(item.Payload)))
			}
			if i.hooks.OnSentMessage != nil {
				i.hooks.OnSentMessage(item.Target+" (replayed)", item.Payload, nil)
			}
		},
	)
}

func (i *instance) enqueueOffline(ctx context.Context, q nb.OfflineQueue, topic string, qos byte, payload []byte) error {
	evicted, err := q.Enqueue(ctx, nb.CacheItem{
		Target:    topic,
		QoS:       qos,
		Payload:   payload,
		CreatedAt: time.Now().UnixMilli(),
	})
	if evicted > 0 {
		i.cacheDropped.Add(int64(evicted))
	}
	if err != nil {
		if i.hooks.OnSentMessage != nil {
			i.hooks.OnSentMessage(topic, payload, err)
		}
		return err
	}
	if i.hooks.OnSentMessage != nil {
		i.hooks.OnSentMessage(topic+" (cached)", payload, nil)
	}
	return nil
}

func (i *instance) Publish(ctx context.Context, frame nb.DataFrame, sub nb.Subscription) error {
	i.mu.RLock()
	client := i.client
	cfg := i.cfg
	i.mu.RUnlock()

	topic := cfg.FixedUploadTopic
	if topic == "" {
		topic = fmt.Sprintf("/neuron/%s", i.nodeName)
		if sub.Params != nil && strings.TrimSpace(sub.Params.Topic) != "" {
			topic = strings.TrimSpace(sub.Params.Topic)
		}
	}

	var (
		payload []byte
		err     error
	)
	if cfg.Format == nb.UploadFormatCustom && len(cfg.CustomNodes) > 0 {
		payload, err = nb.EncodeCustomSchema(cfg.CustomNodes, cfg.UploadErr, frame, sub)
	} else {
		payload, err = nb.FormatPayload(cfg.Format, cfg.CustomSchema, cfg.UploadErr, frame, sub)
	}
	if err != nil {
		if errors.Is(err, nb.ErrSkipPublish) {
			return nil
		}
		if i.hooks.OnSentMessage != nil {
			i.hooks.OnSentMessage(topic, nil, err)
		}
		return err
	}

	q := i.getCacheQueue()
	// Strict FIFO: if offline OR cached backlog is still draining, append to tail so live data never cuts ahead of older cached messages.
	if cfg.OfflineCache && q != nil && (client == nil || !client.IsConnectionOpen() || q.Len() > 0) {
		return i.enqueueOffline(ctx, q, topic, cfg.QoS, payload)
	}

	if client == nil || !client.IsConnectionOpen() {
		sendErr := errors.New("mqtt client is not connected")
		if i.hooks.OnSentMessage != nil {
			i.hooks.OnSentMessage(topic, payload, sendErr)
		}
		return sendErr
	}

	tok := client.Publish(topic, cfg.QoS, false, payload)
	if !tok.WaitTimeout(5 * time.Second) {
		if cfg.OfflineCache && q != nil {
			return i.enqueueOffline(ctx, q, topic, cfg.QoS, payload)
		}
		sendErr := errors.New("mqtt publish timeout")
		if i.hooks.OnSentMessage != nil {
			i.hooks.OnSentMessage(topic, payload, sendErr)
		}
		return sendErr
	}
	if err := tok.Error(); err != nil {
		if cfg.OfflineCache && q != nil {
			return i.enqueueOffline(ctx, q, topic, cfg.QoS, payload)
		}
		if i.hooks.OnSentMessage != nil {
			i.hooks.OnSentMessage(topic, payload, err)
		}
		return err
	}
	if i.hooks.OnSendBytes != nil {
		i.hooks.OnSendBytes(int64(len(payload)))
	}
	if i.hooks.OnSentMessage != nil {
		i.hooks.OnSentMessage(topic, payload, nil)
	}
	return nil
}

func (i *instance) LinkState() nb.LinkState {
	i.mu.RLock()
	client := i.client
	i.mu.RUnlock()
	if client != nil && client.IsConnectionOpen() {
		return nb.LinkStateConnected
	}
	if i.linked.Load() {
		return nb.LinkStateConnected
	}
	return nb.LinkStateDisconnected
}

func (i *instance) ExtraMetrics() []nb.MetricItem {
	i.mu.RLock()
	cfg := i.cfg
	i.mu.RUnlock()
	q := i.getCacheQueue()
	cachedNum := 0
	var cachedBytes int64
	if q != nil {
		cachedNum = q.Len()
		cachedBytes = q.Bytes()
	}

	if cfg.Host == "" {
		return nil
	}
	return []nb.MetricItem{
		{Key: "cached_msgs_num", Label: "cached_msgs_num", Value: cachedNum},
		{Key: "cached_bytes", Label: "cached_bytes", Value: cachedBytes},
		{Key: "cache_dropped_total", Label: "cache_dropped_total", Value: i.cacheDropped.Load()},
		{Key: "broker", Label: "broker", Value: fmt.Sprintf("%s:%d", cfg.Host, cfg.Port)},
		{Key: "client_id", Label: "client_id", Value: cfg.ClientID},
	}
}

func decodePEM(raw string) ([]byte, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, nil
	}
	if strings.Contains(trimmed, "-----BEGIN") {
		return []byte(trimmed), nil
	}
	return base64.StdEncoding.DecodeString(trimmed)
}

func buildTLSConfig(caRaw, certRaw, keyRaw string) (*tls.Config, error) {
	tlsCfg := &tls.Config{MinVersion: tls.VersionTLS12}
	if caRaw != "" {
		caBytes, err := decodePEM(caRaw)
		if err != nil {
			return nil, fmt.Errorf("decode CA: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(caBytes) {
			return nil, errors.New("failed to parse CA certificate PEM")
		}
		tlsCfg.RootCAs = pool
	}
	if certRaw != "" && keyRaw != "" {
		certBytes, err := decodePEM(certRaw)
		if err != nil {
			return nil, fmt.Errorf("decode client cert: %w", err)
		}
		keyBytes, err := decodePEM(keyRaw)
		if err != nil {
			return nil, fmt.Errorf("decode client key: %w", err)
		}
		cert, err := tls.X509KeyPair(certBytes, keyBytes)
		if err != nil {
			return nil, fmt.Errorf("load client keypair: %w", err)
		}
		tlsCfg.Certificates = []tls.Certificate{cert}
	}
	return tlsCfg, nil
}
