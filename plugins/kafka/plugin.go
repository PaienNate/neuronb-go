package kafka

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	_ "embed"
	"encoding/base64"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	kafkago "github.com/segmentio/kafka-go"
	"github.com/segmentio/kafka-go/sasl"
	"github.com/segmentio/kafka-go/sasl/plain"
	"github.com/segmentio/kafka-go/sasl/scram"

	nb "github.com/PaienNate/neuronb-go"
)

//go:embed kafka.json
var schemaJSON []byte

var parsedSchema = nb.MustParseNeuronSchema(schemaJSON)

type plugin struct{}

// New returns the built-in 1:1 Neuron-compatible pure-Go Kafka northbound plugin.
func New() nb.Plugin {
	return &plugin{}
}

func (p *plugin) Meta() nb.PluginMeta {
	return nb.PluginMeta{
		Name:             "Kafka",
		SchemaName:       "kafka",
		Description:      "Northbound Kafka plugin based on pure-Go kafka-go.",
		DescriptionZh:    "基于纯 Go kafka-go 的北向应用 Kafka 插件",
		Kind:             nb.PluginKindSystem,
		SupportsTopic:    true,
		SupportsBatchSub: true,
	}
}

func (p *plugin) Schema() []nb.SchemaField {
	return parsedSchema
}

func (p *plugin) NewInstance(nodeName string, hooks nb.RuntimeHooks) nb.PluginInstance {
	return &instance{
		nodeName: nodeName,
		hooks:    hooks,
	}
}

type kafkaConfig struct {
	Brokers          []string
	DefaultTopic     string
	Format           int
	UploadErr        bool
	Compression      int
	BatchMaxMessages int
	LingerMs         int
	TimeoutMs        int
	Acks             int
	ClientID         string
	SecurityProtocol int // 0=PLAINTEXT, 1=SASL_PLAINTEXT, 2=SSL, 3=SASL_SSL
	SASLMechanism    int // 0=PLAIN, 1=SCRAM-SHA-256, 2=SCRAM-SHA-512
	SASLUsername     string
	SASLPassword     string
	SSLCA            string
	SSLCert          string
	SSLKey           string
	OfflineCache     bool
	CacheMemMB       int
	CacheDiskMB      int
	CacheSyncMs      int
}

type instance struct {
	nodeName string
	hooks    nb.RuntimeHooks

	mu           sync.RWMutex
	cfg          kafkaConfig
	writer       *kafkago.Writer
	linked       atomic.Bool
	bgCancel     context.CancelFunc
	bgWg         sync.WaitGroup
	cacheMu      sync.Mutex
	cacheQueue   nb.OfflineQueue
	cacheDropped atomic.Int64
}

func (i *instance) ApplyConfig(params map[string]any) error {
	brokerStr := strings.TrimSpace(nb.ConfigString(params, "broker", ""))
	topic := strings.TrimSpace(nb.ConfigString(params, "topic", "neuron-data"))
	if brokerStr == "" {
		return errors.New("broker is required")
	}
	var brokers []string
	for _, part := range strings.Split(brokerStr, ",") {
		if b := strings.TrimSpace(part); b != "" {
			brokers = append(brokers, b)
		}
	}
	if len(brokers) == 0 {
		return errors.New("at least one broker address is required")
	}
	if topic == "" {
		return errors.New("topic is required")
	}

	cfg := kafkaConfig{
		Brokers:          brokers,
		DefaultTopic:     topic,
		Format:           nb.ConfigInt(params, "format", nb.UploadFormatValues),
		UploadErr:        nb.ConfigBool(params, "upload_err", true),
		Compression:      nb.ConfigInt(params, "compression", 0),
		BatchMaxMessages: nb.ConfigInt(params, "batch-max-messages", 100),
		LingerMs:         nb.ConfigInt(params, "linger-ms", 5),
		TimeoutMs:        nb.ConfigInt(params, "message-timeout-ms", 5000),
		Acks:             nb.ConfigInt(params, "acks", -1),
		ClientID:         nb.ConfigString(params, "client-id", ""),
		SecurityProtocol: nb.ConfigInt(params, "security-protocol", 0),
		SASLMechanism:    nb.ConfigInt(params, "sasl-mechanism", 0),
		SASLUsername:     nb.ConfigString(params, "sasl-username", ""),
		SASLPassword:     nb.ConfigString(params, "sasl-password", ""),
		SSLCA:            nb.ConfigString(params, "ssl-ca", ""),
		SSLCert:          nb.ConfigString(params, "ssl-cert", ""),
		SSLKey:           nb.ConfigString(params, "ssl-key", ""),
		OfflineCache:     nb.ConfigBool(params, "offline-cache", false),
		CacheMemMB:       max(1, nb.ConfigInt(params, "cache-mem-size", 8)),
		CacheDiskMB:      max(1, nb.ConfigInt(params, "cache-disk-size", 64)),
		CacheSyncMs:      max(10, nb.ConfigInt(params, "cache-sync-interval", 100)),
	}
	if cfg.OfflineCache && cfg.CacheMemMB > cfg.CacheDiskMB {
		return fmt.Errorf("cache-mem-size (%d MB) must not exceed cache-disk-size (%d MB)", cfg.CacheMemMB, cfg.CacheDiskMB)
	}

	if _, _, err := buildSecurity(cfg); err != nil {
		return err
	}

	i.mu.Lock()
	i.cfg = cfg
	i.mu.Unlock()
	return nil
}

func buildSecurity(cfg kafkaConfig) (sasl.Mechanism, *tls.Config, error) {
	var mech sasl.Mechanism
	var tlsCfg *tls.Config

	useSASL := cfg.SecurityProtocol == 1 || cfg.SecurityProtocol == 3
	useTLS := cfg.SecurityProtocol == 2 || cfg.SecurityProtocol == 3

	if useSASL {
		switch cfg.SASLMechanism {
		case 0: // PLAIN
			mech = plain.Mechanism{
				Username: cfg.SASLUsername,
				Password: cfg.SASLPassword,
			}
		case 1: // SCRAM-SHA-256
			m, err := scram.Mechanism(scram.SHA256, cfg.SASLUsername, cfg.SASLPassword)
			if err != nil {
				return nil, nil, fmt.Errorf("init SCRAM-SHA-256: %w", err)
			}
			mech = m
		case 2: // SCRAM-SHA-512
			m, err := scram.Mechanism(scram.SHA512, cfg.SASLUsername, cfg.SASLPassword)
			if err != nil {
				return nil, nil, fmt.Errorf("init SCRAM-SHA-512: %w", err)
			}
			mech = m
		}
	}

	if useTLS {
		t, err := buildTLS(cfg.SSLCA, cfg.SSLCert, cfg.SSLKey)
		if err != nil {
			return nil, nil, fmt.Errorf("invalid Kafka TLS config: %w", err)
		}
		tlsCfg = t
	}
	return mech, tlsCfg, nil
}

func buildTLS(caRaw, certRaw, keyRaw string) (*tls.Config, error) {
	decode := func(s string) ([]byte, error) {
		s = strings.TrimSpace(s)
		if strings.Contains(s, "-----BEGIN") {
			return []byte(s), nil
		}
		return base64.StdEncoding.DecodeString(s)
	}
	tlsCfg := &tls.Config{MinVersion: tls.VersionTLS12}
	if caRaw != "" {
		b, err := decode(caRaw)
		if err != nil {
			return nil, err
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(b) {
			return nil, errors.New("failed to parse CA PEM")
		}
		tlsCfg.RootCAs = pool
	}
	if certRaw != "" && keyRaw != "" {
		cb, err := decode(certRaw)
		if err != nil {
			return nil, err
		}
		kb, err := decode(keyRaw)
		if err != nil {
			return nil, err
		}
		pair, err := tls.X509KeyPair(cb, kb)
		if err != nil {
			return nil, err
		}
		tlsCfg.Certificates = []tls.Certificate{pair}
	}
	return tlsCfg, nil
}

func (i *instance) Start(ctx context.Context) error {
	i.mu.Lock()
	cfg := i.cfg
	i.mu.Unlock()

	mech, tlsCfg, err := buildSecurity(cfg)
	if err != nil {
		return err
	}

	var comp kafkago.Compression
	switch cfg.Compression {
	case 1:
		comp = kafkago.Gzip
	case 2:
		comp = kafkago.Snappy
	case 3:
		comp = kafkago.Lz4
	case 4:
		comp = kafkago.Zstd
	}

	requiredAcks := kafkago.RequireAll
	switch cfg.Acks {
	case 0:
		requiredAcks = kafkago.RequireNone
	case 1:
		requiredAcks = kafkago.RequireOne
	}

	transport := &kafkago.Transport{
		ClientID: cfg.ClientID,
		SASL:     mech,
		TLS:      tlsCfg,
	}

	w := &kafkago.Writer{
		Addr:                   kafkago.TCP(cfg.Brokers...),
		Balancer:               &kafkago.LeastBytes{},
		BatchSize:              max(1, cfg.BatchMaxMessages),
		BatchTimeout:           time.Duration(max(1, cfg.LingerMs)) * time.Millisecond,
		WriteTimeout:           time.Duration(max(1000, cfg.TimeoutMs)) * time.Millisecond,
		RequiredAcks:           requiredAcks,
		Compression:            comp,
		Transport:              transport,
		AllowAutoTopicCreation: true,
	}

	bgCtx, bgCancel := context.WithCancel(ctx)
	i.mu.Lock()
	i.writer = w
	i.bgCancel = bgCancel
	i.mu.Unlock()

	if cfg.OfflineCache {
		q, err := i.openCacheQueue(cfg)
		if err != nil {
			bgCancel()
			_ = w.Close()
			return err
		}
		i.bgWg.Add(1)
		go i.runCacheSyncer(bgCtx, cfg, q)
	}

	go func() {
		dialCtx, cancel := context.WithTimeout(bgCtx, 3*time.Second)
		defer cancel()
		dialer := &kafkago.Dialer{
			Timeout:       3 * time.Second,
			ClientID:      cfg.ClientID,
			SASLMechanism: mech,
			TLS:           tlsCfg,
		}
		conn, err := dialer.DialContext(dialCtx, "tcp", cfg.Brokers[0])
		if err == nil {
			_ = conn.Close()
			i.linked.Store(true)
			if i.hooks.OnLinkChange != nil {
				i.hooks.OnLinkChange(nb.LinkStateConnected)
			}
		} else {
			i.linked.Store(false)
		}
	}()
	return nil
}

func (i *instance) openCacheQueue(cfg kafkaConfig) (nb.OfflineQueue, error) {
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

func (i *instance) runCacheSyncer(ctx context.Context, cfg kafkaConfig, q nb.OfflineQueue) {
	defer i.bgWg.Done()
	nb.RunCacheSyncLoop(
		ctx,
		q,
		time.Duration(cfg.CacheSyncMs)*time.Millisecond,
		func() bool {
			i.mu.RLock()
			w := i.writer
			i.mu.RUnlock()
			return w != nil
		},
		func(ctx context.Context, item nb.CacheItem) error {
			i.mu.RLock()
			w := i.writer
			i.mu.RUnlock()
			if w == nil {
				return errors.New("kafka writer is not running")
			}
			keyStr, _ := item.Meta["key"].(string)
			pubCtx, cancel := context.WithTimeout(ctx, time.Duration(max(1000, cfg.TimeoutMs))*time.Millisecond)
			defer cancel()
			err := w.WriteMessages(pubCtx, kafkago.Message{
				Topic: item.Target,
				Key:   []byte(keyStr),
				Value: item.Payload,
				Time:  time.UnixMilli(item.CreatedAt),
			})
			if err != nil {
				if i.linked.Swap(false) && i.hooks.OnLinkChange != nil {
					i.hooks.OnLinkChange(nb.LinkStateDisconnected)
				}
				return err
			}
			if !i.linked.Swap(true) && i.hooks.OnLinkChange != nil {
				i.hooks.OnLinkChange(nb.LinkStateConnected)
			}
			return nil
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

func (i *instance) enqueueOffline(ctx context.Context, q nb.OfflineQueue, topic, key string, ts time.Time, payload []byte) error {
	evicted, err := q.Enqueue(ctx, nb.CacheItem{
		Target:    topic,
		Payload:   payload,
		Meta:      map[string]any{"key": key},
		CreatedAt: ts.UnixMilli(),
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

func (i *instance) Stop() error {
	i.mu.Lock()
	w := i.writer
	cancel := i.bgCancel
	i.writer = nil
	i.bgCancel = nil
	i.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	i.bgWg.Wait()

	i.linked.Store(false)
	i.cacheMu.Lock()
	q := i.cacheQueue
	i.cacheQueue = nil
	i.cacheMu.Unlock()
	if q != nil {
		_ = q.Close()
	}
	if w != nil {
		return w.Close()
	}
	return nil
}

func (i *instance) Publish(ctx context.Context, frame nb.DataFrame, sub nb.Subscription) error {
	i.mu.RLock()
	w := i.writer
	cfg := i.cfg
	i.mu.RUnlock()

	if w == nil {
		return errors.New("kafka writer is not running")
	}

	topic := cfg.DefaultTopic
	if sub.Params != nil && strings.TrimSpace(sub.Params.Topic) != "" {
		topic = strings.TrimSpace(sub.Params.Topic)
	}

	payload, err := nb.FormatPayload(cfg.Format, "", cfg.UploadErr, frame, sub)
	if err != nil {
		if errors.Is(err, nb.ErrSkipPublish) {
			return nil
		}
		return err
	}

	msgKey := fmt.Sprintf("%s/%s", frame.Source, frame.Group)
	q := i.getCacheQueue()
	if cfg.OfflineCache && q != nil && q.Len() > 0 {
		return i.enqueueOffline(ctx, q, topic, msgKey, frame.Timestamp, payload)
	}

	err = w.WriteMessages(ctx, kafkago.Message{
		Topic: topic,
		Key:   []byte(msgKey),
		Value: payload,
		Time:  frame.Timestamp,
	})
	if err != nil {
		if i.linked.Swap(false) {
			if i.hooks.OnDisconnect != nil {
				i.hooks.OnDisconnect()
			}
			if i.hooks.OnLinkChange != nil {
				i.hooks.OnLinkChange(nb.LinkStateDisconnected)
			}
		}
		if cfg.OfflineCache && q != nil {
			return i.enqueueOffline(ctx, q, topic, msgKey, frame.Timestamp, payload)
		}
		if i.hooks.OnSentMessage != nil {
			i.hooks.OnSentMessage(topic, payload, err)
		}
		return err
	}
	if !i.linked.Swap(true) && i.hooks.OnLinkChange != nil {
		i.hooks.OnLinkChange(nb.LinkStateConnected)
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
	if i.linked.Load() {
		return nb.LinkStateConnected
	}
	return nb.LinkStateDisconnected
}

func (i *instance) ExtraMetrics() []nb.MetricItem {
	i.mu.RLock()
	cfg := i.cfg
	i.mu.RUnlock()
	if len(cfg.Brokers) == 0 {
		return nil
	}
	q := i.getCacheQueue()
	cachedNum := 0
	var cachedBytes int64
	if q != nil {
		cachedNum = q.Len()
		cachedBytes = q.Bytes()
	}
	return []nb.MetricItem{
		{Key: "cached_msgs_num", Label: "cached_msgs_num", Value: cachedNum},
		{Key: "cached_bytes", Label: "cached_bytes", Value: cachedBytes},
		{Key: "cache_dropped_total", Label: "cache_dropped_total", Value: i.cacheDropped.Load()},
		{Key: "brokers", Label: "brokers", Value: strings.Join(cfg.Brokers, ",")},
		{Key: "default_topic", Label: "default_topic", Value: cfg.DefaultTopic},
	}
}
