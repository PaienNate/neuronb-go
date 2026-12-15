package monitor

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	_ "embed"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	paho "github.com/eclipse/paho.mqtt.golang"

	nb "github.com/PaienNate/neuronb-go"
)

//go:embed monitor.json
var schemaJSON []byte

var parsedSchema = nb.MustParseNeuronSchema(schemaJSON)

type plugin struct{}

// New returns Neuron's built-in singleton Monitor northbound plugin ("monitor").
func New() nb.Plugin { return &plugin{} }

func (p *plugin) Meta() nb.PluginMeta {
	return nb.PluginMeta{
		Name:             "Monitor",
		SchemaName:       "monitor",
		Description:      "Built-in singleton monitor plugin reporting heartbeat and node states over MQTT.",
		DescriptionZh:    "内置单例监控插件，通过 MQTT 上报心跳与节点状态事件",
		Kind:             nb.PluginKindSystem,
		Single:           true,
		SingleName:       "monitor",
		SupportsTopic:    false,
		SupportsBatchSub: false,
	}
}

func (p *plugin) Schema() []nb.SchemaField { return parsedSchema }

func (p *plugin) NewInstance(nodeName string, hooks nb.RuntimeHooks) nb.PluginInstance {
	return &instance{nodeName: nodeName, hooks: hooks}
}

type config struct {
	ClientID          string
	EventTopicPrefix  string
	HeartbeatInterval int
	HeartbeatTopic    string
	Host              string
	Port              int
	Username          string
	Password          string
	SSL               bool
	CA                string
	Cert              string
	Key               string
}

type instance struct {
	nodeName string
	hooks    nb.RuntimeHooks

	mu       sync.RWMutex
	cfg      config
	client   paho.Client
	linked   atomic.Bool
	bgCancel context.CancelFunc
	bgWg     sync.WaitGroup
}

func (i *instance) ApplyConfig(params map[string]any) error {
	host := strings.TrimSpace(nb.ConfigString(params, "host", ""))
	port := nb.ConfigInt(params, "port", 1883)
	clientID := strings.TrimSpace(nb.ConfigString(params, "client-id", "neuron_monitor"))
	if host == "" {
		return errors.New("host is required")
	}
	if port < 1 || port > 65535 {
		return fmt.Errorf("invalid port: %d", port)
	}
	hbInterval := nb.ConfigInt(params, "heartbeat-interval", 0)
	if hbInterval < 0 {
		return errors.New("heartbeat-interval must be >= 0")
	}
	cfg := config{
		ClientID:          clientID,
		EventTopicPrefix:  nb.ConfigString(params, "event-topic-prefix", "/neuron/monitor"),
		HeartbeatInterval: hbInterval,
		HeartbeatTopic:    nb.ConfigString(params, "heartbeat-topic", "/neuron/heartbeat"),
		Host:              host,
		Port:              port,
		Username:          nb.ConfigString(params, "username", ""),
		Password:          nb.ConfigString(params, "password", ""),
		SSL:               nb.ConfigBool(params, "ssl", false),
		CA:                nb.ConfigString(params, "ca", ""),
		Cert:              nb.ConfigString(params, "cert", ""),
		Key:               nb.ConfigString(params, "key", ""),
	}
	if cfg.SSL && cfg.CA == "" {
		return errors.New("CA certificate is required when SSL is enabled")
	}
	i.mu.Lock()
	i.cfg = cfg
	i.mu.Unlock()
	return nil
}

func (i *instance) Start(ctx context.Context) error {
	i.mu.RLock()
	cfg := i.cfg
	i.mu.RUnlock()

	scheme := "tcp"
	if cfg.SSL {
		scheme = "ssl"
	}
	opts := paho.NewClientOptions().
		AddBroker(fmt.Sprintf("%s://%s:%d", scheme, cfg.Host, cfg.Port)).
		SetClientID(cfg.ClientID).
		SetAutoReconnect(true).
		SetConnectRetry(true).
		SetConnectRetryInterval(3 * time.Second).
		SetOnConnectHandler(func(_ paho.Client) {
			i.linked.Store(true)
			if i.hooks.OnLinkChange != nil {
				i.hooks.OnLinkChange(nb.LinkStateConnected)
			}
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
		tlsCfg, err := buildTLS(cfg.CA, cfg.Cert, cfg.Key)
		if err != nil {
			return err
		}
		opts.SetTLSConfig(tlsCfg)
	}

	c := paho.NewClient(opts)
	bgCtx, bgCancel := context.WithCancel(ctx)
	i.mu.Lock()
	i.client = c
	i.bgCancel = bgCancel
	i.mu.Unlock()

	tok := c.Connect()
	go func() {
		if tok.WaitTimeout(3*time.Second) && tok.Error() == nil {
			i.linked.Store(true)
			if i.hooks.OnLinkChange != nil {
				i.hooks.OnLinkChange(nb.LinkStateConnected)
			}
		}
	}()

	if cfg.HeartbeatInterval > 0 && cfg.HeartbeatTopic != "" {
		i.bgWg.Add(1)
		go i.runHeartbeat(bgCtx, cfg)
	}
	return nil
}

func (i *instance) buildHeartbeatPayload() []byte {
	states := make([]map[string]any, 0)
	if i.hooks.ListSources != nil {
		for _, s := range i.hooks.ListSources() {
			link, running := s.Link, s.Running
			if i.hooks.GetSourceState != nil {
				link, running = i.hooks.GetSourceState(s.Name)
			}
			states = append(states, map[string]any{
				"node":    s.Name,
				"running": int(running),
				"link":    int(link),
			})
		}
	}
	if i.hooks.ListNodeStates != nil {
		for _, ns := range i.hooks.ListNodeStates() {
			states = append(states, map[string]any{
				"node":    ns.Node,
				"running": int(ns.Running),
				"link":    int(ns.Link),
			})
		}
	}
	payload, _ := json.Marshal(map[string]any{
		"timestamp": time.Now().UnixMilli(),
		"states":    states,
	})
	return payload
}

func (i *instance) runHeartbeat(ctx context.Context, cfg config) {
	defer i.bgWg.Done()
	ticker := time.NewTicker(time.Duration(cfg.HeartbeatInterval) * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			i.mu.RLock()
			c := i.client
			i.mu.RUnlock()
			if c == nil || !c.IsConnectionOpen() {
				continue
			}
			payload := i.buildHeartbeatPayload()
			tok := c.Publish(cfg.HeartbeatTopic, 0, false, payload)
			var pubErr error
			if !tok.WaitTimeout(3 * time.Second) {
				pubErr = errors.New("heartbeat publish timeout")
			} else {
				pubErr = tok.Error()
			}
			if pubErr == nil && i.hooks.OnSendBytes != nil {
				i.hooks.OnSendBytes(int64(len(payload)))
			}
			if i.hooks.OnSentMessage != nil {
				i.hooks.OnSentMessage(cfg.HeartbeatTopic, payload, pubErr)
			}
		}
	}
}

// OnAuditEvent implements nb.AuditEventObserver, publishing control-plane config changes
// to {event-topic-prefix}{suffix} matching EMQX Neuron's Monitor plugin.
func (i *instance) OnAuditEvent(ev nb.AuditEvent) {
	i.mu.RLock()
	c := i.client
	prefix := strings.TrimRight(strings.TrimSpace(i.cfg.EventTopicPrefix), "/")
	i.mu.RUnlock()
	if prefix == "" || ev.Suffix == "" {
		return
	}
	topic := prefix + ev.Suffix
	payload, err := json.Marshal(ev.Payload)
	if err != nil {
		return
	}
	if c == nil || !c.IsConnectionOpen() {
		return
	}
	tok := c.Publish(topic, 0, false, payload)
	go func() {
		var pubErr error
		if !tok.WaitTimeout(3 * time.Second) {
			pubErr = errors.New("audit event publish timeout")
		} else {
			pubErr = tok.Error()
		}
		if pubErr == nil && i.hooks.OnSendBytes != nil {
			i.hooks.OnSendBytes(int64(len(payload)))
		}
		if i.hooks.OnSentMessage != nil {
			i.hooks.OnSentMessage(topic, payload, pubErr)
		}
	}()
}

func (i *instance) Stop() error {
	i.mu.Lock()
	c := i.client
	cancel := i.bgCancel
	i.client = nil
	i.bgCancel = nil
	i.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	i.bgWg.Wait()
	i.linked.Store(false)
	if c != nil {
		c.Disconnect(250)
	}
	return nil
}

func (i *instance) Publish(_ context.Context, _ nb.DataFrame, _ nb.Subscription) error {
	return nil
}

func (i *instance) LinkState() nb.LinkState {
	i.mu.RLock()
	c := i.client
	i.mu.RUnlock()
	if c != nil && c.IsConnectionOpen() {
		return nb.LinkStateConnected
	}
	if i.linked.Load() {
		return nb.LinkStateConnected
	}
	return nb.LinkStateDisconnected
}

func (i *instance) ExtraMetrics() []nb.MetricItem { return nil }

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
			return nil, errors.New("invalid CA PEM")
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
