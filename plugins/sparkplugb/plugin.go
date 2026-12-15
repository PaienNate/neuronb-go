package sparkplugb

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

	"github.com/otfabric/go-sparkplugb/edge"
	spbmqtt "github.com/otfabric/go-sparkplugb/mqtt"
	"github.com/otfabric/go-sparkplugb/payload"
	pb "github.com/otfabric/go-sparkplugb/proto"
	"google.golang.org/protobuf/proto"

	nb "github.com/PaienNate/neuronb-go"
)

//go:embed sparkplugb.json
var schemaJSON []byte

var parsedSchema = nb.MustParseNeuronSchema(schemaJSON)

// TransportFactory allows tests to inject a mock MQTT transport without a live broker.
type TransportFactory func(tlsCfg *tls.Config) spbmqtt.Transport

type plugin struct {
	transportFactory TransportFactory
}

// New returns the pure-Go Sparkplug B 3.0.0 northbound plugin powered by otfabric/go-sparkplugb.
func New() nb.Plugin {
	return &plugin{}
}

// NewWithTransportFactory creates a Sparkplug B plugin with a custom MQTT transport factory (for testing).
func NewWithTransportFactory(factory TransportFactory) nb.Plugin {
	return &plugin{transportFactory: factory}
}

func (p *plugin) Meta() nb.PluginMeta {
	return nb.PluginMeta{
		Name:             "Sparkplug B",
		SchemaName:       "sparkplugb",
		Description:      "Northbound Sparkplug B 3.0.0 Edge Node plugin for UNS / SCADA integration.",
		DescriptionZh:    "基于纯 Go go-sparkplugb 的北向 Sparkplug B 3.0.0 统一命名空间插件",
		Kind:             nb.PluginKindSystem,
		SupportsTopic:    false,
		SupportsBatchSub: true,
	}
}

func (p *plugin) Schema() []nb.SchemaField {
	return parsedSchema
}

func (p *plugin) NewInstance(nodeName string, hooks nb.RuntimeHooks) nb.PluginInstance {
	return &instance{
		nodeName:         nodeName,
		hooks:            hooks,
		transportFactory: p.transportFactory,
		devices:          make(map[string]*deviceState),
		devToSource:      make(map[string]string),
		aliasToKey:       make(map[uint64]metricLoc),
	}
}

type spbConfig struct {
	ClientID      string
	GroupID       string
	NodeID        string
	PrimaryHostID string
	EnableAlias   bool
	GroupPath     bool
	OfflineCache  bool
	CacheMemMB    int
	CacheDiskMB   int
	CacheSyncMs   int
	Host          string
	Port          int
	Username      string
	Password      string
	SSL           bool
	CA            string
	Cert          string
	Key           string
}

type metricSpec struct {
	Name      string
	Group     string
	Tag       string
	DataType  pb.DataType
	Alias     uint64
	LastValue any
	LastTS    uint64
	Quality   int32
}

type metricLoc struct {
	DeviceID string
	Source   string
	Group    string
	Tag      string
	Name     string
}

type deviceState struct {
	DeviceID string
	Source   string
	Birthed  bool
	Metrics  map[string]*metricSpec // keyed by metric name
}

type instance struct {
	nodeName         string
	hooks            nb.RuntimeHooks
	transportFactory TransportFactory

	mu          sync.RWMutex
	cfg         spbConfig
	node        *edge.Node
	cancel      context.CancelFunc
	wg          sync.WaitGroup
	reconnectCh chan struct{}
	nbirthSent  atomic.Bool
	linked      atomic.Bool

	devMu       sync.Mutex
	nextAlias   uint64
	devices     map[string]*deviceState
	devToSource map[string]string
	aliasToKey  map[uint64]metricLoc

	cacheMu      sync.Mutex
	cacheQueue   nb.OfflineQueue
	cacheDropped atomic.Int64
}

func (i *instance) ApplyConfig(params map[string]any) error {
	groupID := strings.TrimSpace(nb.ConfigString(params, "group-id", ""))
	nodeID := strings.TrimSpace(nb.ConfigString(params, "node-id", ""))
	primaryHostID := strings.TrimSpace(nb.ConfigString(params, "primary-host-id", ""))
	host := strings.TrimSpace(nb.ConfigString(params, "host", ""))
	port := nb.ConfigInt(params, "port", 1883)
	clientID := strings.TrimSpace(nb.ConfigString(params, "client-id", ""))
	if clientID == "" {
		clientID = "neuron_" + i.nodeName
	}

	if err := validateSparkplugID("group-id", groupID, true); err != nil {
		return err
	}
	if err := validateSparkplugID("node-id", nodeID, true); err != nil {
		return err
	}
	if err := validateSparkplugID("primary-host-id", primaryHostID, false); err != nil {
		return err
	}
	if host == "" {
		return errors.New("host is required")
	}
	if port < 1 || port > 65535 {
		return fmt.Errorf("invalid port: %d", port)
	}

	username := nb.ConfigString(params, "username", "")
	password := nb.ConfigString(params, "password", "")
	if password != "" && username == "" {
		return errors.New("username is required when password is set")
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

	ssl := nb.ConfigBool(params, "ssl", false)
	ca := nb.ConfigString(params, "ca", "")
	cert := nb.ConfigString(params, "cert", "")
	key := nb.ConfigString(params, "key", "")
	if ssl && (ca != "" || cert != "") {
		if _, err := buildTLSConfig(ca, cert, key); err != nil {
			return fmt.Errorf("invalid TLS configuration: %w", err)
		}
	}

	cfg := spbConfig{
		ClientID:      clientID,
		GroupID:       groupID,
		NodeID:        nodeID,
		PrimaryHostID: primaryHostID,
		EnableAlias:   nb.ConfigBool(params, "enable-alias", false),
		GroupPath:     nb.ConfigBool(params, "group-path", true),
		OfflineCache:  offlineCache,
		CacheMemMB:    max(1, cacheMemMB),
		CacheDiskMB:   max(1, cacheDiskMB),
		CacheSyncMs:   cacheSyncMs,
		Host:          host,
		Port:          port,
		Username:      username,
		Password:      password,
		SSL:           ssl,
		CA:            ca,
		Cert:          cert,
		Key:           key,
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

	var tlsCfg *tls.Config
	if cfg.SSL {
		var err error
		tlsCfg, err = buildTLSConfig(cfg.CA, cfg.Cert, cfg.Key)
		if err != nil {
			return err
		}
	}

	var transport spbmqtt.Transport
	if i.transportFactory != nil {
		transport = i.transportFactory(tlsCfg)
	} else {
		pt := spbmqtt.NewPahoTransport()
		pt.ConnectTimeout = 5 * time.Second
		pt.PublishTimeout = 5 * time.Second
		if tlsCfg != nil {
			pt.TLSConfig = tlsCfg
		}
		transport = pt
	}

	scheme := "tcp"
	if cfg.SSL {
		scheme = "ssl"
	}
	brokerURL := fmt.Sprintf("%s://%s:%d", scheme, cfg.Host, cfg.Port)

	reconnectCh := make(chan struct{}, 1)
	triggerReconnect := func() {
		select {
		case reconnectCh <- struct{}{}:
		default:
		}
	}

	bgCtx, cancel := context.WithCancel(ctx)

	node, err := edge.New(transport, edge.Config{
		GroupID:       cfg.GroupID,
		EdgeNodeID:    cfg.NodeID,
		BrokerURL:     brokerURL,
		ClientID:      cfg.ClientID,
		PrimaryHostID: cfg.PrimaryHostID,
		Username:      cfg.Username,
		Password:      cfg.Password,
		OnState: func(oldState, newState edge.State) {
			switch newState {
			case edge.Online:
				i.linked.Store(true)
				if i.hooks.OnLinkChange != nil {
					i.hooks.OnLinkChange(nb.LinkStateConnected)
				}
			case edge.Disconnected, edge.Closed:
				i.nbirthSent.Store(false)
				wasLinked := i.linked.Swap(false)
				if wasLinked && i.hooks.OnDisconnect != nil {
					i.hooks.OnDisconnect()
				}
				if i.hooks.OnLinkChange != nil {
					i.hooks.OnLinkChange(nb.LinkStateDisconnected)
				}
				if newState == edge.Disconnected && oldState != edge.Disconnected {
					i.resetDeviceBirthFlags()
					triggerReconnect()
				}
			}
		},
		OnDeviceCmd: func(deviceID string, metrics []*pb.Payload_Metric) {
			i.handleDeviceCmd(deviceID, metrics)
		},
	})
	if err != nil {
		cancel()
		return err
	}

	i.mu.Lock()
	i.node = node
	i.cancel = cancel
	i.reconnectCh = reconnectCh
	i.mu.Unlock()

	i.wg.Add(1)
	go i.runSessionLoop(bgCtx, node, reconnectCh)

	if cfg.OfflineCache {
		q, err := i.openCacheQueue(cfg)
		if err != nil {
			cancel()
			return err
		}
		i.wg.Add(1)
		go i.runCacheSyncer(bgCtx, cfg, q)
	}
	return nil
}

func (i *instance) openCacheQueue(cfg spbConfig) (nb.OfflineQueue, error) {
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

func (i *instance) runSessionLoop(ctx context.Context, node *edge.Node, reconnectCh <-chan struct{}) {
	defer i.wg.Done()

	connectAndBirth := func() bool {
		connCtx, connCancel := context.WithTimeout(ctx, 6*time.Second)
		err := node.Connect(connCtx)
		connCancel()
		if err != nil {
			return false
		}
		if node.State() != edge.Online {
			// WaitingForPrimaryHost — OnState will advance once host comes online.
			return true
		}
		birthCtx, birthCancel := context.WithTimeout(ctx, 5*time.Second)
		err = node.PublishBirth(birthCtx, nil)
		birthCancel()
		if err != nil {
			return false
		}
		i.nbirthSent.Store(true)
		i.rebirthKnownDevices(ctx, node)
		return true
	}

	backoff := time.Second
	const maxBackoff = 30 * time.Second

	for !connectAndBirth() {
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
			backoff = min(backoff*2, maxBackoff)
		}
	}
	backoff = time.Second

	for {
		select {
		case <-ctx.Done():
			return
		case <-reconnectCh:
			for {
				if ctx.Err() != nil || node.State() == edge.Online || node.State() == edge.Closed {
					break
				}
				timer := time.NewTimer(backoff)
				select {
				case <-ctx.Done():
					timer.Stop()
					return
				case <-timer.C:
				}
				if ctx.Err() != nil || node.State() == edge.Closed {
					return
				}
				if connectAndBirth() {
					backoff = time.Second
					break
				}
				backoff = min(backoff*2, maxBackoff)
			}
		}
	}
}

func (i *instance) resetDeviceBirthFlags() {
	i.devMu.Lock()
	for _, dev := range i.devices {
		dev.Birthed = false
	}
	i.devMu.Unlock()
}

func (i *instance) rebirthKnownDevices(ctx context.Context, node *edge.Node) {
	i.mu.RLock()
	enableAlias := i.cfg.EnableAlias
	i.mu.RUnlock()

	i.devMu.Lock()
	type pendingBirth struct {
		devID   string
		metrics []*pb.Payload_Metric
	}
	var list []pendingBirth
	for _, dev := range i.devices {
		if len(dev.Metrics) == 0 {
			continue
		}
		metrics := buildFullBirthMetrics(dev, enableAlias)
		list = append(list, pendingBirth{devID: dev.DeviceID, metrics: metrics})
	}
	i.devMu.Unlock()

	for _, item := range list {
		pubCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		err := node.PublishDeviceBirth(pubCtx, item.devID, item.metrics)
		cancel()
		if err == nil {
			i.devMu.Lock()
			if dev, ok := i.devices[item.devID]; ok {
				dev.Birthed = true
			}
			i.devMu.Unlock()
		}
	}
}

func (i *instance) Stop() error {
	i.mu.Lock()
	cancel := i.cancel
	node := i.node
	i.cancel = nil
	i.node = nil
	i.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	if node != nil {
		closeCtx, closeCancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = node.Close(closeCtx)
		closeCancel()
	}
	i.wg.Wait()

	i.nbirthSent.Store(false)
	i.linked.Store(false)
	i.resetDeviceBirthFlags()

	i.cacheMu.Lock()
	q := i.cacheQueue
	i.cacheQueue = nil
	i.cacheMu.Unlock()
	if q != nil {
		_ = q.Close()
	}
	return nil
}

// OnSubscriptionsChanged implements nb.SubscriptionObserver.
// When all subscriptions for a previously birthed source are removed, a DDEATH is emitted.
func (i *instance) OnSubscriptionsChanged(subs []nb.Subscription) {
	activeSources := make(map[string]struct{}, len(subs))
	for _, s := range subs {
		activeSources[sanitizeDeviceID(s.Source)] = struct{}{}
	}

	var deadDevices []string
	i.devMu.Lock()
	for devID, dev := range i.devices {
		if _, ok := activeSources[devID]; !ok {
			if dev.Birthed {
				deadDevices = append(deadDevices, devID)
			}
			delete(i.devices, devID)
		}
	}
	i.devMu.Unlock()

	i.mu.RLock()
	node := i.node
	i.mu.RUnlock()
	if node == nil || node.State() != edge.Online || !i.nbirthSent.Load() {
		return
	}
	for _, devID := range deadDevices {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		_ = node.PublishDeviceDeath(ctx, devID)
		cancel()
	}
}

func (i *instance) Publish(ctx context.Context, frame nb.DataFrame, sub nb.Subscription) error {
	i.mu.RLock()
	cfg := i.cfg
	node := i.node
	i.mu.RUnlock()

	devID := sanitizeDeviceID(frame.Source)
	tsMs := uint64(frame.Timestamp.UnixMilli())

	// Combine normal values and static tags.
	merged := make(map[string]any, len(frame.Values))
	for k, v := range frame.Values {
		merged[k] = v
	}
	if sub.Params != nil {
		for k, v := range sub.Params.StaticTags {
			merged[k] = v
		}
	}
	if len(merged) == 0 && len(frame.Errors) == 0 {
		return nil
	}

	var (
		needBirth    bool
		birthMetrics []*pb.Payload_Metric
		deltaMetrics []*pb.Payload_Metric
	)

	i.devMu.Lock()
	dev, ok := i.devices[devID]
	if !ok {
		dev = &deviceState{
			DeviceID: devID,
			Source:   frame.Source,
			Metrics:  make(map[string]*metricSpec),
		}
		i.devices[devID] = dev
		i.devToSource[devID] = frame.Source
		needBirth = true
	}
	if !dev.Birthed {
		needBirth = true
	}

	keys := make([]string, 0, len(merged))
	for k := range merged {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	for _, tag := range keys {
		metricName := formatMetricName(cfg.GroupPath, frame.Group, tag)
		dt, normVal := toSparkplugValue(merged[tag])
		spec, exists := dev.Metrics[metricName]
		if !exists {
			i.nextAlias++
			spec = &metricSpec{
				Name:      metricName,
				Group:     frame.Group,
				Tag:       tag,
				DataType:  dt,
				Alias:     i.nextAlias,
				LastValue: normVal,
				LastTS:    tsMs,
				Quality:   payload.QualityGood,
			}
			dev.Metrics[metricName] = spec
			i.aliasToKey[spec.Alias] = metricLoc{
				DeviceID: devID,
				Source:   frame.Source,
				Group:    frame.Group,
				Tag:      tag,
				Name:     metricName,
			}
			needBirth = true
		} else {
			if spec.DataType != dt {
				spec.DataType = dt
				needBirth = true
			}
			spec.LastValue = normVal
			spec.LastTS = tsMs
			spec.Quality = payload.QualityGood
		}
		if m, err := buildDataMetric(spec, cfg.EnableAlias, false); err == nil {
			deltaMetrics = append(deltaMetrics, m)
		}
	}

	errKeys := make([]string, 0, len(frame.Errors))
	for k := range frame.Errors {
		errKeys = append(errKeys, k)
	}
	sort.Strings(errKeys)
	for _, tag := range errKeys {
		metricName := formatMetricName(cfg.GroupPath, frame.Group, tag)
		spec, exists := dev.Metrics[metricName]
		if !exists {
			i.nextAlias++
			spec = &metricSpec{
				Name:      metricName,
				Group:     frame.Group,
				Tag:       tag,
				DataType:  payload.Int32,
				Alias:     i.nextAlias,
				LastValue: int32(frame.Errors[tag]),
				LastTS:    tsMs,
				Quality:   payload.QualityBad,
			}
			dev.Metrics[metricName] = spec
			i.aliasToKey[spec.Alias] = metricLoc{
				DeviceID: devID,
				Source:   frame.Source,
				Group:    frame.Group,
				Tag:      tag,
				Name:     metricName,
			}
			needBirth = true
		} else {
			spec.LastTS = tsMs
			spec.Quality = payload.QualityBad
		}
		if m, err := buildDataMetric(spec, cfg.EnableAlias, false); err == nil {
			deltaMetrics = append(deltaMetrics, m)
		}
	}

	if needBirth {
		birthMetrics = buildFullBirthMetrics(dev, cfg.EnableAlias)
	}
	i.devMu.Unlock()

	targetTopic := fmt.Sprintf("spBv1.0/%s/DDATA/%s/%s", cfg.GroupID, cfg.NodeID, devID)
	if needBirth {
		targetTopic = fmt.Sprintf("spBv1.0/%s/DBIRTH/%s/%s", cfg.GroupID, cfg.NodeID, devID)
	}

	q := i.getCacheQueue()
	if node == nil || node.State() != edge.Online || !i.nbirthSent.Load() {
		if cfg.OfflineCache && q != nil && len(deltaMetrics) > 0 {
			if err := i.enqueueHistorical(ctx, q, devID, targetTopic, deltaMetrics); err != nil {
				return err
			}
			return nil
		}
		sendErr := errors.New("sparkplug b edge node is not online")
		if i.hooks.OnSentMessage != nil {
			i.hooks.OnSentMessage(targetTopic, nil, sendErr)
		}
		return sendErr
	}

	var (
		err    error
		approx int
	)
	if needBirth {
		err = node.PublishDeviceBirth(ctx, devID, birthMetrics)
		approx = len(birthMetrics) * 48
		if err == nil {
			i.devMu.Lock()
			if d, ok := i.devices[devID]; ok {
				d.Birthed = true
			}
			i.devMu.Unlock()
		}
	} else {
		err = node.PublishDeviceData(ctx, devID, deltaMetrics)
		approx = len(deltaMetrics) * 32
	}

	if err != nil {
		if cfg.OfflineCache && q != nil && len(deltaMetrics) > 0 {
			if cErr := i.enqueueHistorical(ctx, q, devID, targetTopic, deltaMetrics); cErr == nil {
				return nil
			}
		}
		if i.hooks.OnSentMessage != nil {
			i.hooks.OnSentMessage(targetTopic, nil, err)
		}
		return err
	}
	if i.hooks.OnSendBytes != nil {
		i.hooks.OnSendBytes(int64(approx))
	}
	if i.hooks.OnSentMessage != nil {
		summary := fmt.Sprintf(`{"device":%q,"metrics":%d,"birth":%v}`, devID, len(deltaMetrics), needBirth)
		i.hooks.OnSentMessage(targetTopic, []byte(summary), nil)
	}
	return nil
}

func (i *instance) handleDeviceCmd(deviceID string, metrics []*pb.Payload_Metric) {
	if i.hooks.OnWrite == nil {
		return
	}
	i.mu.RLock()
	groupPath := i.cfg.GroupPath
	node := i.node
	i.mu.RUnlock()

	for _, m := range metrics {
		val, err := payload.GetValue(m)
		if err != nil {
			continue
		}
		var source, group, tag string
		metricName := m.GetName()

		i.devMu.Lock()
		if metricName == "" && m.Alias != nil {
			if loc, ok := i.aliasToKey[m.GetAlias()]; ok {
				source, group, tag = loc.Source, loc.Group, loc.Tag
				metricName = loc.Name
			} else if node != nil {
				if resolved, ok := node.ResolveAlias(m.GetAlias()); ok {
					metricName = resolved
				}
			}
		}
		if source == "" {
			if orig, ok := i.devToSource[deviceID]; ok {
				source = orig
			} else {
				source = deviceID
			}
		}
		if group == "" || tag == "" {
			if dev, ok := i.devices[deviceID]; ok {
				if spec, ok := dev.Metrics[metricName]; ok {
					group = spec.Group
					tag = spec.Tag
				}
			}
		}
		i.devMu.Unlock()

		if group == "" && metricName != "" {
			if groupPath {
				if idx := strings.IndexByte(metricName, '/'); idx > 0 {
					group = metricName[:idx]
					tag = metricName[idx+1:]
				}
			}
			if tag == "" {
				tag = metricName
			}
		}
		if tag == "" {
			continue
		}

		_ = i.hooks.OnWrite(nb.WriteRequest{
			App:    i.nodeName,
			Source: source,
			Group:  group,
			Tag:    tag,
			Value:  val,
		})
	}
}

func (i *instance) enqueueHistorical(ctx context.Context, q nb.OfflineQueue, devID, targetTopic string, metrics []*pb.Payload_Metric) error {
	histMetrics := make([]*pb.Payload_Metric, 0, len(metrics))
	for _, m := range metrics {
		cp := proto.Clone(m).(*pb.Payload_Metric)
		isHist := true
		cp.IsHistorical = &isHist
		histMetrics = append(histMetrics, cp)
	}
	raw, err := proto.Marshal(&pb.Payload{Metrics: histMetrics})
	if err != nil {
		return err
	}
	evicted, err := q.Enqueue(ctx, nb.CacheItem{
		Target:    devID,
		Payload:   raw,
		CreatedAt: time.Now().UnixMilli(),
	})
	if evicted > 0 {
		i.cacheDropped.Add(int64(evicted))
	}
	if err != nil {
		if i.hooks.OnSentMessage != nil {
			i.hooks.OnSentMessage(targetTopic, nil, err)
		}
		return err
	}
	if i.hooks.OnSentMessage != nil {
		summary := fmt.Sprintf(`{"device":%q,"metrics":%d,"historical":true,"cached":true}`, devID, len(histMetrics))
		i.hooks.OnSentMessage(targetTopic+" (cached)", []byte(summary), nil)
	}
	return nil
}

func (i *instance) runCacheSyncer(ctx context.Context, cfg spbConfig, q nb.OfflineQueue) {
	defer i.wg.Done()
	nb.RunCacheSyncLoop(
		ctx,
		q,
		time.Duration(cfg.CacheSyncMs)*time.Millisecond,
		func() bool {
			i.mu.RLock()
			node := i.node
			i.mu.RUnlock()
			return node != nil && node.State() == edge.Online && i.nbirthSent.Load()
		},
		func(ctx context.Context, item nb.CacheItem) error {
			i.mu.RLock()
			node := i.node
			i.mu.RUnlock()
			if node == nil || node.State() != edge.Online || !i.nbirthSent.Load() {
				return errors.New("sparkplug b edge node is not online")
			}
			var pl pb.Payload
			if err := proto.Unmarshal(item.Payload, &pl); err != nil {
				// Corrupted entry; skip by returning nil so cursor advances cleanly.
				return nil
			}
			if len(pl.Metrics) == 0 {
				return nil
			}
			pubCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			return node.PublishDeviceData(pubCtx, item.Target, pl.Metrics)
		},
		func(item nb.CacheItem) {
			if i.hooks.OnSendBytes != nil {
				i.hooks.OnSendBytes(int64(len(item.Payload)))
			}
		},
	)
}

func (i *instance) LinkState() nb.LinkState {
	i.mu.RLock()
	node := i.node
	i.mu.RUnlock()
	if node != nil && node.State() == edge.Online {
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
		{Key: "group_id", Label: "group_id", Value: cfg.GroupID},
		{Key: "node_id", Label: "node_id", Value: cfg.NodeID},
	}
}

func buildFullBirthMetrics(dev *deviceState, enableAlias bool) []*pb.Payload_Metric {
	names := make([]string, 0, len(dev.Metrics))
	for name := range dev.Metrics {
		names = append(names, name)
	}
	sort.Strings(names)
	out := make([]*pb.Payload_Metric, 0, len(names))
	for _, name := range names {
		spec := dev.Metrics[name]
		if m, err := buildDataMetric(spec, enableAlias, true); err == nil {
			out = append(out, m)
		}
	}
	return out
}

func buildDataMetric(spec *metricSpec, enableAlias, isBirth bool) (*pb.Payload_Metric, error) {
	var (
		m   *pb.Payload_Metric
		err error
	)
	switch {
	case enableAlias && isBirth:
		m, err = payload.NewMetricWithAlias(spec.Name, spec.Alias, spec.DataType, spec.LastValue)
	case enableAlias && !isBirth:
		m, err = payload.NewAliasMetric(spec.Alias, spec.DataType, spec.LastValue)
	default:
		m, err = payload.NewMetric(spec.Name, spec.DataType, spec.LastValue)
	}
	if err != nil {
		return nil, err
	}
	ts := spec.LastTS
	m.Timestamp = &ts
	if spec.Quality != payload.QualityGood {
		payload.SetQuality(m, spec.Quality)
	}
	return m, nil
}

func formatMetricName(groupPath bool, group, tag string) string {
	if groupPath && group != "" {
		return group + "/" + tag
	}
	return tag
}

func sanitizeDeviceID(source string) string {
	r := strings.NewReplacer("/", "_", "+", "_", "#", "_")
	cleaned := strings.TrimSpace(r.Replace(source))
	if cleaned == "" {
		return "device"
	}
	return cleaned
}

func validateSparkplugID(field, val string, required bool) error {
	if val == "" {
		if required {
			return fmt.Errorf("%s is required", field)
		}
		return nil
	}
	if strings.ContainsAny(val, "/+#") {
		return fmt.Errorf("%s cannot contain '/', '+', or '#'", field)
	}
	return nil
}

func toSparkplugValue(v any) (pb.DataType, any) {
	switch val := v.(type) {
	case bool:
		return payload.Boolean, val
	case int:
		return payload.Int64, int64(val)
	case int8:
		return payload.Int8, val
	case int16:
		return payload.Int16, val
	case int32:
		return payload.Int32, val
	case int64:
		return payload.Int64, val
	case uint:
		return payload.UInt64, uint64(val)
	case uint8:
		return payload.UInt8, val
	case uint16:
		return payload.UInt16, val
	case uint32:
		return payload.UInt32, val
	case uint64:
		return payload.UInt64, val
	case float32:
		return payload.Float, val
	case float64:
		return payload.Double, val
	case json.Number:
		if strings.ContainsAny(val.String(), ".eE") {
			if f, err := val.Float64(); err == nil {
				return payload.Double, f
			}
		} else if n, err := val.Int64(); err == nil {
			return payload.Int64, n
		}
		return payload.String, val.String()
	case string:
		return payload.String, val
	default:
		b, err := json.Marshal(val)
		if err != nil {
			return payload.String, fmt.Sprint(val)
		}
		return payload.String, string(b)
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
