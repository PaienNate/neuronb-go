package mqttv2

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	_ "embed"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	paho "github.com/eclipse/paho.mqtt.golang"

	nb "github.com/PaienNate/neuronb-go"
)

//go:embed mqtt-v2.json
var schemaJSON []byte

var parsedSchema = nb.MustParseNeuronSchema(schemaJSON)

type plugin struct{}

// New returns the built-in 1:1 Neuron-compatible MQTT v2 northbound plugin
// (per-device topics, retained online/offline state, data-template & tag-template, offline cache, reverse write).
func New() nb.Plugin { return &plugin{} }

func (p *plugin) Meta() nb.PluginMeta {
	return nb.PluginMeta{
		Name:             "MQTT v2",
		SchemaName:       "mqtt-v2",
		Description:      "Northbound MQTT plugin with per device topics, retained device states and template defined data formats.",
		DescriptionZh:    "面向设备的北向 MQTT 插件，支持设备状态 retain 消息与模板自定义数据格式",
		Kind:             nb.PluginKindSystem,
		SupportsTopic:    true,
		SupportsBatchSub: true,
	}
}

func (p *plugin) Schema() []nb.SchemaField { return parsedSchema }

func (p *plugin) NewInstance(nodeName string, hooks nb.RuntimeHooks) nb.PluginInstance {
	return &instance{
		nodeName:      nodeName,
		hooks:         hooks,
		announcedDevs: make(map[string]map[string]any),
	}
}

type config struct {
	Host         string
	Port         int
	ClientID     string
	Username     string
	Password     string
	QoS          byte
	TopicPrefix      string
	DataTemplate     string
	TagTemplate      string
	CompiledDataTmpl *compiledTemplate
	CompiledTagTmpl  *compiledTemplate
	OfflineCache     bool
	CacheMemMB   int
	CacheDiskMB  int
	CacheSyncMs  int
	SSL          bool
	CA           string
	Cert         string
	Key          string
}

type instance struct {
	nodeName string
	hooks    nb.RuntimeHooks

	mu            sync.RWMutex
	cfg           config
	client        paho.Client
	linked        atomic.Bool
	bgCancel      context.CancelFunc
	bgWg          sync.WaitGroup
	cacheMu       sync.Mutex
	cacheQueue    nb.OfflineQueue
	cacheDropped  atomic.Int64
	devMu         sync.Mutex
	announcedDevs map[string]map[string]any // device -> last known static properties
	subGroups     map[string][]string       // device -> sorted subscribed group names
}

func (i *instance) ApplyConfig(params map[string]any) error {
	host := strings.TrimSpace(nb.ConfigString(params, "host", ""))
	port := nb.ConfigInt(params, "port", 1883)
	if host == "" {
		return errors.New("host is required")
	}
	if port < 1 || port > 65535 {
		return fmt.Errorf("invalid port: %d", port)
	}
	clientID := strings.TrimSpace(nb.ConfigString(params, "client-id", "neuron_"+i.nodeName))
	prefix := strings.TrimSpace(nb.ConfigString(params, "topic-prefix", "neuron/${app}"))
	prefix = strings.ReplaceAll(prefix, "${app}", i.nodeName)

	dataTpl := strings.TrimSpace(nb.ConfigString(params, "data-template", `{"timestamp":"${timestamp}","device":"${device}","group":"${group}","tags":"${tags}"}`))
	compiledData, err := compileTemplate(dataTpl, tmplKindData)
	if err != nil {
		return fmt.Errorf("invalid data-template: %w", err)
	}
	tagTpl := strings.TrimSpace(nb.ConfigString(params, "tag-template", `{"name":"${tag.name}","value":"${tag.value}","timestamp":"${tag.timestamp}","quality":"${tag.quality}","description":"${tag.description}","unit":"${tag.unit}","error":"${tag.error}"}`))
	compiledTag, err := compileTemplate(tagTpl, tmplKindTag)
	if err != nil {
		return fmt.Errorf("invalid tag-template: %w", err)
	}

	offlineCache := nb.ConfigBool(params, "offline-cache", false)
	cacheMemMB := nb.ConfigInt(params, "cache-mem-size", 1)
	cacheDiskMB := nb.ConfigInt(params, "cache-disk-size", 10)
	cacheSyncMs := max(10, nb.ConfigInt(params, "cache-sync-interval", 100))
	if offlineCache && cacheMemMB > cacheDiskMB {
		return fmt.Errorf("cache-mem-size (%d MB) must not exceed cache-disk-size (%d MB)", cacheMemMB, cacheDiskMB)
	}

	ssl := nb.ConfigBool(params, "ssl", false)
	ca := nb.ConfigString(params, "ca", "")
	cert := nb.ConfigString(params, "cert", "")
	key := nb.ConfigString(params, "key", "")
	if ssl && (ca != "" || cert != "") {
		if _, err := buildTLS(ca, cert, key); err != nil {
			return fmt.Errorf("invalid TLS configuration: %w", err)
		}
	}

	i.mu.Lock()
	i.cfg = config{
		Host:         host,
		Port:         port,
		ClientID:     clientID,
		Username:     nb.ConfigString(params, "username", ""),
		Password:     nb.ConfigString(params, "password", ""),
		QoS:          byte(nb.ConfigInt(params, "qos", 0)),
		TopicPrefix:      prefix,
		DataTemplate:     dataTpl,
		TagTemplate:      tagTpl,
		CompiledDataTmpl: compiledData,
		CompiledTagTmpl:  compiledTag,
		OfflineCache:     offlineCache,
		CacheMemMB:   max(1, cacheMemMB),
		CacheDiskMB:  max(1, cacheDiskMB),
		CacheSyncMs:  cacheSyncMs,
		SSL:          ssl,
		CA:           ca,
		Cert:         cert,
		Key:          key,
	}
	i.mu.Unlock()
	return nil
}

func (i *instance) Start(ctx context.Context) error {
	i.mu.Lock()
	cfg := i.cfg
	i.mu.Unlock()

	i.devMu.Lock()
	i.announcedDevs = make(map[string]map[string]any)
	i.devMu.Unlock()

	scheme := "tcp"
	if cfg.SSL {
		scheme = "ssl"
	}
	stateTopic := cfg.TopicPrefix + "/state"
	willMsg := `{"online":false}`

	opts := paho.NewClientOptions().
		AddBroker(fmt.Sprintf("%s://%s:%d", scheme, cfg.Host, cfg.Port)).
		SetClientID(cfg.ClientID).
		SetAutoReconnect(true).
		SetConnectRetry(true).
		SetConnectRetryInterval(3 * time.Second).
		SetWill(stateTopic, willMsg, 1, true).
		SetOnConnectHandler(func(c paho.Client) {
			i.linked.Store(true)
			if i.hooks.OnLinkChange != nil {
				i.hooks.OnLinkChange(nb.LinkStateConnected)
			}
			onlineMsg, _ := json.Marshal(map[string]any{"online": true, "timestamp": time.Now().UnixMilli()})
			c.Publish(stateTopic, 1, true, onlineMsg)
			i.devMu.Lock()
			i.announcedDevs = make(map[string]map[string]any)
			i.devMu.Unlock()
			// Subscribe per-device reverse write requests: {prefix}/+/write/request
			c.Subscribe(cfg.TopicPrefix+"/+/write/request", cfg.QoS, func(_ paho.Client, msg paho.Message) {
				i.handleDeviceWrite(c, cfg, msg.Topic(), msg.Payload())
			})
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

func (i *instance) openCacheQueue(cfg config) (nb.OfflineQueue, error) {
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

func (i *instance) handleDeviceWrite(c paho.Client, cfg config, reqTopic string, payload []byte) {
	// Extract {device} from {prefix}/{device}/write/request
	rel := strings.TrimPrefix(reqTopic, cfg.TopicPrefix+"/")
	device := strings.TrimSuffix(rel, "/write/request")

	resp := i.processDeviceWrite(device, payload)
	if len(resp) > 0 {
		c.Publish(fmt.Sprintf("%s/%s/write/response", cfg.TopicPrefix, device), cfg.QoS, false, resp)
	}
}

// processDeviceWrite implements EMQX Neuron MQTT v2 downlink write decoding & response encoding
// (matching plugins/mqtt_v2/mqtt_v2_write.c & mqtt_v2_handle.c):
//   - Official format: {"id": ..., "version": "1.0"|"neuron", "params": {"group": "...", "values": {"tag1": 1}}}
//   - Legacy flat format: {"uuid": "...", "group": "...", "tag": "...", "value": ...} or {"tags": [{"tag": ..., "value": ...}]}
//   - Optional params.group: auto-resolved across subscribed groups for {device} via ReadLatest + IsTagWritable.
//   - Response: {"id": ..., "version": ..., "error": <overall>, "tags": {"tag1": <code1>, ...}}
func (i *instance) processDeviceWrite(device string, payload []byte) []byte {
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(payload, &raw); err != nil {
		b, _ := json.Marshal(map[string]any{"error": 1002, "tags": map[string]int{}})
		return b
	}

	var (
		idVal      any
		hasID      bool
		uuidStr    string
		versionStr string
		hasVersion bool
	)
	if v, ok := raw["id"]; ok && string(v) != "null" {
		if err := json.Unmarshal(v, &idVal); err == nil {
			hasID = true
		}
	}
	if v, ok := raw["uuid"]; ok {
		_ = json.Unmarshal(v, &uuidStr)
	}
	if v, ok := raw["version"]; ok && string(v) != "null" {
		if err := json.Unmarshal(v, &versionStr); err != nil {
			return encodeV2WriteResp(idVal, hasID, uuidStr, "", false, 1003, nil)
		}
		hasVersion = true
		if versionStr != "1.0" && versionStr != "neuron" {
			return encodeV2WriteResp(idVal, hasID, uuidStr, versionStr, true, 1003, nil)
		}
	}

	type writeEntry struct {
		tag   string
		value any
	}
	var (
		reqGroup string
		entries  []writeEntry
	)

	if paramsRaw, hasParams := raw["params"]; hasParams {
		var p struct {
			Group  string         `json:"group"`
			Values map[string]any `json:"values"`
		}
		if err := json.Unmarshal(paramsRaw, &p); err != nil || len(p.Values) == 0 {
			return encodeV2WriteResp(idVal, hasID, uuidStr, versionStr, hasVersion, 1002, nil)
		}
		reqGroup = strings.TrimSpace(p.Group)
		keys := make([]string, 0, len(p.Values))
		for k := range p.Values {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			entries = append(entries, writeEntry{tag: k, value: p.Values[k]})
		}
	} else {
		var flat struct {
			Group  string         `json:"group"`
			Tag    string         `json:"tag"`
			Value  any            `json:"value"`
			Values map[string]any `json:"values"`
			Tags   []struct {
				Tag   string `json:"tag"`
				Value any    `json:"value"`
			} `json:"tags"`
		}
		if err := json.Unmarshal(payload, &flat); err != nil {
			return encodeV2WriteResp(idVal, hasID, uuidStr, versionStr, hasVersion, 1002, nil)
		}
		reqGroup = strings.TrimSpace(flat.Group)
		switch {
		case len(flat.Values) > 0:
			keys := make([]string, 0, len(flat.Values))
			for k := range flat.Values {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			for _, k := range keys {
				entries = append(entries, writeEntry{tag: k, value: flat.Values[k]})
			}
		case len(flat.Tags) > 0:
			for _, t := range flat.Tags {
				entries = append(entries, writeEntry{tag: t.Tag, value: t.Value})
			}
		case flat.Tag != "":
			entries = append(entries, writeEntry{tag: flat.Tag, value: flat.Value})
		default:
			return encodeV2WriteResp(idVal, hasID, uuidStr, versionStr, hasVersion, 1002, nil)
		}
	}

	tagErrors := make(map[string]int, len(entries))
	overallErr := 0
	setTagErr := func(tag string, code int) {
		tagErrors[tag] = code
		if overallErr == 0 && code != 0 {
			overallErr = code
		}
	}

	// Snapshot subscribed groups for this device (matching both raw device name and sanitized segment).
	subbedGroups := i.subscribedGroupsForDevice(device)
	actualDevice := device
	if len(subbedGroups) > 0 {
		actualDevice = i.resolveSubscribedDeviceName(device)
	}

	// Validate explicit group subscription boundary (2011 = NEU_ERR_GROUP_NOT_SUBSCRIBE) when subscriptions are tracked.
	if reqGroup != "" && len(subbedGroups) > 0 {
		found := false
		for _, g := range subbedGroups {
			if g == reqGroup {
				found = true
				break
			}
		}
		if !found {
			for _, e := range entries {
				setTagErr(e.tag, 2011)
			}
			return encodeV2WriteResp(idVal, hasID, uuidStr, versionStr, hasVersion, 2011, tagErrors)
		}
	}

	for _, e := range entries {
		grp := reqGroup
		if grp == "" {
			resolved, resolveErr := i.resolveWriteGroupForTag(actualDevice, subbedGroups, e.tag)
			if resolveErr != 0 {
				setTagErr(e.tag, resolveErr)
				continue
			}
			grp = resolved
		}
		if i.hooks.OnWrite == nil {
			setTagErr(e.tag, 2012)
			continue
		}
		if err := i.hooks.OnWrite(nb.WriteRequest{
			App:    i.nodeName,
			Source: actualDevice,
			Group:  grp,
			Tag:    e.tag,
			Value:  e.value,
		}); err != nil {
			setTagErr(e.tag, nb.WriteErrorCode(err))
		} else {
			tagErrors[e.tag] = 0
		}
	}

	return encodeV2WriteResp(idVal, hasID, uuidStr, versionStr, hasVersion, overallErr, tagErrors)
}

func (i *instance) subscribedGroupsForDevice(device string) []string {
	i.devMu.Lock()
	defer i.devMu.Unlock()
	if gs, ok := i.subGroups[device]; ok {
		return append([]string(nil), gs...)
	}
	for dev, gs := range i.subGroups {
		if sanitizeTopicSegment(dev) == device {
			return append([]string(nil), gs...)
		}
	}
	return nil
}

func (i *instance) resolveSubscribedDeviceName(device string) string {
	i.devMu.Lock()
	defer i.devMu.Unlock()
	if _, ok := i.subGroups[device]; ok {
		return device
	}
	for dev := range i.subGroups {
		if sanitizeTopicSegment(dev) == device {
			return dev
		}
	}
	return device
}

func (i *instance) resolveWriteGroupForTag(device string, subbedGroups []string, tag string) (string, int) {
	if len(subbedGroups) == 0 {
		return "", 2011 // NEU_ERR_GROUP_NOT_SUBSCRIBE
	}
	if len(subbedGroups) == 1 {
		return subbedGroups[0], 0
	}
	// Multiple subscribed groups: scan cached frames to locate which group owns this tag,
	// preferring a writable group (matching Neuron mqtt_v2_handle.c:resolve_locked).
	var readOnlyMatch string
	for _, g := range subbedGroups {
		if i.hooks.ReadLatest == nil {
			continue
		}
		frame, ok := i.hooks.ReadLatest(device, g)
		if !ok {
			continue
		}
		_, inVals := frame.Values[tag]
		_, inErrs := frame.Errors[tag]
		if !inVals && !inErrs {
			continue
		}
		if i.hooks.IsTagWritable == nil || i.hooks.IsTagWritable(device, g, tag) {
			return g, 0
		}
		if readOnlyMatch == "" {
			readOnlyMatch = g
		}
	}
	if readOnlyMatch != "" {
		return readOnlyMatch, 2012 // NEU_ERR_PLUGIN_TAG_NOT_ALLOW_WRITE
	}
	return "", 2015 // NEU_ERR_TAG_NOT_EXIST
}

func encodeV2WriteResp(id any, hasID bool, uuid string, version string, hasVersion bool, errCode int, tagErrors map[string]int) []byte {
	out := make(map[string]any, 5)
	if hasID {
		out["id"] = id
	}
	if uuid != "" {
		out["uuid"] = uuid
	}
	if hasVersion {
		out["version"] = version
	}
	out["error"] = errCode
	if tagErrors == nil {
		tagErrors = map[string]int{}
	}
	out["tags"] = tagErrors
	b, _ := json.Marshal(out)
	return b
}

func (i *instance) runCacheSyncer(ctx context.Context, cfg config, q nb.OfflineQueue) {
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
				return errors.New("mqtt-v2 client is not connected")
			}
			tok := c.Publish(item.Target, item.QoS, false, item.Payload)
			if !tok.WaitTimeout(5 * time.Second) {
				return errors.New("mqtt-v2 publish timeout")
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

func (i *instance) Stop() error {
	i.mu.Lock()
	client := i.client
	cfg := i.cfg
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
		if client.IsConnectionOpen() {
			offlineMsg, _ := json.Marshal(map[string]any{"online": false, "timestamp": time.Now().UnixMilli()})
			tok := client.Publish(cfg.TopicPrefix+"/state", 1, true, offlineMsg)
			tok.WaitTimeout(1 * time.Second)
		}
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

// OnSubscriptionsChanged implements nb.SubscriptionObserver.
// Updates subscribed device->groups routing (used by write/request auto-group resolution)
// and clears retained {prefix}/{device}/state when all groups for a device are unsubscribed.
func (i *instance) OnSubscriptionsChanged(subs []nb.Subscription) {
	active := make(map[string]struct{}, len(subs))
	groupSets := make(map[string]map[string]struct{}, len(subs))
	for _, s := range subs {
		active[s.Source] = struct{}{}
		if groupSets[s.Source] == nil {
			groupSets[s.Source] = make(map[string]struct{})
		}
		groupSets[s.Source][s.Group] = struct{}{}
	}
	newSubGroups := make(map[string][]string, len(groupSets))
	for dev, gs := range groupSets {
		list := make([]string, 0, len(gs))
		for g := range gs {
			list = append(list, g)
		}
		sort.Strings(list)
		newSubGroups[dev] = list
	}

	var removed []string
	i.devMu.Lock()
	i.subGroups = newSubGroups
	for dev := range i.announcedDevs {
		if _, ok := active[dev]; !ok {
			removed = append(removed, dev)
			delete(i.announcedDevs, dev)
		}
	}
	i.devMu.Unlock()

	if len(removed) == 0 {
		return
	}
	i.mu.RLock()
	client := i.client
	cfg := i.cfg
	i.mu.RUnlock()
	if client == nil || !client.IsConnectionOpen() {
		return
	}
	for _, dev := range removed {
		safeDev := sanitizeTopicSegment(dev)
		client.Publish(fmt.Sprintf("%s/%s/state", cfg.TopicPrefix, safeDev), 1, true, []byte{})
	}
}

// OnSourceStateChanged implements nb.SourceStateObserver.
// Immediately publishes updated retained {prefix}/{device}/state when an upstream source changes state.
func (i *instance) OnSourceStateChanged(source string, link nb.LinkState, running nb.RunningState) {
	i.publishDeviceStateIfAnnounced(source, link, running, nil)
}

// OnSourcePropertiesChanged implements nb.SourcePropertiesObserver.
// Immediately publishes updated retained {prefix}/{device}/state when a source's properties change.
func (i *instance) OnSourcePropertiesChanged(source string, properties map[string]any) {
	link, running := nb.LinkStateConnected, nb.RunningStateRunning
	if i.hooks.GetSourceState != nil {
		link, running = i.hooks.GetSourceState(source)
	}
	i.publishDeviceStateIfAnnounced(source, link, running, properties)
}

func (i *instance) publishDeviceStateIfAnnounced(source string, link nb.LinkState, running nb.RunningState, overrideProps map[string]any) {
	i.devMu.Lock()
	staticTags, announced := i.announcedDevs[source]
	var staticCopy map[string]any
	if announced && len(staticTags) > 0 {
		staticCopy = make(map[string]any, len(staticTags))
		maps.Copy(staticCopy, staticTags)
	}
	i.devMu.Unlock()
	if !announced {
		return
	}

	i.mu.RLock()
	client := i.client
	cfg := i.cfg
	i.mu.RUnlock()
	if client == nil || !client.IsConnectionOpen() {
		return
	}

	var srcProps map[string]any
	if overrideProps != nil {
		srcProps = overrideProps
	} else if i.hooks.GetSourceProperties != nil {
		srcProps = i.hooks.GetSourceProperties(source)
	}

	devState := buildDeviceStatePayload(time.Now().UnixMilli(), source, link, running, srcProps, staticCopy)
	client.Publish(fmt.Sprintf("%s/%s/state", cfg.TopicPrefix, sanitizeTopicSegment(source)), 1, true, devState)
}

func buildDeviceStatePayload(tsMs int64, source string, link nb.LinkState, running nb.RunningState, srcProps, staticTags map[string]any) []byte {
	stateObj := map[string]any{
		"timestamp": tsMs,
		"name":      source,
		"state":     int(link),
		"running":   int(running),
	}
	for k, v := range srcProps {
		if k != "timestamp" && k != "name" && k != "state" && k != "running" {
			stateObj[k] = v
		}
	}
	for k, v := range staticTags {
		if k != "timestamp" && k != "name" && k != "state" && k != "running" {
			stateObj[k] = v
		}
	}
	b, _ := json.Marshal(stateObj)
	return b
}

func (i *instance) mergedDeviceProperties(source string, frameProps map[string]any) map[string]any {
	var srcProps map[string]any
	if i.hooks.GetSourceProperties != nil {
		srcProps = i.hooks.GetSourceProperties(source)
	}
	if len(srcProps) == 0 && len(frameProps) == 0 {
		return nil
	}
	merged := make(map[string]any, len(srcProps)+len(frameProps))
	maps.Copy(merged, srcProps)
	maps.Copy(merged, frameProps)
	return merged
}

func sanitizeTopicSegment(s string) string {
	return strings.NewReplacer("+", "_", "#", "_").Replace(s)
}

func (i *instance) Publish(ctx context.Context, frame nb.DataFrame, sub nb.Subscription) error {
	i.mu.RLock()
	client := i.client
	cfg := i.cfg
	i.mu.RUnlock()

	topicTpl := "${prefix}/${device}/data"
	if sub.Params != nil && strings.TrimSpace(sub.Params.Topic) != "" {
		topicTpl = strings.TrimSpace(sub.Params.Topic)
	}
	topic := strings.NewReplacer(
		"${prefix}", cfg.TopicPrefix,
		"${app}", sanitizeTopicSegment(i.nodeName),
		"${device}", sanitizeTopicSegment(frame.Source),
		"${group}", sanitizeTopicSegment(frame.Group),
	).Replace(topicTpl)

	devProps := i.mergedDeviceProperties(frame.Source, frame.Properties)
	payload, err := renderCompiledPayload(cfg.CompiledDataTmpl, cfg.CompiledTagTmpl, i.nodeName, topic, devProps, frame, sub)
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
	// Strict FIFO: if offline OR cached backlog is still draining, append to tail so live frames never jump ahead.
	if cfg.OfflineCache && q != nil && (client == nil || !client.IsConnectionOpen() || q.Len() > 0) {
		return i.enqueueOffline(ctx, q, topic, cfg.QoS, payload)
	}

	if client == nil || !client.IsConnectionOpen() {
		sendErr := errors.New("mqtt-v2 client is not connected")
		if i.hooks.OnSentMessage != nil {
			i.hooks.OnSentMessage(topic, payload, sendErr)
		}
		return sendErr
	}

	// Publish retained per-device state once per connected session ({prefix}/{device}/state, QoS 1).
	i.devMu.Lock()
	_, announced := i.announcedDevs[frame.Source]
	if !announced {
		var props map[string]any
		if sub.Params != nil && len(sub.Params.StaticTags) > 0 {
			props = make(map[string]any, len(sub.Params.StaticTags))
			maps.Copy(props, sub.Params.StaticTags)
		}
		i.announcedDevs[frame.Source] = props
	}
	i.devMu.Unlock()
	if !announced {
		link, running := nb.LinkStateConnected, nb.RunningStateRunning
		if i.hooks.GetSourceState != nil {
			link, running = i.hooks.GetSourceState(frame.Source)
		}
		var staticTags map[string]any
		if sub.Params != nil {
			staticTags = sub.Params.StaticTags
		}
		devState := buildDeviceStatePayload(frame.Timestamp.UnixMilli(), frame.Source, link, running, devProps, staticTags)
		client.Publish(fmt.Sprintf("%s/%s/state", cfg.TopicPrefix, sanitizeTopicSegment(frame.Source)), 1, true, devState)
	}

	tok := client.Publish(topic, cfg.QoS, false, payload)
	if !tok.WaitTimeout(5 * time.Second) {
		if cfg.OfflineCache && q != nil {
			return i.enqueueOffline(ctx, q, topic, cfg.QoS, payload)
		}
		sendErr := errors.New("mqtt-v2 publish timeout")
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

func (i *instance) ExtraMetrics() []nb.MetricItem {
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
	}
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
