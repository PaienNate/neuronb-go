package northbound

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"
)

var (
	ErrPluginNotFound       = errors.New("plugin not found")
	ErrNodeExists           = errors.New("node already exists")
	ErrNodeNotFound         = errors.New("node not found")
	ErrNodeNotConfigured    = errors.New("node is not configured yet")
	ErrNodeNotAllowModify   = errors.New("singleton node does not allow rename or delete")
	ErrSubscriptionExists   = errors.New("subscription already exists")
	ErrSubscriptionNotFound = errors.New("subscription not found")
	ErrInvalidArgument      = errors.New("invalid argument")
	ErrWriteNotSupported    = errors.New("write not supported for source")
	ErrTagNotWritable       = errors.New("tag is not writable")
	ErrStartFailed          = errors.New("config saved, but failed to start app")
	ErrCertNotSupported     = errors.New("certificate management not supported for this plugin")
)

type tagPolicyKey struct {
	source string
	group  string
	tag    string
}

type sourceState struct {
	link    LinkState
	running RunningState
}

type routeKey struct {
	source string
	group  string
}

type queuedDelivery struct {
	frame        DataFrame
	sub          Subscription
	traceID      string
	parentSpanID string
}

type appMetrics struct {
	transDataTotal      atomic.Int64
	sendMsgsTotal       atomic.Int64
	sendBytesTotal      atomic.Int64
	sendErrorsTotal     atomic.Int64
	droppedMsgsTotal    atomic.Int64
	disconnectionsTotal atomic.Int64
}

type appRuntime struct {
	name       string
	pluginName string
	plugin     Plugin
	instance   PluginInstance
	params     map[string]any
	configured bool
	running    RunningState
	link       atomic.Int32
	logLevel   string

	queueSize int
	policy    BackpressurePolicy
	queue     chan queuedDelivery
	cancel    context.CancelFunc
	wg        sync.WaitGroup
	metrics   appMetrics

	recentMu sync.Mutex
	recent   []RecentMessage

	historyMu sync.Mutex
	history   []MetricPoint
}

// Engine is the core northbound distribution hub.
// Host Go applications register upstream sources, publish real-time frames,
// and mount Engine's HTTP/OpenAPI + embedded UI handlers on Gin or net/http.
type Engine struct {
	mu sync.RWMutex

	store               Store
	autoDiscover        bool
	queueSize           int
	policy              BackpressurePolicy
	catalogFn           CatalogFunc
	writeHandler        WriteHandler
	offlineQueueFactory OfflineQueueFactory
	frameSanitizer      FrameSanitizer
	otel                *otelManager

	plugins              map[string]Plugin
	sources              map[string]map[string]struct{}   // source -> set of groups
	sourceStates         map[string]sourceState           // source -> live (link, running)
	sourceProperties     map[string]map[string]any        // source -> device properties (exposed as ${properties} in MQTT V2)
	sourcePlugins        map[string]string                // source -> southbound plugin/protocol name
	groupIntervals       map[routeKey]int                 // (source, group) -> interval ms
	tagMetas             map[routeKey]map[string]TagMeta  // (source, group) -> tag name -> metadata
	sourceWriteHandlers  map[string]WriteHandler          // source -> per-source reverse write handler
	writableTagAllowlist map[routeKey]map[string]struct{} // (source, group) -> explicit writable tag allowlist
	tagWritable          map[tagPolicyKey]bool            // explicit per-tag writable override
	metaTagWritable      map[tagPolicyKey]bool            // last observed per-tag writability from DataFrame.Metas
	nodes                map[string]*appRuntime
	subscriptions        map[string]map[routeKey]Subscription // app -> routeKey -> Subscription
	routes               map[routeKey]map[string]Subscription // routeKey -> app -> Subscription

	latestMu   sync.RWMutex
	lastFrames map[routeKey]DataFrame
}

// Option configures an Engine instance.
type Option func(*Engine)

func WithStore(store Store) Option {
	return func(e *Engine) {
		if store != nil {
			e.store = store
		}
	}
}

func WithPlugins(plugins ...Plugin) Option {
	return func(e *Engine) {
		for _, p := range plugins {
			if p != nil {
				e.plugins[p.Meta().Name] = p
			}
		}
	}
}

func WithAutoDiscover(enabled bool) Option {
	return func(e *Engine) {
		e.autoDiscover = enabled
	}
}

func WithQueueSize(size int) Option {
	return func(e *Engine) {
		if size > 0 {
			e.queueSize = size
		}
	}
}

func WithBackpressurePolicy(policy BackpressurePolicy) Option {
	return func(e *Engine) {
		e.policy = policy
	}
}

func WithCatalog(fn CatalogFunc) Option {
	return func(e *Engine) {
		e.catalogFn = fn
	}
}

// WithOfflineQueueFactory configures the pluggable store-and-forward offline queue factory
// used by northbound plugins when offline caching is enabled (e.g. local WAL disk via
// NewDiskOfflineQueueFactory, Redis Stream/List, or PostgreSQL).
// Defaults to NewMemoryOfflineQueueFactory when unset.
func WithOfflineQueueFactory(fn OfflineQueueFactory) Option {
	return func(e *Engine) {
		if fn != nil {
			e.offlineQueueFactory = fn
		}
	}
}

// WithFrameSanitizer registers an optional custom sanitization/filtering hook invoked
// after DefaultSanitizeFrame (NaN/Inf isolation & timestamp guard) on every Publish call.
func WithFrameSanitizer(fn FrameSanitizer) Option {
	return func(e *Engine) {
		e.frameSanitizer = fn
	}
}

// WithTraceHook registers an optional zero-dependency tracing callback invoked on sampled
// Publish/Dispatch spans and reverse-control WriteTag spans.
func WithTraceHook(fn TraceHook) Option {
	return func(e *Engine) {
		if e.otel != nil {
			e.otel.setHostHook(fn)
		}
	}
}

// New creates a northbound Engine, restores persisted nodes and subscriptions,
// and starts any previously active northbound apps.
func New(opts ...Option) (*Engine, error) {
	e := &Engine{
		store:                NewMemoryStore(),
		autoDiscover:         true,
		queueSize:            1024,
		policy:               BackpressureDropOldest,
		offlineQueueFactory:  NewMemoryOfflineQueueFactory(),
		otel:                 newOTelManager(nil),
		plugins:              make(map[string]Plugin),
		sources:              make(map[string]map[string]struct{}),
		sourceStates:         make(map[string]sourceState),
		sourceProperties:     make(map[string]map[string]any),
		sourcePlugins:        make(map[string]string),
		groupIntervals:       make(map[routeKey]int),
		tagMetas:             make(map[routeKey]map[string]TagMeta),
		sourceWriteHandlers:  make(map[string]WriteHandler),
		writableTagAllowlist: make(map[routeKey]map[string]struct{}),
		tagWritable:          make(map[tagPolicyKey]bool),
		metaTagWritable:      make(map[tagPolicyKey]bool),
		nodes:                make(map[string]*appRuntime),
		subscriptions:        make(map[string]map[routeKey]Subscription),
		routes:               make(map[routeKey]map[string]Subscription),
		lastFrames:           make(map[routeKey]DataFrame),
	}
	for _, opt := range opts {
		opt(e)
	}

	if err := e.restore(); err != nil {
		return nil, err
	}
	e.ensureSingletonNodes()
	return e, nil
}

func (e *Engine) ensureSingletonNodes() {
	e.mu.Lock()
	defer e.mu.Unlock()
	for _, p := range e.plugins {
		m := p.Meta()
		if !m.Single || m.SingleName == "" {
			continue
		}
		if _, exists := e.nodes[m.SingleName]; !exists {
			rt := e.newAppRuntime(m.SingleName, p)
			e.nodes[m.SingleName] = rt
			e.subscriptions[m.SingleName] = make(map[routeKey]Subscription)
		}
	}
}

func (e *Engine) restore() error {
	st, err := e.store.Load()
	if err != nil {
		return fmt.Errorf("load persisted northbound state: %w", err)
	}
	if st == nil {
		return nil
	}

	for _, pn := range st.Nodes {
		p, ok := e.plugins[pn.Plugin]
		if !ok {
			continue
		}
		rt := e.newAppRuntime(pn.Name, p)
		if pn.LogLevel != "" {
			rt.logLevel = pn.LogLevel
		}
		if pn.Configured && pn.Params != nil {
			rt.params = cloneAnyMap(pn.Params)
			if err := rt.instance.ApplyConfig(rt.params); err == nil {
				rt.configured = true
				rt.running = RunningStateReady
			}
		}
		e.nodes[pn.Name] = rt
		e.subscriptions[pn.Name] = make(map[routeKey]Subscription)

		if pn.DesiredActive && rt.configured {
			_ = e.startNodeLocked(rt)
		}
	}

	for _, sub := range st.Subscriptions {
		if _, ok := e.nodes[sub.App]; !ok {
			continue
		}
		rk := routeKey{source: sub.Source, group: sub.Group}
		e.subscriptions[sub.App][rk] = sub
		if e.routes[rk] == nil {
			e.routes[rk] = make(map[string]Subscription)
		}
		e.routes[rk][sub.App] = sub
	}
	return nil
}

func (e *Engine) newAppRuntime(name string, p Plugin) *appRuntime {
	rt := &appRuntime{
		name:       name,
		pluginName: p.Meta().Name,
		plugin:     p,
		running:    RunningStateInit,
		logLevel:   "notice",
		queueSize:  e.queueSize,
		policy:     e.policy,
	}
	rt.link.Store(int32(LinkStateDisconnected))
	hooks := RuntimeHooks{
		OnLinkChange: func(state LinkState) {
			rt.link.Store(int32(state))
		},
		OnSendBytes: func(n int64) {
			rt.metrics.sendBytesTotal.Add(n)
		},
		OnDisconnect: func() {
			rt.metrics.disconnectionsTotal.Add(1)
		},
		OnWrite: func(req WriteRequest) error {
			req.App = rt.name
			return e.dispatchWrite(req)
		},
		IsTagWritable: func(source, group, tag string) bool {
			return e.IsTagWritable(source, group, tag)
		},
		OnSentMessage: func(target string, payload []byte, sendErr error) {
			rt.recordRecent(target, payload, sendErr)
		},
		ListSources: func() []SourceMeta {
			return e.ListSources()
		},
		ListNodeStates: func() []NodeStateSnapshot {
			return e.GetNodeStates()
		},
		GetSourceState: func(source string) (LinkState, RunningState) {
			return e.GetSourceState(source)
		},
		GetSourceProperties: func(source string) map[string]any {
			return e.GetSourceProperties(source)
		},
		ReadLatest: func(source, group string) (DataFrame, bool) {
			e.latestMu.RLock()
			defer e.latestMu.RUnlock()
			f, ok := e.lastFrames[routeKey{source: source, group: group}]
			return f, ok
		},
		OpenOfflineQueue: func(policy CachePolicy) (OfflineQueue, error) {
			return e.offlineQueueFactory(name, policy)
		},
	}
	rt.instance = p.NewInstance(name, hooks)
	return rt
}

// OnWrite registers a fallback global write-back handler invoked when a northbound app
// receives a write command for a source that has no dedicated per-source write handler.
// Notifies running northbound plugins implementing WriteAccessObserver (e.g., OPC UA Server).
func (e *Engine) OnWrite(fn WriteHandler) {
	e.mu.Lock()
	e.writeHandler = fn
	e.mu.Unlock()
	e.notifyWriteAccessObservers("")
}

// OnSourceWrite registers a dedicated reverse-control write handler for a specific upstream source,
// mirroring Neuron's per-driver write_tag routing. Passing nil removes the per-source handler.
// Notifies running northbound plugins implementing WriteAccessObserver (e.g., OPC UA Server).
func (e *Engine) OnSourceWrite(source string, fn WriteHandler) {
	source = strings.TrimSpace(source)
	if source == "" {
		return
	}
	e.mu.Lock()
	if fn == nil {
		delete(e.sourceWriteHandlers, source)
	} else {
		e.sourceWriteHandlers[source] = fn
	}
	e.mu.Unlock()
	e.notifyWriteAccessObservers(source)
}

// SetWritableTags declares the exact allowlist of writable tags for (source, group).
// Once set, only the listed tags are writable (and exposed as writable in OPC UA Server);
// all other tags in the group become read-only unless overridden via SetTagWritable.
// Passing zero tags marks the entire (source, group) as read-only.
func (e *Engine) SetWritableTags(source, group string, tags ...string) {
	source = strings.TrimSpace(source)
	group = strings.TrimSpace(group)
	if source == "" || group == "" {
		return
	}
	allow := make(map[string]struct{}, len(tags))
	for _, t := range tags {
		t = strings.TrimSpace(t)
		if t != "" {
			allow[t] = struct{}{}
		}
	}
	e.mu.Lock()
	e.writableTagAllowlist[routeKey{source: source, group: group}] = allow
	e.mu.Unlock()
	e.notifyWriteAccessObservers(source)
}

// ClearWritableTags removes a previously configured group-level writable tag allowlist.
func (e *Engine) ClearWritableTags(source, group string) {
	source = strings.TrimSpace(source)
	group = strings.TrimSpace(group)
	if source == "" || group == "" {
		return
	}
	e.mu.Lock()
	delete(e.writableTagAllowlist, routeKey{source: source, group: group})
	e.mu.Unlock()
	e.notifyWriteAccessObservers(source)
}

// SetTagWritable explicitly marks a single tag as writable or read-only.
// Note that writing still requires a registered OnSourceWrite or global OnWrite handler.
func (e *Engine) SetTagWritable(source, group, tag string, writable bool) {
	source = strings.TrimSpace(source)
	group = strings.TrimSpace(group)
	tag = strings.TrimSpace(tag)
	if source == "" || group == "" || tag == "" {
		return
	}
	e.mu.Lock()
	e.tagWritable[tagPolicyKey{source: source, group: group, tag: tag}] = writable
	e.mu.Unlock()
	e.notifyWriteAccessObservers(source)
}

// ClearTagWritable removes an explicit per-tag writability override set via SetTagWritable.
func (e *Engine) ClearTagWritable(source, group, tag string) {
	source = strings.TrimSpace(source)
	group = strings.TrimSpace(group)
	tag = strings.TrimSpace(tag)
	if source == "" || group == "" || tag == "" {
		return
	}
	e.mu.Lock()
	delete(e.tagWritable, tagPolicyKey{source: source, group: group, tag: tag})
	e.mu.Unlock()
	e.notifyWriteAccessObservers(source)
}

// IsTagWritable evaluates whether (source, group, tag) is currently writable:
//  1. No OnSourceWrite/OnWrite handler for source -> false (strictly read-only).
//  2. Explicit SetTagWritable override -> override value.
//  3. Group allowlist via SetWritableTags -> true iff tag is in allowlist.
//  4. Inline DataFrame.Metas[tag] ("writable" bool or "attribute" bitmask) -> meta value.
//  5. Otherwise -> true (write handler is registered and no restriction was declared).
func (e *Engine) IsTagWritable(source, group, tag string) bool {
	source = strings.TrimSpace(source)
	group = strings.TrimSpace(group)
	tag = strings.TrimSpace(tag)
	if source == "" || group == "" || tag == "" {
		return false
	}
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.isTagWritableLocked(source, group, tag)
}

func (e *Engine) isTagWritableLocked(source, group, tag string) bool {
	if e.sourceWriteHandlers[source] == nil && e.writeHandler == nil {
		return false
	}
	tk := tagPolicyKey{source: source, group: group, tag: tag}
	if w, ok := e.tagWritable[tk]; ok {
		return w
	}
	if allow, hasAllow := e.writableTagAllowlist[routeKey{source: source, group: group}]; hasAllow {
		_, ok := allow[tag]
		return ok
	}
	if w, ok := e.metaTagWritable[tk]; ok {
		return w
	}
	return true
}

func (e *Engine) notifyWriteAccessObservers(source string) {
	e.mu.RLock()
	observers := make([]WriteAccessObserver, 0, len(e.nodes))
	for _, rt := range e.nodes {
		if rt.running != RunningStateRunning {
			continue
		}
		if obs, ok := rt.instance.(WriteAccessObserver); ok {
			observers = append(observers, obs)
		}
	}
	e.mu.RUnlock()
	for _, obs := range observers {
		obs.OnWriteAccessChanged(source)
	}
}

func (e *Engine) emitAuditEvent(suffix string, payload map[string]any) {
	e.mu.RLock()
	observers := make([]AuditEventObserver, 0, 1)
	for _, rt := range e.nodes {
		if rt.running != RunningStateRunning {
			continue
		}
		if obs, ok := rt.instance.(AuditEventObserver); ok {
			observers = append(observers, obs)
		}
	}
	e.mu.RUnlock()
	if len(observers) == 0 {
		return
	}
	ev := AuditEvent{Suffix: suffix, Payload: payload}
	for _, obs := range observers {
		obs.OnAuditEvent(ev)
	}
}

// RedactSecretParams returns a shallow copy of plugin config parameters with credential/key
// fields masked before emitting audit/monitor events.
func RedactSecretParams(params map[string]any) map[string]any {
	if len(params) == 0 {
		return map[string]any{}
	}
	out := make(map[string]any, len(params))
	for k, v := range params {
		lk := strings.ToLower(k)
		if strings.Contains(lk, "pass") ||
			strings.Contains(lk, "secret") ||
			strings.Contains(lk, "token") ||
			strings.Contains(lk, "key") ||
			lk == "users" {
			if s, ok := v.(string); ok && strings.TrimSpace(s) == "" {
				out[k] = ""
			} else {
				out[k] = "[REDACTED]"
			}
			continue
		}
		out[k] = v
	}
	return out
}

func (e *Engine) syncMetaTagWritability(source, group string, metas map[string]map[string]any) {
	var parsed map[string]bool
	for tag, meta := range metas {
		if w, ok := ParseTagWritableMeta(meta); ok {
			if parsed == nil {
				parsed = make(map[string]bool)
			}
			parsed[tag] = w
		}
	}
	if len(parsed) == 0 {
		return
	}
	// Fast path under read lock: skip write lock if nothing changed.
	e.mu.RLock()
	changed := false
	for tag, w := range parsed {
		tk := tagPolicyKey{source: source, group: group, tag: tag}
		if cur, ok := e.metaTagWritable[tk]; !ok || cur != w {
			changed = true
			break
		}
	}
	e.mu.RUnlock()
	if !changed {
		return
	}
	e.mu.Lock()
	for tag, w := range parsed {
		e.metaTagWritable[tagPolicyKey{source: source, group: group, tag: tag}] = w
	}
	e.mu.Unlock()
}

func (e *Engine) dispatchWrite(req WriteRequest) error {
	req.Source = strings.TrimSpace(req.Source)
	req.Group = strings.TrimSpace(req.Group)
	req.Tag = strings.TrimSpace(req.Tag)
	if req.Source == "" || req.Group == "" || req.Tag == "" {
		return fmt.Errorf("%w: node, group, and tag are required", ErrInvalidArgument)
	}
	var startNano int64
	traced := e.otel != nil && e.otel.shouldTraceControl()
	if traced {
		startNano = time.Now().UnixNano()
	}

	e.mu.RLock()
	fn := e.sourceWriteHandlers[req.Source]
	if fn == nil {
		fn = e.writeHandler
	}
	writable := false
	if fn != nil {
		writable = e.isTagWritableLocked(req.Source, req.Group, req.Tag)
	}
	e.mu.RUnlock()

	var err error
	if fn == nil {
		err = fmt.Errorf("%w: %s", ErrWriteNotSupported, req.Source)
	} else if !writable {
		err = fmt.Errorf("%w: %s.%s.%s", ErrTagNotWritable, req.Source, req.Group, req.Tag)
	} else {
		err = fn(req)
	}

	if traced {
		errMsg := ""
		if err != nil {
			errMsg = err.Error()
		}
		e.otel.emit(TraceSpan{
			Name:          "northbound.write",
			Kind:          2, // Server
			StartTimeUnix: startNano,
			EndTimeUnix:   time.Now().UnixNano(),
			Attributes: map[string]any{
				"nb.app":    req.App,
				"nb.source": req.Source,
				"nb.group":  req.Group,
				"nb.tag":    req.Tag,
			},
			ErrorMessage: errMsg,
		})
	}
	return err
}

// ReadLatest returns a cloned snapshot of the most recent DataFrame published for (source, group).
// Returns (zero, false) if no data has been published for that source/group yet.
func (e *Engine) ReadLatest(source, group string) (DataFrame, bool) {
	e.latestMu.RLock()
	f, ok := e.lastFrames[routeKey{source: strings.TrimSpace(source), group: strings.TrimSpace(group)}]
	e.latestMu.RUnlock()
	if !ok {
		return DataFrame{}, false
	}
	return cloneDataFrame(f), true
}

// WriteTag dispatches a reverse-control write request through the same per-source -> global
// WriteHandler routing and tag-level write policy used by northbound plugins
// (MQTT, MQTT v2, Sparkplug B, OPC UA, WebSocket).
func (e *Engine) WriteTag(req WriteRequest) error {
	if req.App == "" {
		req.App = "http-api"
	}
	return e.dispatchWrite(req)
}

// WriteErrorCode maps a reverse-control write error to EMQX Neuron's canonical numeric error code:
//   - 0: success
//   - 1002: invalid argument (NEU_ERR_BODY_IS_WRONG)
//   - 2012: read-only / write not allowed (NEU_ERR_PLUGIN_TAG_NOT_ALLOW_WRITE)
//   - 1001: internal error (NEU_ERR_EINTERNAL)
func WriteErrorCode(err error) int {
	switch {
	case err == nil:
		return 0
	case errors.Is(err, ErrInvalidArgument):
		return 1002
	case errors.Is(err, ErrWriteNotSupported), errors.Is(err, ErrTagNotWritable):
		return 2012
	default:
		return 1001
	}
}

// SourceHandle represents a lightweight upstream southbound source bound to the Engine,
// providing per-source group registration, real-time link/running state reporting,
// per-source reverse write routing, and ergonomic Publish helpers.
type SourceHandle struct {
	engine *Engine
	name   string
}

// Source returns a handle for an upstream source. If the source has not been registered yet,
// it is created in (LinkStateDisconnected, RunningStateReady) so the caller can drive its
// real connection/running lifecycle via SetState.
func (e *Engine) Source(name string) *SourceHandle {
	name = strings.TrimSpace(name)
	if name == "" {
		return &SourceHandle{engine: e}
	}
	e.mu.Lock()
	if e.sources[name] == nil {
		e.sources[name] = make(map[string]struct{})
	}
	if _, ok := e.sourceStates[name]; !ok {
		e.sourceStates[name] = sourceState{
			link:    LinkStateDisconnected,
			running: RunningStateReady,
		}
	}
	e.mu.Unlock()
	return &SourceHandle{engine: e, name: name}
}

// EmbedSource registers an embedded in-process source (such as an existing Go parser or
// real-time memory channel) and defaults it to always online & running
// (LinkStateConnected, RunningStateRunning).
func (e *Engine) EmbedSource(name string, groups ...string) *SourceHandle {
	name = strings.TrimSpace(name)
	if name == "" {
		return &SourceHandle{engine: e}
	}
	e.RegisterSource(name, groups...)
	e.SetSourceState(name, LinkStateConnected, RunningStateRunning)
	return &SourceHandle{engine: e, name: name}
}

// Name returns the source name.
func (s *SourceHandle) Name() string { return s.name }

// RegisterGroups adds one or more groups under this source.
func (s *SourceHandle) RegisterGroups(groups ...string) *SourceHandle {
	if s.name == "" {
		return s
	}
	s.engine.mu.Lock()
	if s.engine.sources[s.name] == nil {
		s.engine.sources[s.name] = make(map[string]struct{})
	}
	for _, g := range groups {
		g = strings.TrimSpace(g)
		if g != "" {
			s.engine.sources[s.name][g] = struct{}{}
		}
	}
	s.engine.mu.Unlock()
	return s
}

// SetState updates this source's live link and running state and notifies northbound
// plugins implementing SourceStateObserver (e.g., MQTT V2 retained device state).
func (s *SourceHandle) SetState(link LinkState, running RunningState) *SourceHandle {
	if s.name != "" {
		s.engine.SetSourceState(s.name, link, running)
	}
	return s
}

// State returns this source's current (LinkState, RunningState).
func (s *SourceHandle) State() (LinkState, RunningState) {
	return s.engine.GetSourceState(s.name)
}

// SetProperties sets static device-level metadata properties for this source
// (for example gateway_id, location, model), exposed via ${properties} and
// ${properties[key]} in MQTT v2 templates and merged into retained device state.
func (s *SourceHandle) SetProperties(props map[string]any) *SourceHandle {
	if s.name != "" {
		s.engine.SetSourceProperties(s.name, props)
	}
	return s
}

// Properties returns a shallow copy of this source's device properties.
func (s *SourceHandle) Properties() map[string]any {
	return s.engine.GetSourceProperties(s.name)
}

// SetPlugin sets the southbound protocol/driver display name for this source
// (for example "Modbus TCP"). It is exposed by NeuronEX-compatible node listing
// and used as the rule protocol tag.
func (s *SourceHandle) SetPlugin(plugin string) *SourceHandle {
	if s.name != "" {
		s.engine.SetSourcePlugin(s.name, plugin)
	}
	return s
}

// SetGroupInterval sets the sampling interval (milliseconds) for one group under
// this source, used by NeuronEX-compatible group listing metadata.
func (s *SourceHandle) SetGroupInterval(group string, intervalMs int) *SourceHandle {
	if s.name != "" {
		s.engine.SetGroupInterval(s.name, group, intervalMs)
	}
	return s
}

// SetTagMeta registers/updates tag metadata for one group under this source.
func (s *SourceHandle) SetTagMeta(group string, tags ...TagMeta) *SourceHandle {
	if s.name != "" {
		s.engine.SetTagMeta(s.name, group, tags...)
	}
	return s
}

// OnWrite binds a per-source reverse-control write handler.
func (s *SourceHandle) OnWrite(fn WriteHandler) *SourceHandle {
	if s.name != "" {
		s.engine.OnSourceWrite(s.name, fn)
	}
	return s
}

// SetWritableTags declares the allowlist of writable tags for the specified group under this source.
func (s *SourceHandle) SetWritableTags(group string, tags ...string) *SourceHandle {
	if s.name != "" {
		s.engine.SetWritableTags(s.name, group, tags...)
	}
	return s
}

// SetTagWritable explicitly marks a single tag under this source/group as writable or read-only.
func (s *SourceHandle) SetTagWritable(group, tag string, writable bool) *SourceHandle {
	if s.name != "" {
		s.engine.SetTagWritable(s.name, group, tag, writable)
	}
	return s
}

// Publish pushes real-time tag values for the specified group under this source.
func (s *SourceHandle) Publish(group string, values map[string]any) {
	if s.name == "" {
		return
	}
	s.engine.PublishValues(s.name, group, values)
}

// PublishFrame pushes a full DataFrame under this source.
func (s *SourceHandle) PublishFrame(frame DataFrame) {
	if s.name == "" {
		return
	}
	frame.Source = s.name
	s.engine.Publish(frame)
}

// Writer returns a pre-bound SourceWriter for (this source, group).
func (s *SourceHandle) Writer(group string) *SourceWriter {
	return s.engine.Writer(s.name, group)
}

// SetSourceState updates an upstream source's live (LinkState, RunningState) and notifies
// all running northbound plugins that implement SourceStateObserver.
func (e *Engine) SetSourceState(source string, link LinkState, running RunningState) {
	source = strings.TrimSpace(source)
	if source == "" {
		return
	}
	e.mu.Lock()
	if e.sources[source] == nil {
		e.sources[source] = make(map[string]struct{})
	}
	prev, existed := e.sourceStates[source]
	next := sourceState{link: link, running: running}
	e.sourceStates[source] = next

	var observers []SourceStateObserver
	if !existed || prev != next {
		for _, rt := range e.nodes {
			if rt.running == RunningStateRunning {
				if obs, ok := rt.instance.(SourceStateObserver); ok {
					observers = append(observers, obs)
				}
			}
		}
	}
	e.mu.Unlock()

	for _, obs := range observers {
		obs.OnSourceStateChanged(source, link, running)
	}
}

// GetSourceState returns the current (LinkState, RunningState) for an upstream source.
// Sources without an explicit state default to (LinkStateConnected, RunningStateRunning).
func (e *Engine) GetSourceState(source string) (LinkState, RunningState) {
	e.mu.RLock()
	st, ok := e.sourceStates[source]
	e.mu.RUnlock()
	if !ok {
		return LinkStateConnected, RunningStateRunning
	}
	return st.link, st.running
}

// SetSourceProperties sets device-level properties for an upstream source and notifies
// all running northbound plugins implementing SourcePropertiesObserver.
func (e *Engine) SetSourceProperties(source string, props map[string]any) {
	source = strings.TrimSpace(source)
	if source == "" {
		return
	}
	var cp map[string]any
	if len(props) > 0 {
		cp = cloneAnyMap(props)
	}
	e.mu.Lock()
	if e.sources[source] == nil {
		e.sources[source] = make(map[string]struct{})
	}
	if cp == nil {
		delete(e.sourceProperties, source)
	} else {
		e.sourceProperties[source] = cp
	}
	var observers []SourcePropertiesObserver
	for _, rt := range e.nodes {
		if rt.running == RunningStateRunning {
			if obs, ok := rt.instance.(SourcePropertiesObserver); ok {
				observers = append(observers, obs)
			}
		}
	}
	e.mu.Unlock()

	for _, obs := range observers {
		obs.OnSourcePropertiesChanged(source, cloneAnyMap(cp))
	}
}

// GetSourceProperties returns a cloned copy of the device-level properties for a source,
// merging engine-stored properties with any dynamic catalogFn properties.
func (e *Engine) GetSourceProperties(source string) map[string]any {
	e.mu.RLock()
	stored := e.sourceProperties[source]
	var out map[string]any
	if len(stored) > 0 {
		out = cloneAnyMap(stored)
	}
	catalogFn := e.catalogFn
	e.mu.RUnlock()

	if catalogFn != nil {
		for _, sm := range catalogFn() {
			if sm.Name == source && len(sm.Properties) > 0 {
				if out == nil {
					out = cloneAnyMap(sm.Properties)
				} else {
					for k, v := range sm.Properties {
						if _, exists := out[k]; !exists {
							out[k] = v
						}
					}
				}
				break
			}
		}
	}
	return out
}

// SetSourcePlugin sets the southbound protocol/driver display name for a source
// (e.g. "Modbus TCP"). Passing an empty plugin clears the override.
func (e *Engine) SetSourcePlugin(source, plugin string) {
	source = strings.TrimSpace(source)
	if source == "" {
		return
	}
	plugin = strings.TrimSpace(plugin)
	e.mu.Lock()
	if plugin == "" {
		delete(e.sourcePlugins, source)
	} else {
		e.sourcePlugins[source] = plugin
	}
	e.mu.Unlock()
}

// GetSourcePlugin returns the registered plugin/protocol display name for a source.
func (e *Engine) GetSourcePlugin(source string) string {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.sourcePlugins[source]
}

// SetGroupInterval sets a group's sampling interval in milliseconds. Non-positive
// values remove the override (consumers fall back to their default interval).
func (e *Engine) SetGroupInterval(source, group string, intervalMs int) {
	source = strings.TrimSpace(source)
	group = strings.TrimSpace(group)
	if source == "" || group == "" {
		return
	}
	e.mu.Lock()
	if intervalMs <= 0 {
		delete(e.groupIntervals, routeKey{source: source, group: group})
	} else {
		e.groupIntervals[routeKey{source: source, group: group}] = intervalMs
	}
	e.mu.Unlock()
}

// GetGroupInterval returns the configured sampling interval (ms) for (source, group).
func (e *Engine) GetGroupInterval(source, group string) (int, bool) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	ms, ok := e.groupIntervals[routeKey{source: source, group: group}]
	return ms, ok
}

// SetTagMeta registers or updates static metadata for one or more tags under
// (source, group), keyed by tag name. Missing tag type/attribute defaults are
// filled with AUTO and READ|SUBSCRIBE respectively.
func (e *Engine) SetTagMeta(source, group string, tags ...TagMeta) {
	source = strings.TrimSpace(source)
	group = strings.TrimSpace(group)
	if source == "" || group == "" {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	rk := routeKey{source: source, group: group}
	if e.tagMetas[rk] == nil {
		e.tagMetas[rk] = make(map[string]TagMeta)
	}
	for _, tm := range tags {
		tm.Name = strings.TrimSpace(tm.Name)
		if tm.Name == "" {
			continue
		}
		if tm.Attribute == 0 {
			tm.Attribute = int(TagAttrRead | TagAttrSubscribe)
		}
		if tm.ResolvedType == 0 {
			tm.ResolvedType = tm.Type
		}
		e.tagMetas[rk][tm.Name] = tm
	}
}

// ClearTagMeta removes all registered tags or a single tag when tag is non-empty.
func (e *Engine) ClearTagMeta(source, group, tag string) {
	rk := routeKey{source: strings.TrimSpace(source), group: strings.TrimSpace(group)}
	if rk.source == "" || rk.group == "" {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if tag == "" {
		delete(e.tagMetas, rk)
		return
	}
	if m := e.tagMetas[rk]; m != nil {
		delete(m, strings.TrimSpace(tag))
		if len(m) == 0 {
			delete(e.tagMetas, rk)
		}
	}
}

// ListTagMeta returns registered tag metadata for (source, group), sorted by tag name.
// When none were registered, it derives tag names and inferred Neuron type codes from
// the latest DataFrame (values/errors/metas) so NeuronEX compatibility layers still work.
func (e *Engine) ListTagMeta(source, group string) []TagMeta {
	rk := routeKey{source: strings.TrimSpace(source), group: strings.TrimSpace(group)}
	e.mu.RLock()
	stored := e.tagMetas[rk]
	out := make([]TagMeta, 0, len(stored))
	for _, tm := range stored {
		out = append(out, tm)
	}
	e.mu.RUnlock()
	if len(out) > 0 {
		sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
		return out
	}

	// Fallback: infer from latest DataFrame.
	frame, ok := e.ReadLatest(source, group)
	if !ok {
		return []TagMeta{}
	}
	seen := make(map[string]TagMeta)
	for name, v := range frame.Values {
		tp := InferTagType(v)
		seen[name] = TagMeta{Name: name, Type: tp, ResolvedType: tp, Attribute: int(TagAttrRead | TagAttrSubscribe)}
	}
	for name, code := range frame.Errors {
		if _, exists := seen[name]; !exists {
			seen[name] = TagMeta{Name: name, Type: TagTypeAuto, ResolvedType: TagTypeAuto, Attribute: int(TagAttrRead | TagAttrSubscribe), Description: fmt.Sprintf("error:%d", code)}
		}
	}
	for _, tm := range seen {
		out = append(out, tm)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// GetTagMeta returns metadata for one tag if registered or currently observed.
func (e *Engine) GetTagMeta(source, group, tag string) (TagMeta, bool) {
	for _, tm := range e.ListTagMeta(source, group) {
		if tm.Name == tag {
			return tm, true
		}
	}
	return TagMeta{}, false
}

// InferTagType maps a Go runtime value to a Neuron tag type code.
func InferTagType(v any) int {
	switch v.(type) {
	case bool:
		return TagTypeBool
	case int8:
		return TagTypeInt8
	case uint8:
		return TagTypeUint8
	case int16:
		return TagTypeInt16
	case uint16:
		return TagTypeUint16
	case int32:
		return TagTypeInt32
	case uint32:
		return TagTypeUint32
	case int, int64:
		return TagTypeInt64
	case uint, uint64:
		return TagTypeUint64
	case float32:
		return TagTypeFloat
	case float64:
		return TagTypeDouble
	case string:
		return TagTypeString
	case []byte:
		return TagTypeBytes
	default:
		return TagTypeAuto
	}
}

// RegisterSource registers an upstream source and one or more groups so they appear in the UI subscription dropdowns.
func (e *Engine) RegisterSource(source string, groups ...string) {
	source = strings.TrimSpace(source)
	if source == "" {
		return
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.sources[source] == nil {
		e.sources[source] = make(map[string]struct{})
	}
	if _, ok := e.sourceStates[source]; !ok {
		e.sourceStates[source] = sourceState{
			link:    LinkStateConnected,
			running: RunningStateRunning,
		}
	}
	for _, g := range groups {
		g = strings.TrimSpace(g)
		if g != "" {
			e.sources[source][g] = struct{}{}
		}
	}
}

// UnregisterSource removes an upstream source from the static catalog.
func (e *Engine) UnregisterSource(source string) {
	e.mu.Lock()
	defer e.mu.Unlock()
	delete(e.sources, source)
	delete(e.sourceStates, source)
	delete(e.sourceProperties, source)
	delete(e.sourcePlugins, source)
	delete(e.sourceWriteHandlers, source)
	for rk := range e.writableTagAllowlist {
		if rk.source == source {
			delete(e.writableTagAllowlist, rk)
		}
	}
	for rk := range e.groupIntervals {
		if rk.source == source {
			delete(e.groupIntervals, rk)
		}
	}
	for rk := range e.tagMetas {
		if rk.source == source {
			delete(e.tagMetas, rk)
		}
	}
	for tk := range e.tagWritable {
		if tk.source == source {
			delete(e.tagWritable, tk)
		}
	}
	for tk := range e.metaTagWritable {
		if tk.source == source {
			delete(e.metaTagWritable, tk)
		}
	}
}

// ListSources returns the merged upstream catalog (registered sources + dynamic catalogFn).
func (e *Engine) ListSources() []SourceMeta {
	e.mu.RLock()
	merged := make(map[string]map[string]struct{}, len(e.sources))
	states := make(map[string]sourceState, len(e.sourceStates))
	props := make(map[string]map[string]any, len(e.sourceProperties))
	plugins := make(map[string]string, len(e.sourcePlugins))
	for src, grps := range e.sources {
		cp := make(map[string]struct{}, len(grps))
		for g := range grps {
			cp[g] = struct{}{}
		}
		merged[src] = cp
	}
	maps.Copy(states, e.sourceStates)
	maps.Copy(plugins, e.sourcePlugins)
	for src, p := range e.sourceProperties {
		if len(p) > 0 {
			props[src] = cloneAnyMap(p)
		}
	}
	catalogFn := e.catalogFn
	e.mu.RUnlock()

	if catalogFn != nil {
		for _, sm := range catalogFn() {
			if sm.Name == "" {
				continue
			}
			if merged[sm.Name] == nil {
				merged[sm.Name] = make(map[string]struct{})
			}
			for _, g := range sm.Groups {
				if g != "" {
					merged[sm.Name][g] = struct{}{}
				}
			}
			if plugins[sm.Name] == "" && sm.Plugin != "" {
				plugins[sm.Name] = sm.Plugin
			}
			if _, ok := states[sm.Name]; !ok && (sm.Link != 0 || sm.Running != 0) {
				states[sm.Name] = sourceState{link: sm.Link, running: sm.Running}
			}
			if len(sm.Properties) > 0 {
				if props[sm.Name] == nil {
					props[sm.Name] = cloneAnyMap(sm.Properties)
				} else {
					for k, v := range sm.Properties {
						if _, exists := props[sm.Name][k]; !exists {
							props[sm.Name][k] = v
						}
					}
				}
			}
		}
	}

	out := make([]SourceMeta, 0, len(merged))
	for src, grps := range merged {
		list := make([]string, 0, len(grps))
		for g := range grps {
			list = append(list, g)
		}
		sort.Strings(list)
		st, ok := states[src]
		if !ok {
			st = sourceState{link: LinkStateConnected, running: RunningStateRunning}
		}
		out = append(out, SourceMeta{
			Name:       src,
			Groups:     list,
			Plugin:     plugins[src],
			Link:       st.link,
			Running:    st.running,
			Properties: props[src],
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

// ListSourceGroups returns the available group names for a given source.
func (e *Engine) ListSourceGroups(source string) []string {
	for _, s := range e.ListSources() {
		if s.Name == source {
			return s.Groups
		}
	}
	return []string{}
}

// PublishValues is a convenience wrapper around Publish for pushing key-value tag data.
func (e *Engine) PublishValues(source, group string, values map[string]any) {
	e.Publish(DataFrame{
		Source:    source,
		Group:     group,
		Timestamp: time.Now(),
		Values:    values,
	})
}

// Publish fans out a real-time DataFrame to all running northbound apps subscribed to (frame.Source, frame.Group).
// It automatically isolates NaN/Inf values into Errors, validates timestamps, runs any custom FrameSanitizer,
// and is thread-safe and strictly non-blocking so slow/offline northbound brokers never stall the host app.
func (e *Engine) Publish(frame DataFrame) {
	if frame.Source == "" || frame.Group == "" {
		return
	}
	frame = DefaultSanitizeFrame(frame)
	if e.frameSanitizer != nil {
		var keep bool
		frame, keep = e.frameSanitizer(frame)
		if !keep {
			return
		}
	}

	rk := routeKey{source: frame.Source, group: frame.Group}
	safeFrame := cloneDataFrame(frame)

	if len(safeFrame.Metas) > 0 {
		e.syncMetaTagWritability(safeFrame.Source, safeFrame.Group, safeFrame.Metas)
	}

	e.latestMu.Lock()
	prevFrame, hasPrev := e.lastFrames[rk]
	e.lastFrames[rk] = safeFrame
	e.latestMu.Unlock()

	// Original Neuron report-on-change semantics (NEU_ATTRIBUTE_SUBSCRIBE = 4):
	// tags marked with subscribe attribute are omitted from fan-out when unchanged.
	outboundFrame, hasOutbound := filterSubscribeChanged(prevFrame, hasPrev, safeFrame)
	if !hasOutbound {
		return
	}

	e.mu.RLock()
	needDiscover := false
	if e.autoDiscover {
		if grps, ok := e.sources[frame.Source]; !ok {
			needDiscover = true
		} else if _, ok := grps[frame.Group]; !ok {
			needDiscover = true
		}
	}

	subs := e.routes[rk]
	if len(subs) == 0 {
		e.mu.RUnlock()
		if needDiscover {
			e.RegisterSource(frame.Source, frame.Group)
		}
		return
	}

	type target struct {
		rt  *appRuntime
		sub Subscription
	}
	targets := make([]target, 0, len(subs))
	for appName, sub := range subs {
		rt, ok := e.nodes[appName]
		if !ok || rt.running != RunningStateRunning || rt.queue == nil {
			continue
		}
		targets = append(targets, target{rt: rt, sub: sub})
	}
	e.mu.RUnlock()

	if needDiscover {
		e.RegisterSource(frame.Source, frame.Group)
	}
	if len(targets) == 0 {
		return
	}

	var traceID, parentSpanID string
	if e.otel != nil && e.otel.shouldTraceData() {
		startNano := time.Now().UnixNano()
		traceID = newRandomHex(16)
		parentSpanID = newRandomHex(8)
		e.otel.emit(TraceSpan{
			TraceID:       traceID,
			SpanID:        parentSpanID,
			Name:          "northbound.publish",
			Kind:          4, // Producer
			StartTimeUnix: startNano,
			EndTimeUnix:   time.Now().UnixNano(),
			Attributes: map[string]any{
				"nb.source":  outboundFrame.Source,
				"nb.group":   outboundFrame.Group,
				"nb.tags":    len(outboundFrame.Values),
				"nb.targets": len(targets),
			},
		})
	}

	for _, t := range targets {
		t.rt.enqueue(queuedDelivery{
			frame:        outboundFrame,
			sub:          t.sub,
			traceID:      traceID,
			parentSpanID: parentSpanID,
		})
	}
}

// SourceWriter is a pre-bound helper for pushing frames to a fixed (Source, Group).
type SourceWriter struct {
	engine *Engine
	source string
	group  string
}

// Writer returns a lightweight SourceWriter bound to (source, group) and registers the source automatically.
func (e *Engine) Writer(source, group string) *SourceWriter {
	e.RegisterSource(source, group)
	return &SourceWriter{engine: e, source: source, group: group}
}

func (w *SourceWriter) Push(values map[string]any) {
	w.engine.PublishValues(w.source, w.group, values)
}

func (w *SourceWriter) PushFrame(frame DataFrame) {
	frame.Source = w.source
	frame.Group = w.group
	w.engine.Publish(frame)
}

func (rt *appRuntime) enqueue(item queuedDelivery) {
	rt.metrics.transDataTotal.Add(1)
	select {
	case rt.queue <- item:
		return
	default:
	}

	if rt.policy == BackpressureDropOldest {
		select {
		case <-rt.queue:
			rt.metrics.droppedMsgsTotal.Add(1)
		default:
		}
		select {
		case rt.queue <- item:
		default:
			rt.metrics.droppedMsgsTotal.Add(1)
		}
		return
	}
	rt.metrics.droppedMsgsTotal.Add(1)
}

func (e *Engine) startNodeLocked(rt *appRuntime) error {
	if !rt.configured {
		return ErrNodeNotConfigured
	}
	if rt.running == RunningStateRunning {
		return nil
	}

	ctx, cancel := context.WithCancel(context.Background())
	if err := rt.instance.Start(ctx); err != nil {
		cancel()
		return err
	}

	rt.queue = make(chan queuedDelivery, rt.queueSize)
	rt.cancel = cancel
	rt.running = RunningStateRunning
	rt.link.Store(int32(rt.instance.LinkState()))

	if obs, ok := rt.instance.(SubscriptionObserver); ok {
		subs := e.snapshotSubscriptionsLocked(rt.name)
		obs.OnSubscriptionsChanged(subs)
	}

	q := rt.queue
	rt.wg.Add(1)
	go func() {
		defer rt.wg.Done()
		sampleTicker := time.NewTicker(time.Second)
		defer sampleTicker.Stop()

		prevMsgs := rt.metrics.sendMsgsTotal.Load()
		prevErrs := rt.metrics.sendErrorsTotal.Load()
		prevBytes := rt.metrics.sendBytesTotal.Load()

		for {
			select {
			case <-ctx.Done():
				return
			case <-sampleTicker.C:
				curMsgs := rt.metrics.sendMsgsTotal.Load()
				curErrs := rt.metrics.sendErrorsTotal.Load()
				curBytes := rt.metrics.sendBytesTotal.Load()
				cached := len(q)
				if extra := rt.instance.ExtraMetrics(); len(extra) > 0 {
					for _, em := range extra {
						if em.Key == "cached_msgs_num" {
							if v, ok := em.Value.(int); ok {
								cached = v
							}
						}
					}
				}
				rt.recordMetricSample(MetricPoint{
					Timestamp:  time.Now().UnixMilli(),
					MsgRate:    float64(max(0, curMsgs-prevMsgs)),
					ErrRate:    float64(max(0, curErrs-prevErrs)),
					ByteRate:   float64(max(0, curBytes-prevBytes)),
					CachedMsgs: cached,
					TotalMsgs:  curMsgs,
					TotalErrs:  curErrs,
					TotalBytes: curBytes,
				})
				prevMsgs, prevErrs, prevBytes = curMsgs, curErrs, curBytes
			case item := <-q:
				var dispatchStart int64
				publishCtx := ctx
				if item.traceID != "" {
					dispatchStart = time.Now().UnixNano()
					if traceID, ok := traceIDFromHex(item.traceID); ok {
						publishCtx = WithTraceID(ctx, traceID)
					}
				}
				err := rt.instance.Publish(publishCtx, item.frame, item.sub)
				if err != nil {
					rt.metrics.sendErrorsTotal.Add(1)
				} else {
					rt.metrics.sendMsgsTotal.Add(1)
				}
				if item.traceID != "" && e.otel != nil {
					errMsg := ""
					if err != nil {
						errMsg = err.Error()
					}
					e.otel.emit(TraceSpan{
						TraceID:       item.traceID,
						ParentSpanID:  item.parentSpanID,
						Name:          "northbound.dispatch",
						Kind:          3, // Client
						StartTimeUnix: dispatchStart,
						EndTimeUnix:   time.Now().UnixNano(),
						Attributes: map[string]any{
							"nb.app":    rt.name,
							"nb.plugin": rt.pluginName,
							"nb.source": item.frame.Source,
							"nb.group":  item.frame.Group,
						},
						ErrorMessage: errMsg,
					})
				}
			}
		}
	}()
	return nil
}

func (e *Engine) stopNodeLocked(rt *appRuntime) error {
	if rt.running != RunningStateRunning {
		if rt.configured {
			rt.running = RunningStateStopped
		}
		return nil
	}
	cancel := rt.cancel
	rt.cancel = nil
	rt.running = RunningStateStopped
	rt.link.Store(int32(LinkStateDisconnected))

	if cancel != nil {
		cancel()
	}
	rt.wg.Wait()
	return rt.instance.Stop()
}

// --- Management APIs (used by Huma handlers & programmatic Go callers) ---

func (e *Engine) ListPlugins() []PluginMeta {
	e.mu.RLock()
	defer e.mu.RUnlock()
	out := make([]PluginMeta, 0, len(e.plugins))
	for _, p := range e.plugins {
		out = append(out, p.Meta())
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func (e *Engine) GetPluginSchema(nameOrSchema string) ([]SchemaField, error) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	for _, p := range e.plugins {
		m := p.Meta()
		if m.Name == nameOrSchema || m.SchemaName == nameOrSchema {
			return ExpandSchemaDefaults(p.Schema()), nil
		}
	}
	return nil, ErrPluginNotFound
}

func (e *Engine) ListNodes() []NodeInfo {
	e.mu.RLock()
	defer e.mu.RUnlock()
	out := make([]NodeInfo, 0, len(e.nodes))
	for _, rt := range e.nodes {
		out = append(out, e.nodeInfoLocked(rt))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out
}

func (e *Engine) GetNode(name string) (NodeInfo, error) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	rt, ok := e.nodes[name]
	if !ok {
		return NodeInfo{}, ErrNodeNotFound
	}
	return e.nodeInfoLocked(rt), nil
}

func (e *Engine) nodeInfoLocked(rt *appRuntime) NodeInfo {
	m := rt.plugin.Meta()
	link := LinkState(rt.link.Load())
	if rt.running == RunningStateRunning {
		link = rt.instance.LinkState()
	}
	return NodeInfo{
		Name:              rt.name,
		Plugin:            m.Name,
		SchemaName:        m.SchemaName,
		PluginKind:        m.Kind,
		Single:            m.Single,
		Running:           rt.running,
		Link:              link,
		LogLevel:          rt.logLevel,
		SupportsTopic:     m.SupportsTopic,
		SupportsBatchSub:  m.SupportsBatchSub,
		SubscriptionCount: len(e.subscriptions[rt.name]),
	}
}

func (e *Engine) CreateNode(name, pluginName string) (NodeInfo, error) {
	name = strings.TrimSpace(name)
	pluginName = strings.TrimSpace(pluginName)
	if name == "" || pluginName == "" {
		return NodeInfo{}, fmt.Errorf("%w: name and plugin are required", ErrInvalidArgument)
	}

	e.mu.Lock()
	if _, exists := e.nodes[name]; exists {
		e.mu.Unlock()
		return NodeInfo{}, ErrNodeExists
	}
	p, ok := e.plugins[pluginName]
	if !ok {
		e.mu.Unlock()
		return NodeInfo{}, ErrPluginNotFound
	}
	if p.Meta().Single {
		e.mu.Unlock()
		return NodeInfo{}, ErrNodeNotAllowModify
	}
	rt := e.newAppRuntime(name, p)
	e.nodes[name] = rt
	e.subscriptions[name] = make(map[routeKey]Subscription)
	if err := e.persistLocked(); err != nil {
		e.mu.Unlock()
		return NodeInfo{}, err
	}
	info := e.nodeInfoLocked(rt)
	e.mu.Unlock()
	e.emitAuditEvent("/node/add", map[string]any{"name": name, "plugin": pluginName})
	return info, nil
}

func (e *Engine) RenameNode(oldName, newName string) (NodeInfo, error) {
	newName = strings.TrimSpace(newName)
	if oldName == "" || newName == "" {
		return NodeInfo{}, fmt.Errorf("%w: names cannot be empty", ErrInvalidArgument)
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	rt, ok := e.nodes[oldName]
	if !ok {
		return NodeInfo{}, ErrNodeNotFound
	}
	if rt.plugin.Meta().Single {
		return NodeInfo{}, ErrNodeNotAllowModify
	}
	if oldName == newName {
		return e.nodeInfoLocked(rt), nil
	}
	if _, exists := e.nodes[newName]; exists {
		return NodeInfo{}, ErrNodeExists
	}

	delete(e.nodes, oldName)
	rt.name = newName
	e.nodes[newName] = rt

	oldSubs := e.subscriptions[oldName]
	delete(e.subscriptions, oldName)
	newSubs := make(map[routeKey]Subscription, len(oldSubs))
	for rk, sub := range oldSubs {
		sub.App = newName
		newSubs[rk] = sub
		if e.routes[rk] != nil {
			delete(e.routes[rk], oldName)
			e.routes[rk][newName] = sub
		}
	}
	e.subscriptions[newName] = newSubs

	if err := e.persistLocked(); err != nil {
		return NodeInfo{}, err
	}
	return e.nodeInfoLocked(rt), nil
}

func (e *Engine) DeleteNode(name string) error {
	e.mu.Lock()
	rt, ok := e.nodes[name]
	if !ok {
		e.mu.Unlock()
		return ErrNodeNotFound
	}
	if rt.plugin.Meta().Single {
		e.mu.Unlock()
		return ErrNodeNotAllowModify
	}
	_ = e.stopNodeLocked(rt)
	delete(e.nodes, name)

	for rk := range e.subscriptions[name] {
		if e.routes[rk] != nil {
			delete(e.routes[rk], name)
			if len(e.routes[rk]) == 0 {
				delete(e.routes, rk)
			}
		}
	}
	delete(e.subscriptions, name)
	err := e.persistLocked()
	e.mu.Unlock()
	if err != nil {
		return err
	}
	e.emitAuditEvent("/node/delete", map[string]any{"name": name})
	return nil
}

func (e *Engine) GetNodeSetting(name string) (map[string]any, bool, error) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	rt, ok := e.nodes[name]
	if !ok {
		return nil, false, ErrNodeNotFound
	}
	if !rt.configured {
		return map[string]any{}, false, nil
	}
	return cloneAnyMap(rt.params), true, nil
}

func (e *Engine) SetNodeSetting(name string, params map[string]any) error {
	e.mu.Lock()
	rt, ok := e.nodes[name]
	if !ok {
		e.mu.Unlock()
		return ErrNodeNotFound
	}
	if params == nil {
		params = map[string]any{}
	}
	wasRunning := rt.running == RunningStateRunning
	if wasRunning {
		_ = e.stopNodeLocked(rt)
	}
	if err := rt.instance.ApplyConfig(cloneAnyMap(params)); err != nil {
		e.mu.Unlock()
		return err
	}
	rt.params = cloneAnyMap(params)
	rt.configured = true
	if rt.running == RunningStateInit {
		rt.running = RunningStateReady
	}
	// Match Neuron UX: submitting config starts the app if it was newly configured or previously running.
	var startErr error
	if wasRunning || rt.running == RunningStateReady {
		if err := e.startNodeLocked(rt); err != nil {
			// Keep configuration saved even if listener port is busy or broker is unreachable,
			// but surface the start failure to callers via ErrStartFailed.
			rt.running = RunningStateReady
			startErr = err
		}
	}
	if err := e.persistLocked(); err != nil {
		e.mu.Unlock()
		return err
	}
	savedParams := RedactSecretParams(rt.params)
	e.mu.Unlock()
	e.emitAuditEvent("/node/setting", map[string]any{"node": name, "params": savedParams})
	if startErr != nil {
		return fmt.Errorf("%w: %v", ErrStartFailed, startErr)
	}
	return nil
}

func (e *Engine) ControlNode(name string, start bool) (NodeStateSnapshot, error) {
	e.mu.Lock()
	rt, ok := e.nodes[name]
	if !ok {
		e.mu.Unlock()
		return NodeStateSnapshot{}, ErrNodeNotFound
	}
	var err error
	if start {
		err = e.startNodeLocked(rt)
	} else {
		err = e.stopNodeLocked(rt)
	}
	if err != nil {
		e.mu.Unlock()
		return NodeStateSnapshot{}, err
	}
	if err := e.persistLocked(); err != nil {
		e.mu.Unlock()
		return NodeStateSnapshot{}, err
	}
	snap := NodeStateSnapshot{
		Node:    rt.name,
		Running: rt.running,
		Link:    rt.instance.LinkState(),
	}
	e.mu.Unlock()
	cmd := 1 // NEU_NODE_CTL_STOP
	if start {
		cmd = 0 // NEU_NODE_CTL_START
	}
	e.emitAuditEvent("/node/ctl", map[string]any{"node": name, "cmd": cmd})
	return snap, nil
}

func (e *Engine) GetNodeStates() []NodeStateSnapshot {
	e.mu.RLock()
	defer e.mu.RUnlock()
	out := make([]NodeStateSnapshot, 0, len(e.nodes))
	for _, rt := range e.nodes {
		link := LinkState(rt.link.Load())
		if rt.running == RunningStateRunning {
			link = rt.instance.LinkState()
		}
		out = append(out, NodeStateSnapshot{
			Node:    rt.name,
			Running: rt.running,
			Link:    link,
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Node < out[j].Node })
	return out
}

func (e *Engine) GetNodeState(name string) (NodeStateSnapshot, error) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	rt, ok := e.nodes[name]
	if !ok {
		return NodeStateSnapshot{}, ErrNodeNotFound
	}
	link := LinkState(rt.link.Load())
	if rt.running == RunningStateRunning {
		link = rt.instance.LinkState()
	}
	return NodeStateSnapshot{Node: rt.name, Running: rt.running, Link: link}, nil
}

func (e *Engine) SetNodeLogLevel(name, level string) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	rt, ok := e.nodes[name]
	if !ok {
		return ErrNodeNotFound
	}
	if rt.plugin.Meta().Single {
		return ErrNodeNotAllowModify
	}
	if level == "" {
		level = "debug"
	}
	rt.logLevel = level
	return e.persistLocked()
}

func (e *Engine) GetNodeMetrics(name string) ([]MetricItem, error) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	rt, ok := e.nodes[name]
	if !ok {
		return nil, ErrNodeNotFound
	}
	link := LinkState(rt.link.Load())
	if rt.running == RunningStateRunning {
		link = rt.instance.LinkState()
	}
	qLen := 0
	if rt.queue != nil {
		qLen = len(rt.queue)
	}
	items := []MetricItem{
		{Key: "link_state", Label: "link_state", Value: int(link)},
		{Key: "running_state", Label: "running_state", Value: int(rt.running)},
		{Key: "send_msgs_total", Label: "send_msgs_total", Value: rt.metrics.sendMsgsTotal.Load()},
		{Key: "send_msg_errors_total", Label: "send_msg_errors_total", Value: rt.metrics.sendErrorsTotal.Load()},
		{Key: "send_bytes", Label: "send_bytes", Value: rt.metrics.sendBytesTotal.Load()},
		{Key: "cached_msgs", Label: "cached_msgs", Value: qLen},
	}
	if extra := rt.instance.ExtraMetrics(); len(extra) > 0 {
		indexByKey := make(map[string]int, len(items)+len(extra))
		for idx, item := range items {
			indexByKey[item.Key] = idx
		}
		for _, em := range extra {
			if em.Key == "cached_msgs_num" {
				items[5].Value = em.Value
				continue
			}
			if idx, ok := indexByKey[em.Key]; ok {
				items[idx].Value = em.Value
				if em.Label != "" {
					items[idx].Label = em.Label
				}
				continue
			}
			indexByKey[em.Key] = len(items)
			items = append(items, em)
		}
	}
	return items, nil
}

// GetNodeMetricsHistory returns up to the last 60 one-second real-time samples for an app.
func (e *Engine) GetNodeMetricsHistory(name string) ([]MetricPoint, error) {
	e.mu.RLock()
	rt, ok := e.nodes[name]
	e.mu.RUnlock()
	if !ok {
		return nil, ErrNodeNotFound
	}
	rt.historyMu.Lock()
	defer rt.historyMu.Unlock()
	out := make([]MetricPoint, len(rt.history))
	copy(out, rt.history)
	return out, nil
}

func (rt *appRuntime) recordMetricSample(pt MetricPoint) {
	const maxPoints = 60
	rt.historyMu.Lock()
	rt.history = append(rt.history, pt)
	if len(rt.history) > maxPoints {
		rt.history = rt.history[len(rt.history)-maxPoints:]
	}
	rt.historyMu.Unlock()
}

// GetNodeRecentMessages returns up to the last 10 outgoing payloads attempted by the app.
func (e *Engine) GetNodeRecentMessages(name string) ([]RecentMessage, error) {
	e.mu.RLock()
	rt, ok := e.nodes[name]
	e.mu.RUnlock()
	if !ok {
		return nil, ErrNodeNotFound
	}
	rt.recentMu.Lock()
	defer rt.recentMu.Unlock()
	out := make([]RecentMessage, len(rt.recent))
	copy(out, rt.recent)
	return out, nil
}

func (rt *appRuntime) recordRecent(target string, payload []byte, err error) {
	preview := ""
	if len(payload) > 0 {
		if utf8.Valid(payload) {
			preview = string(payload)
		} else {
			preview = "0x" + hex.EncodeToString(payload)
		}
		if len(preview) > 1024 {
			preview = preview[:1024] + "...(truncated)"
		}
	}
	msg := RecentMessage{
		Timestamp: time.Now().UnixMilli(),
		Target:    target,
		Payload:   preview,
		Size:      len(payload),
	}
	if err != nil {
		msg.Error = err.Error()
	}
	rt.recentMu.Lock()
	rt.recent = append([]RecentMessage{msg}, rt.recent...)
	if len(rt.recent) > 10 {
		rt.recent = rt.recent[:10]
	}
	rt.recentMu.Unlock()
}

// --- Subscription APIs ---

func (e *Engine) ListSubscriptions(app string) ([]Subscription, error) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	if _, ok := e.nodes[app]; !ok {
		return nil, ErrNodeNotFound
	}
	m := e.subscriptions[app]
	out := make([]Subscription, 0, len(m))
	for _, sub := range m {
		out = append(out, sub)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Source != out[j].Source {
			return out[i].Source < out[j].Source
		}
		return out[i].Group < out[j].Group
	})
	return out, nil
}

func (e *Engine) snapshotSubscriptionsLocked(app string) []Subscription {
	m := e.subscriptions[app]
	out := make([]Subscription, 0, len(m))
	for _, sub := range m {
		out = append(out, sub)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Source != out[j].Source {
			return out[i].Source < out[j].Source
		}
		return out[i].Group < out[j].Group
	})
	return out
}

func (e *Engine) notifySubscriptionObserver(obs SubscriptionObserver, subs []Subscription) {
	if obs != nil {
		obs.OnSubscriptionsChanged(subs)
	}
}

func (e *Engine) AddSubscription(sub Subscription) error {
	if sub.App == "" || sub.Source == "" || sub.Group == "" {
		return fmt.Errorf("%w: app, source and group are required", ErrInvalidArgument)
	}
	e.mu.Lock()
	rt, ok := e.nodes[sub.App]
	if !ok {
		e.mu.Unlock()
		return ErrNodeNotFound
	}
	rk := routeKey{source: sub.Source, group: sub.Group}
	if _, exists := e.subscriptions[sub.App][rk]; exists {
		e.mu.Unlock()
		return ErrSubscriptionExists
	}
	e.subscriptions[sub.App][rk] = sub
	if e.routes[rk] == nil {
		e.routes[rk] = make(map[string]Subscription)
	}
	e.routes[rk][sub.App] = sub
	err := e.persistLocked()
	var obs SubscriptionObserver
	var subs []Subscription
	if err == nil && rt.running == RunningStateRunning {
		if o, ok := rt.instance.(SubscriptionObserver); ok {
			obs = o
			subs = e.snapshotSubscriptionsLocked(sub.App)
		}
	}
	e.mu.Unlock()
	if err != nil {
		return err
	}
	e.notifySubscriptionObserver(obs, subs)
	evPayload := map[string]any{"app": sub.App, "driver": sub.Source, "group": sub.Group}
	if sub.Params != nil {
		evPayload["params"] = sub.Params
	}
	e.emitAuditEvent("/group/subscribe", evPayload)
	return nil
}

func (e *Engine) BatchAddSubscriptions(app string, subs []Subscription) error {
	e.mu.Lock()
	rt, ok := e.nodes[app]
	if !ok {
		e.mu.Unlock()
		return ErrNodeNotFound
	}
	for _, sub := range subs {
		if sub.Source == "" || sub.Group == "" {
			continue
		}
		sub.App = app
		rk := routeKey{source: sub.Source, group: sub.Group}
		e.subscriptions[app][rk] = sub
		if e.routes[rk] == nil {
			e.routes[rk] = make(map[string]Subscription)
		}
		e.routes[rk][app] = sub
	}
	err := e.persistLocked()
	var obs SubscriptionObserver
	var snapshot []Subscription
	if err == nil && rt.running == RunningStateRunning {
		if o, ok := rt.instance.(SubscriptionObserver); ok {
			obs = o
			snapshot = e.snapshotSubscriptionsLocked(app)
		}
	}
	e.mu.Unlock()
	if err != nil {
		return err
	}
	e.notifySubscriptionObserver(obs, snapshot)
	return nil
}

func (e *Engine) UpdateSubscription(sub Subscription) error {
	if sub.App == "" || sub.Source == "" || sub.Group == "" {
		return fmt.Errorf("%w: app, source and group are required", ErrInvalidArgument)
	}
	e.mu.Lock()
	rt, ok := e.nodes[sub.App]
	if !ok {
		e.mu.Unlock()
		return ErrNodeNotFound
	}
	rk := routeKey{source: sub.Source, group: sub.Group}
	if _, exists := e.subscriptions[sub.App][rk]; !exists {
		e.mu.Unlock()
		return ErrSubscriptionNotFound
	}
	e.subscriptions[sub.App][rk] = sub
	e.routes[rk][sub.App] = sub
	err := e.persistLocked()
	var obs SubscriptionObserver
	var snapshot []Subscription
	if err == nil && rt.running == RunningStateRunning {
		if o, ok := rt.instance.(SubscriptionObserver); ok {
			obs = o
			snapshot = e.snapshotSubscriptionsLocked(sub.App)
		}
	}
	e.mu.Unlock()
	if err != nil {
		return err
	}
	e.notifySubscriptionObserver(obs, snapshot)
	evPayload := map[string]any{"app": sub.App, "driver": sub.Source, "group": sub.Group}
	if sub.Params != nil {
		evPayload["params"] = sub.Params
	}
	e.emitAuditEvent("/group/update/subscribe", evPayload)
	return nil
}

func (e *Engine) DeleteSubscription(app, source, group string) error {
	e.mu.Lock()
	rt, ok := e.nodes[app]
	if !ok {
		e.mu.Unlock()
		return ErrNodeNotFound
	}
	rk := routeKey{source: source, group: group}
	if _, exists := e.subscriptions[app][rk]; !exists {
		e.mu.Unlock()
		return ErrSubscriptionNotFound
	}
	delete(e.subscriptions[app], rk)
	if e.routes[rk] != nil {
		delete(e.routes[rk], app)
		if len(e.routes[rk]) == 0 {
			delete(e.routes, rk)
		}
	}
	err := e.persistLocked()
	var obs SubscriptionObserver
	var snapshot []Subscription
	if err == nil && rt.running == RunningStateRunning {
		if o, ok := rt.instance.(SubscriptionObserver); ok {
			obs = o
			snapshot = e.snapshotSubscriptionsLocked(app)
		}
	}
	e.mu.Unlock()
	if err != nil {
		return err
	}
	e.notifySubscriptionObserver(obs, snapshot)
	e.emitAuditEvent("/group/unsubscribe", map[string]any{"app": app, "driver": source, "group": group})
	return nil
}

func (e *Engine) ClearSubscriptions(app string) error {
	e.mu.Lock()
	rt, ok := e.nodes[app]
	if !ok {
		e.mu.Unlock()
		return ErrNodeNotFound
	}
	for rk := range e.subscriptions[app] {
		if e.routes[rk] != nil {
			delete(e.routes[rk], app)
			if len(e.routes[rk]) == 0 {
				delete(e.routes, rk)
			}
		}
	}
	e.subscriptions[app] = make(map[routeKey]Subscription)
	err := e.persistLocked()
	var obs SubscriptionObserver
	var snapshot []Subscription
	if err == nil && rt.running == RunningStateRunning {
		if o, ok := rt.instance.(SubscriptionObserver); ok {
			obs = o
			snapshot = e.snapshotSubscriptionsLocked(app)
		}
	}
	e.mu.Unlock()
	if err != nil {
		return err
	}
	e.notifySubscriptionObserver(obs, snapshot)
	return nil
}

// Close gracefully stops all running northbound workers, plugins, and OTel exporter.
func (e *Engine) Close() error {
	e.mu.Lock()
	for _, rt := range e.nodes {
		_ = e.stopNodeLocked(rt)
	}
	otel := e.otel
	e.mu.Unlock()
	if otel != nil {
		otel.close()
	}
	return nil
}

// filterSubscribeChanged applies EMQX Neuron's NEU_ATTRIBUTE_SUBSCRIBE (report-on-change) rule:
// tags without subscribe attribute pass through normally; tags with subscribe attribute are
// only included when their value or error changed compared to prev.
func filterSubscribeChanged(prev DataFrame, hasPrev bool, cur DataFrame) (DataFrame, bool) {
	if !hasPrev || len(cur.Metas) == 0 {
		return cur, true
	}
	hasSubTag := false
	for _, m := range cur.Metas {
		if ParseTagSubscribeMeta(m) {
			hasSubTag = true
			break
		}
	}
	if !hasSubTag {
		return cur, true
	}

	out := cur
	var (
		filteredVals map[string]any
		filteredErrs map[string]int
		anyChanged   bool
	)
	if len(cur.Values) > 0 {
		filteredVals = make(map[string]any, len(cur.Values))
		for k, v := range cur.Values {
			if ParseTagSubscribeMeta(cur.Metas[k]) {
				prevVal, existed := prev.Values[k]
				if existed && reflect.DeepEqual(prevVal, v) {
					continue
				}
			}
			filteredVals[k] = v
			anyChanged = true
		}
	}
	if len(cur.Errors) > 0 {
		filteredErrs = make(map[string]int, len(cur.Errors))
		for k, code := range cur.Errors {
			if ParseTagSubscribeMeta(cur.Metas[k]) {
				prevCode, existed := prev.Errors[k]
				if existed && prevCode == code {
					continue
				}
			}
			filteredErrs[k] = code
			anyChanged = true
		}
	}
	if !anyChanged && len(cur.Raw) == 0 {
		return DataFrame{}, false
	}
	out.Values = filteredVals
	out.Errors = filteredErrs
	return out, true
}

func (e *Engine) persistLocked() error {
	st := &PersistedState{
		Nodes:         make([]PersistedNode, 0, len(e.nodes)),
		Subscriptions: make([]Subscription, 0),
	}
	for _, rt := range e.nodes {
		st.Nodes = append(st.Nodes, PersistedNode{
			Name:          rt.name,
			Plugin:        rt.pluginName,
			Params:        cloneAnyMap(rt.params),
			Configured:    rt.configured,
			DesiredActive: rt.running == RunningStateRunning,
			LogLevel:      rt.logLevel,
		})
	}
	for _, m := range e.subscriptions {
		for _, sub := range m {
			st.Subscriptions = append(st.Subscriptions, sub)
		}
	}
	return e.store.Save(st)
}

func cloneAnyMap(in map[string]any) map[string]any {
	if in == nil {
		return nil
	}
	out := make(map[string]any, len(in))
	maps.Copy(out, in)
	return out
}

func cloneDataFrame(f DataFrame) DataFrame {
	cp := f
	if f.Values != nil {
		cp.Values = make(map[string]any, len(f.Values))
		maps.Copy(cp.Values, f.Values)
	}
	if f.Errors != nil {
		cp.Errors = make(map[string]int, len(f.Errors))
		maps.Copy(cp.Errors, f.Errors)
	}
	if f.Metas != nil {
		cp.Metas = make(map[string]map[string]any, len(f.Metas))
		for k, m := range f.Metas {
			if m != nil {
				mc := make(map[string]any, len(m))
				maps.Copy(mc, m)
				cp.Metas[k] = mc
			}
		}
	}
	if f.Properties != nil {
		cp.Properties = cloneAnyMap(f.Properties)
	}
	return cp
}
