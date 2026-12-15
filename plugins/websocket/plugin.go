package websocket

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	_ "embed"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	socketio "github.com/PaienNate/pineutil/evsocket/v2"

	nb "github.com/PaienNate/neuronb-go"
)

//go:embed websocket.json
var schemaJSON []byte

var parsedSchema = nb.MustParseNeuronSchema(schemaJSON)

const (
	modeClient = 0
	modeServer = 1
)

type plugin struct{}

// New returns the pure-Go WebSocket northbound plugin built on pineutil/evsocket/v2.
func New() nb.Plugin {
	return &plugin{}
}

func (p *plugin) Meta() nb.PluginMeta {
	return nb.PluginMeta{
		Name:             "WebSocket",
		SchemaName:       "websocket",
		Description:      "Northbound WebSocket plugin based on pure-Go evsocket/v2 (Client & Server modes).",
		DescriptionZh:    "基于纯 Go evsocket/v2 的北向 WebSocket 插件（支持主动推送与本地监听双模式）",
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
		nodeName:  nodeName,
		hooks:     hooks,
		clientIDs: make(map[string]struct{}),
	}
}

type wsConfig struct {
	Mode         int
	Format       int
	CustomSchema string
	CustomNodes  []nb.CustomSchemaNode
	UploadErr    bool
	URL          string
	ListenAddr   string
	ListenPath   string
	PingInterval int
	CA           string
	Cert         string
	Key          string
	OfflineCache bool
	CacheMemMB   int
	CacheDiskMB  int
	CacheSyncMs  int
}

type instance struct {
	nodeName string
	hooks    nb.RuntimeHooks

	mu          sync.RWMutex
	cfg         wsConfig
	sm          *socketio.SocketInstance
	clientWS    *socketio.WebsocketWrapper
	httpSrv     *http.Server
	listener    net.Listener
	boundAddr   string
	cancel      context.CancelFunc
	wg          sync.WaitGroup
	reconnectCh chan struct{}

	cacheMu      sync.Mutex
	cacheQueue   nb.OfflineQueue
	cacheCancel  context.CancelFunc
	cacheDropped atomic.Int64

	clientsMu sync.RWMutex
	clientIDs map[string]struct{}

	linked atomic.Bool
}

func (i *instance) ApplyConfig(params map[string]any) error {
	mode := nb.ConfigInt(params, "mode", modeClient)
	if mode != modeClient && mode != modeServer {
		return fmt.Errorf("invalid websocket mode: %d", mode)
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

	ca := nb.ConfigString(params, "ca", "")
	cert := nb.ConfigString(params, "cert", "")
	key := nb.ConfigString(params, "key", "")
	if (cert != "" && key == "") || (cert == "" && key != "") {
		return errors.New("cert and key must both be provided together")
	}

	cfg := wsConfig{
		Mode:         mode,
		Format:       format,
		CustomSchema: customSchema,
		CustomNodes:  customNodes,
		UploadErr:    nb.ConfigBool(params, "upload_err", true),
		URL:          strings.TrimSpace(nb.ConfigString(params, "url", "")),
		ListenAddr:   strings.TrimSpace(nb.ConfigString(params, "listen-addr", "0.0.0.0:8085")),
		ListenPath:   strings.TrimSpace(nb.ConfigString(params, "listen-path", "/ws")),
		PingInterval: max(1, nb.ConfigInt(params, "ping-interval", 15)),
		CA:           ca,
		Cert:         cert,
		Key:          key,
		OfflineCache: nb.ConfigBool(params, "offline-cache", false),
		CacheMemMB:   max(1, nb.ConfigInt(params, "cache-mem-size", 8)),
		CacheDiskMB:  max(1, nb.ConfigInt(params, "cache-disk-size", 64)),
		CacheSyncMs:  max(10, nb.ConfigInt(params, "cache-sync-interval", 100)),
	}
	if cfg.OfflineCache && cfg.CacheMemMB > cfg.CacheDiskMB {
		return fmt.Errorf("cache-mem-size (%d MB) must not exceed cache-disk-size (%d MB)", cfg.CacheMemMB, cfg.CacheDiskMB)
	}

	if mode == modeClient {
		if cfg.URL == "" {
			return errors.New("url is required in client mode")
		}
		if !strings.HasPrefix(cfg.URL, "ws://") && !strings.HasPrefix(cfg.URL, "wss://") {
			return errors.New("url must start with ws:// or wss://")
		}
		if strings.HasPrefix(cfg.URL, "wss://") && (ca != "" || cert != "") {
			if _, err := buildTLSConfig(ca, cert, key); err != nil {
				return fmt.Errorf("invalid TLS configuration: %w", err)
			}
		}
	} else {
		if cfg.ListenAddr == "" {
			return errors.New("listen-addr is required in server mode")
		}
		if cfg.ListenPath == "" {
			cfg.ListenPath = "/ws"
		}
		if !strings.HasPrefix(cfg.ListenPath, "/") {
			cfg.ListenPath = "/" + cfg.ListenPath
		}
		if cert != "" && key != "" {
			if _, err := buildTLSConfig("", cert, key); err != nil {
				return fmt.Errorf("invalid server TLS configuration: %w", err)
			}
		}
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

	if cfg.OfflineCache {
		if _, err := i.openCacheQueue(cfg); err != nil {
			return err
		}
	}

	var err error
	if cfg.Mode == modeServer {
		err = i.startServer(ctx, cfg)
	} else {
		err = i.startClient(ctx, cfg)
	}
	if err != nil {
		return err
	}

	if cfg.OfflineCache {
		if q := i.getCacheQueue(); q != nil {
			syncCtx, syncCancel := context.WithCancel(ctx)
			i.cacheMu.Lock()
			i.cacheCancel = syncCancel
			i.cacheMu.Unlock()
			i.wg.Add(1)
			go i.runCacheSyncer(syncCtx, cfg, q)
		}
	}
	return nil
}

func (i *instance) openCacheQueue(cfg wsConfig) (nb.OfflineQueue, error) {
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

func (i *instance) runCacheSyncer(ctx context.Context, cfg wsConfig, q nb.OfflineQueue) {
	defer i.wg.Done()
	nb.RunCacheSyncLoop(
		ctx,
		q,
		time.Duration(cfg.CacheSyncMs)*time.Millisecond,
		func() bool {
			return i.LinkState() == nb.LinkStateConnected
		},
		func(_ context.Context, item nb.CacheItem) error {
			i.mu.RLock()
			curCfg := i.cfg
			sm := i.sm
			ws := i.clientWS
			i.mu.RUnlock()
			if sm == nil {
				return errors.New("websocket plugin is not started")
			}
			if curCfg.Mode == modeClient {
				if ws == nil || !ws.IsAlive() {
					return errors.New("websocket client is not connected")
				}
				return sm.EmitTo(ws.GetUUID(), item.Payload, socketio.TextMessage)
			}
			i.clientsMu.RLock()
			ids := make([]string, 0, len(i.clientIDs))
			for id := range i.clientIDs {
				ids = append(ids, id)
			}
			i.clientsMu.RUnlock()
			if len(ids) == 0 {
				return errors.New("no websocket client connected")
			}
			sent := 0
			var lastErr error
			for _, id := range ids {
				if err := sm.EmitTo(id, item.Payload, socketio.TextMessage); err != nil {
					lastErr = err
					continue
				}
				sent++
			}
			if sent == 0 {
				if lastErr == nil {
					return errors.New("failed to replay to any websocket client")
				}
				return lastErr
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

func (i *instance) enqueueOffline(ctx context.Context, q nb.OfflineQueue, target string, payload []byte) error {
	evicted, err := q.Enqueue(ctx, nb.CacheItem{
		Target:    target,
		Payload:   payload,
		CreatedAt: time.Now().UnixMilli(),
	})
	if evicted > 0 {
		i.cacheDropped.Add(int64(evicted))
	}
	if err != nil {
		if i.hooks.OnSentMessage != nil {
			i.hooks.OnSentMessage(target, payload, err)
		}
		return err
	}
	if i.hooks.OnSentMessage != nil {
		i.hooks.OnSentMessage(target+" (cached)", payload, nil)
	}
	return nil
}

func (i *instance) startClient(ctx context.Context, cfg wsConfig) error {
	sm := socketio.NewSocketInstance()
	pingInterval := time.Duration(cfg.PingInterval) * time.Second
	pingWait := max(30*time.Second, pingInterval*3)

	opts := socketio.ClientOptions{
		HandshakeTimeout: 5 * time.Second,
		PingInterval:     pingInterval,
		PingWait:         pingWait,
	}
	if strings.HasPrefix(cfg.URL, "wss://") && (cfg.CA != "" || cfg.Cert != "") {
		tlsCfg, err := buildTLSConfig(cfg.CA, cfg.Cert, cfg.Key)
		if err != nil {
			return err
		}
		opts.TLSConfig = tlsCfg
	}

	ws := sm.NewClient(cfg.URL, opts)
	reconnectCh := make(chan struct{}, 1)
	triggerReconnect := func() {
		select {
		case reconnectCh <- struct{}{}:
		default:
		}
	}

	ws.OnConnected = func() {
		i.linked.Store(true)
		if i.hooks.OnLinkChange != nil {
			i.hooks.OnLinkChange(nb.LinkStateConnected)
		}
	}
	ws.OnDisconnected = func(_ error) {
		wasLinked := i.linked.Swap(false)
		if wasLinked && i.hooks.OnDisconnect != nil {
			i.hooks.OnDisconnect()
		}
		if i.hooks.OnLinkChange != nil {
			i.hooks.OnLinkChange(nb.LinkStateDisconnected)
		}
		triggerReconnect()
	}
	ws.OnTextMessage = func(message string) {
		i.handleIncomingWrite(sm, ws.GetUUID(), []byte(message))
	}

	bgCtx, cancel := context.WithCancel(ctx)
	i.mu.Lock()
	i.sm = sm
	i.clientWS = ws
	i.cancel = cancel
	i.reconnectCh = reconnectCh
	i.mu.Unlock()

	i.wg.Add(1)
	go i.runClientLoop(bgCtx, ws, reconnectCh)
	return nil
}

func (i *instance) runClientLoop(ctx context.Context, ws *socketio.WebsocketWrapper, reconnectCh <-chan struct{}) {
	defer i.wg.Done()

	backoff := time.Second
	const maxBackoff = 30 * time.Second
	firstAttempt := true

	attempt := func() bool {
		var err error
		if firstAttempt {
			err = ws.Connect()
			if err == nil {
				firstAttempt = false
			}
		} else {
			err = ws.Reconnect()
		}
		if err == nil {
			backoff = time.Second
			return true
		}
		return false
	}

	// Initial non-blocking dial attempt with exponential backoff until connected or canceled.
	for !attempt() {
		timer := time.NewTimer(backoff)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
			backoff = min(backoff*2, maxBackoff)
		}
	}

	for {
		select {
		case <-ctx.Done():
			return
		case <-reconnectCh:
			for {
				if ctx.Err() != nil || ws.IsAlive() {
					break
				}
				timer := time.NewTimer(backoff)
				select {
				case <-ctx.Done():
					timer.Stop()
					return
				case <-timer.C:
				}
				if ws.IsAlive() {
					break
				}
				if attempt() {
					break
				}
				backoff = min(backoff*2, maxBackoff)
			}
		}
	}
}

func (i *instance) startServer(ctx context.Context, cfg wsConfig) error {
	ln, err := net.Listen("tcp", cfg.ListenAddr)
	if err != nil {
		return fmt.Errorf("websocket listen %s: %w", cfg.ListenAddr, err)
	}

	var tlsCfg *tls.Config
	if cfg.Cert != "" && cfg.Key != "" {
		tlsCfg, err = buildTLSConfig("", cfg.Cert, cfg.Key)
		if err != nil {
			_ = ln.Close()
			return err
		}
		ln = tls.NewListener(ln, tlsCfg)
	}

	sm := socketio.NewSocketInstance()
	sm.On(socketio.EventConnect, func(payload *socketio.EventPayload) {
		i.clientsMu.Lock()
		i.clientIDs[payload.SocketUUID] = struct{}{}
		count := len(i.clientIDs)
		i.clientsMu.Unlock()
		if count > 0 {
			i.linked.Store(true)
			if i.hooks.OnLinkChange != nil {
				i.hooks.OnLinkChange(nb.LinkStateConnected)
			}
		}
	})
	sm.On(socketio.EventDisconnect, func(payload *socketio.EventPayload) {
		i.clientsMu.Lock()
		delete(i.clientIDs, payload.SocketUUID)
		count := len(i.clientIDs)
		i.clientsMu.Unlock()
		if count == 0 {
			i.linked.Store(false)
			if i.hooks.OnDisconnect != nil {
				i.hooks.OnDisconnect()
			}
			if i.hooks.OnLinkChange != nil {
				i.hooks.OnLinkChange(nb.LinkStateDisconnected)
			}
		}
	})
	sm.On(socketio.EventMessage, func(payload *socketio.EventPayload) {
		i.handleIncomingWrite(sm, payload.SocketUUID, payload.Data)
	})

	mux := http.NewServeMux()
	mux.HandleFunc(cfg.ListenPath, sm.New())

	srv := &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}

	bgCtx, cancel := context.WithCancel(ctx)
	i.mu.Lock()
	i.sm = sm
	i.httpSrv = srv
	i.listener = ln
	i.boundAddr = ln.Addr().String()
	i.cancel = cancel
	i.mu.Unlock()

	i.wg.Add(1)
	go func() {
		defer i.wg.Done()
		_ = srv.Serve(ln)
	}()

	go func() {
		<-bgCtx.Done()
		shutCtx, shutCancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer shutCancel()
		_ = srv.Shutdown(shutCtx)
	}()

	return nil
}

func (i *instance) Stop() error {
	i.mu.Lock()
	cancel := i.cancel
	sm := i.sm
	srv := i.httpSrv
	ln := i.listener
	i.cancel = nil
	i.sm = nil
	i.clientWS = nil
	i.httpSrv = nil
	i.listener = nil
	i.boundAddr = ""
	i.mu.Unlock()

	i.cacheMu.Lock()
	cacheCancel := i.cacheCancel
	i.cacheCancel = nil
	i.cacheMu.Unlock()
	if cacheCancel != nil {
		cacheCancel()
	}
	if cancel != nil {
		cancel()
	}
	if srv != nil {
		shutCtx, shutCancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = srv.Shutdown(shutCtx)
		shutCancel()
	}
	if ln != nil {
		_ = ln.Close()
	}
	if sm != nil {
		_ = sm.Shutdown()
	}
	i.wg.Wait()

	i.clientsMu.Lock()
	clear(i.clientIDs)
	i.clientsMu.Unlock()
	i.linked.Store(false)
	i.cacheMu.Lock()
	q := i.cacheQueue
	i.cacheQueue = nil
	i.cacheMu.Unlock()
	if q != nil {
		_ = q.Close()
	}
	return nil
}

// BoundAddr returns the actual bound TCP address in Server mode (useful in tests with :0).
func (i *instance) BoundAddr() string {
	i.mu.RLock()
	defer i.mu.RUnlock()
	return i.boundAddr
}

func (i *instance) Publish(ctx context.Context, frame nb.DataFrame, sub nb.Subscription) error {
	i.mu.RLock()
	cfg := i.cfg
	sm := i.sm
	ws := i.clientWS
	boundAddr := i.boundAddr
	i.mu.RUnlock()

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
		return err
	}

	if sm == nil {
		return errors.New("websocket plugin is not started")
	}

	q := i.getCacheQueue()
	if cfg.Mode == modeClient {
		if cfg.OfflineCache && q != nil && (ws == nil || !ws.IsAlive() || q.Len() > 0) {
			return i.enqueueOffline(ctx, q, cfg.URL, payload)
		}
		if ws == nil || !ws.IsAlive() {
			sendErr := errors.New("websocket client is not connected")
			if i.hooks.OnSentMessage != nil {
				i.hooks.OnSentMessage(cfg.URL, payload, sendErr)
			}
			return sendErr
		}
		// Use SocketInstance.EmitTo rather than ws.Emit so write errors are returned synchronously.
		if err := sm.EmitTo(ws.GetUUID(), payload, socketio.TextMessage); err != nil {
			if cfg.OfflineCache && q != nil {
				return i.enqueueOffline(ctx, q, cfg.URL, payload)
			}
			if i.hooks.OnSentMessage != nil {
				i.hooks.OnSentMessage(cfg.URL, payload, err)
			}
			return err
		}
		if i.hooks.OnSendBytes != nil {
			i.hooks.OnSendBytes(int64(len(payload)))
		}
		if i.hooks.OnSentMessage != nil {
			i.hooks.OnSentMessage(cfg.URL, payload, nil)
		}
		return nil
	}

	// Server mode: deliver to all connected WebSocket clients.
	i.clientsMu.RLock()
	ids := make([]string, 0, len(i.clientIDs))
	for id := range i.clientIDs {
		ids = append(ids, id)
	}
	i.clientsMu.RUnlock()

	target := fmt.Sprintf("ws://%s%s", boundAddr, cfg.ListenPath)
	if cfg.OfflineCache && q != nil && (len(ids) == 0 || q.Len() > 0) {
		return i.enqueueOffline(ctx, q, target, payload)
	}
	if len(ids) == 0 {
		sendErr := errors.New("no websocket client connected")
		if i.hooks.OnSentMessage != nil {
			i.hooks.OnSentMessage(target, payload, sendErr)
		}
		return sendErr
	}

	sent := 0
	var lastErr error
	for _, id := range ids {
		if err := sm.EmitTo(id, payload, socketio.TextMessage); err != nil {
			lastErr = err
			continue
		}
		sent++
		if i.hooks.OnSendBytes != nil {
			i.hooks.OnSendBytes(int64(len(payload)))
		}
	}
	if sent == 0 {
		if cfg.OfflineCache && q != nil {
			return i.enqueueOffline(ctx, q, target, payload)
		}
		if lastErr == nil {
			lastErr = errors.New("failed to send to any websocket client")
		}
		if i.hooks.OnSentMessage != nil {
			i.hooks.OnSentMessage(target, payload, lastErr)
		}
		return lastErr
	}
	if i.hooks.OnSentMessage != nil {
		i.hooks.OnSentMessage(target, payload, nil)
	}
	return nil
}

func (i *instance) handleIncomingWrite(sm *socketio.SocketInstance, clientUUID string, data []byte) {
	if i.hooks.OnWrite == nil || len(data) == 0 {
		return
	}
	type tagPair struct {
		Tag   string `json:"tag"`
		Value any    `json:"value"`
	}
	var req struct {
		UUID  string    `json:"uuid"`
		Node  string    `json:"node"`
		Group string    `json:"group"`
		Tag   string    `json:"tag"`
		Value any       `json:"value"`
		Tags  []tagPair `json:"tags"`
	}
	if err := json.Unmarshal(data, &req); err != nil {
		return
	}
	if req.Node == "" || req.Group == "" {
		return
	}
	items := req.Tags
	if len(items) == 0 && req.Tag != "" {
		items = []tagPair{{Tag: req.Tag, Value: req.Value}}
	}
	if len(items) == 0 {
		return
	}

	errCode := 0
	for _, item := range items {
		if err := i.hooks.OnWrite(nb.WriteRequest{
			App:    i.nodeName,
			Source: req.Node,
			Group:  req.Group,
			Tag:    item.Tag,
			Value:  item.Value,
		}); err != nil {
			errCode = nb.WriteErrorCode(err)
		}
	}
	if req.UUID != "" {
		resp, _ := json.Marshal(map[string]any{"uuid": req.UUID, "error": errCode})
		_ = sm.EmitTo(clientUUID, resp, socketio.TextMessage)
	}
}

func (i *instance) LinkState() nb.LinkState {
	i.mu.RLock()
	cfg := i.cfg
	ws := i.clientWS
	i.mu.RUnlock()

	if cfg.Mode == modeClient {
		if ws != nil && ws.IsAlive() {
			return nb.LinkStateConnected
		}
		return nb.LinkStateDisconnected
	}

	i.clientsMu.RLock()
	n := len(i.clientIDs)
	i.clientsMu.RUnlock()
	if n > 0 {
		return nb.LinkStateConnected
	}
	return nb.LinkStateDisconnected
}

func (i *instance) ExtraMetrics() []nb.MetricItem {
	i.mu.RLock()
	cfg := i.cfg
	boundAddr := i.boundAddr
	i.mu.RUnlock()

	q := i.getCacheQueue()
	cachedNum := 0
	var cachedBytes int64
	if q != nil {
		cachedNum = q.Len()
		cachedBytes = q.Bytes()
	}

	if cfg.Mode == modeServer {
		i.clientsMu.RLock()
		n := len(i.clientIDs)
		i.clientsMu.RUnlock()
		return []nb.MetricItem{
			{Key: "cached_msgs_num", Label: "cached_msgs_num", Value: cachedNum},
			{Key: "cached_bytes", Label: "cached_bytes", Value: cachedBytes},
			{Key: "cache_dropped_total", Label: "cache_dropped_total", Value: i.cacheDropped.Load()},
			{Key: "connected_clients", Label: "connected_clients", Value: n},
			{Key: "listen_addr", Label: "listen_addr", Value: boundAddr + cfg.ListenPath},
		}
	}
	if cfg.URL == "" {
		return nil
	}
	return []nb.MetricItem{
		{Key: "cached_msgs_num", Label: "cached_msgs_num", Value: cachedNum},
		{Key: "cached_bytes", Label: "cached_bytes", Value: cachedBytes},
		{Key: "cache_dropped_total", Label: "cache_dropped_total", Value: i.cacheDropped.Load()},
		{Key: "url", Label: "url", Value: cfg.URL},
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
			return nil, fmt.Errorf("decode cert: %w", err)
		}
		keyBytes, err := decodePEM(keyRaw)
		if err != nil {
			return nil, fmt.Errorf("decode key: %w", err)
		}
		cert, err := tls.X509KeyPair(certBytes, keyBytes)
		if err != nil {
			return nil, fmt.Errorf("load keypair: %w", err)
		}
		tlsCfg.Certificates = []tls.Certificate{cert}
	}
	return tlsCfg, nil
}
