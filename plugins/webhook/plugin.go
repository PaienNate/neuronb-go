package webhook

import (
	"bytes"
	"context"
	_ "embed"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	nb "github.com/PaienNate/neuronb-go"
)

//go:embed webhook.json
var schemaJSON []byte

var parsedSchema = nb.MustParseNeuronSchema(schemaJSON)

type plugin struct{}

// New returns an HTTP Webhook northbound plugin (handy for HTTP push & local testing).
func New() nb.Plugin {
	return &plugin{}
}

func (p *plugin) Meta() nb.PluginMeta {
	return nb.PluginMeta{
		Name:             "Webhook",
		SchemaName:       "webhook",
		Description:      "Northbound HTTP Webhook plugin pushing JSON payloads via POST.",
		DescriptionZh:    "通过 HTTP POST 推送实时 JSON 数据的北向应用 Webhook 插件",
		Kind:             nb.PluginKindCustom,
		SupportsTopic:    false,
		SupportsBatchSub: true,
	}
}

func (p *plugin) Schema() []nb.SchemaField {
	return parsedSchema
}

func (p *plugin) NewInstance(nodeName string, hooks nb.RuntimeHooks) nb.PluginInstance {
	return &instance{nodeName: nodeName, hooks: hooks}
}

type webhookConfig struct {
	URL          string
	Format       int
	CustomSchema string
	TimeoutMs    int
	AuthToken    string
	OfflineCache bool
	CacheMemMB   int
	CacheDiskMB  int
	CacheSyncMs  int
}

type instance struct {
	nodeName string
	hooks    nb.RuntimeHooks

	mu           sync.RWMutex
	cfg          webhookConfig
	client       *http.Client
	linked       atomic.Bool
	bgCancel     context.CancelFunc
	bgWg         sync.WaitGroup
	cacheMu      sync.Mutex
	cacheQueue   nb.OfflineQueue
	cacheDropped atomic.Int64
}

func (i *instance) ApplyConfig(params map[string]any) error {
	u := strings.TrimSpace(nb.ConfigString(params, "url", ""))
	if u == "" || (!strings.HasPrefix(u, "http://") && !strings.HasPrefix(u, "https://")) {
		return errors.New("url must start with http:// or https://")
	}
	timeoutMs := nb.ConfigInt(params, "timeout-ms", 3000)
	if timeoutMs < 100 {
		timeoutMs = 100
	}
	format := nb.ConfigInt(params, "format", nb.UploadFormatValues)
	customSchema := nb.ConfigString(params, "schema", "")
	if format == nb.UploadFormatCustom && strings.TrimSpace(customSchema) != "" {
		if _, err := nb.ParseCustomSchema(customSchema); err != nil {
			return fmt.Errorf("invalid custom schema: %w", err)
		}
	}
	offlineCache := nb.ConfigBool(params, "offline-cache", false)
	cacheMemMB := max(1, nb.ConfigInt(params, "cache-mem-size", 8))
	cacheDiskMB := max(1, nb.ConfigInt(params, "cache-disk-size", 64))
	cacheSyncMs := max(10, nb.ConfigInt(params, "cache-sync-interval", 100))
	if offlineCache && cacheMemMB > cacheDiskMB {
		return fmt.Errorf("cache-mem-size (%d MB) must not exceed cache-disk-size (%d MB)", cacheMemMB, cacheDiskMB)
	}
	i.mu.Lock()
	i.cfg = webhookConfig{
		URL:          u,
		Format:       format,
		CustomSchema: customSchema,
		TimeoutMs:    timeoutMs,
		AuthToken:    strings.TrimSpace(nb.ConfigString(params, "auth-token", "")),
		OfflineCache: offlineCache,
		CacheMemMB:   cacheMemMB,
		CacheDiskMB:  cacheDiskMB,
		CacheSyncMs:  cacheSyncMs,
	}
	i.client = &http.Client{Timeout: time.Duration(timeoutMs) * time.Millisecond}
	i.mu.Unlock()
	return nil
}

func (i *instance) Start(ctx context.Context) error {
	i.mu.Lock()
	cfg := i.cfg
	bgCtx, bgCancel := context.WithCancel(ctx)
	i.bgCancel = bgCancel
	i.mu.Unlock()

	if cfg.OfflineCache {
		q, err := i.openCacheQueue(cfg)
		if err != nil {
			bgCancel()
			return err
		}
		i.bgWg.Add(1)
		go i.runCacheSyncer(bgCtx, cfg, q)
	}

	i.linked.Store(true)
	if i.hooks.OnLinkChange != nil {
		i.hooks.OnLinkChange(nb.LinkStateConnected)
	}
	return nil
}

func (i *instance) openCacheQueue(cfg webhookConfig) (nb.OfflineQueue, error) {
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

func (i *instance) postPayload(ctx context.Context, client *http.Client, url, authToken string, payload []byte) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(payload))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if authToken != "" {
		req.Header.Set("Authorization", "Bearer "+authToken)
	}
	resp, err := client.Do(req)
	if err != nil {
		if i.linked.Swap(false) {
			if i.hooks.OnDisconnect != nil {
				i.hooks.OnDisconnect()
			}
			if i.hooks.OnLinkChange != nil {
				i.hooks.OnLinkChange(nb.LinkStateDisconnected)
			}
		}
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	if resp.StatusCode >= 400 {
		return fmt.Errorf("webhook returned HTTP %d", resp.StatusCode)
	}
	if !i.linked.Swap(true) && i.hooks.OnLinkChange != nil {
		i.hooks.OnLinkChange(nb.LinkStateConnected)
	}
	return nil
}

func (i *instance) runCacheSyncer(ctx context.Context, cfg webhookConfig, q nb.OfflineQueue) {
	defer i.bgWg.Done()
	nb.RunCacheSyncLoop(
		ctx,
		q,
		time.Duration(cfg.CacheSyncMs)*time.Millisecond,
		func() bool {
			i.mu.RLock()
			c := i.client
			i.mu.RUnlock()
			return c != nil
		},
		func(ctx context.Context, item nb.CacheItem) error {
			i.mu.RLock()
			c := i.client
			curCfg := i.cfg
			i.mu.RUnlock()
			if c == nil {
				return errors.New("webhook client not configured")
			}
			return i.postPayload(ctx, c, item.Target, curCfg.AuthToken, item.Payload)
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

func (i *instance) enqueueOffline(ctx context.Context, q nb.OfflineQueue, url string, payload []byte) error {
	evicted, err := q.Enqueue(ctx, nb.CacheItem{
		Target:    url,
		Payload:   payload,
		CreatedAt: time.Now().UnixMilli(),
	})
	if evicted > 0 {
		i.cacheDropped.Add(int64(evicted))
	}
	if err != nil {
		if i.hooks.OnSentMessage != nil {
			i.hooks.OnSentMessage(url, payload, err)
		}
		return err
	}
	if i.hooks.OnSentMessage != nil {
		i.hooks.OnSentMessage(url+" (cached)", payload, nil)
	}
	return nil
}

func (i *instance) Stop() error {
	i.mu.Lock()
	cancel := i.bgCancel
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
	return nil
}

func (i *instance) Publish(ctx context.Context, frame nb.DataFrame, sub nb.Subscription) error {
	i.mu.RLock()
	cfg := i.cfg
	client := i.client
	i.mu.RUnlock()

	if client == nil {
		return errors.New("webhook client not configured")
	}
	payload, err := nb.FormatPayload(cfg.Format, cfg.CustomSchema, true, frame, sub)
	if err != nil {
		if errors.Is(err, nb.ErrSkipPublish) {
			return nil
		}
		return err
	}

	q := i.getCacheQueue()
	if cfg.OfflineCache && q != nil && q.Len() > 0 {
		return i.enqueueOffline(ctx, q, cfg.URL, payload)
	}

	if err := i.postPayload(ctx, client, cfg.URL, cfg.AuthToken, payload); err != nil {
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

func (i *instance) LinkState() nb.LinkState {
	if i.linked.Load() {
		return nb.LinkStateConnected
	}
	return nb.LinkStateDisconnected
}

func (i *instance) ExtraMetrics() []nb.MetricItem {
	i.mu.RLock()
	url := i.cfg.URL
	i.mu.RUnlock()
	if url == "" {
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
		{Key: "url", Label: "url", Value: url},
	}
}
