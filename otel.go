package northbound

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// OTelConfig mirrors EMQX Neuron's /api/v2/otel runtime tracing configuration.
type OTelConfig struct {
	Action         string  `json:"action"` // "start" | "stop"
	CollectorURL   string  `json:"collector_url"`
	ServiceName    string  `json:"service_name"`
	ControlFlag    bool    `json:"control_flag"`
	DataFlag       bool    `json:"data_flag"`
	DataSampleRate float64 `json:"data_sample_rate"` // 0.0 ~ 1.0
}

// TraceSpan represents a lightweight, dependency-free span record emitted by Engine.
type TraceSpan struct {
	TraceID       string
	SpanID        string
	ParentSpanID  string
	Name          string
	Kind          int // 1=Internal, 2=Server, 3=Client, 4=Producer, 5=Consumer
	StartTimeUnix int64
	EndTimeUnix   int64
	Attributes    map[string]any
	ErrorMessage  string
}

// TraceHook allows host Go applications to bridge northbound spans directly into
// their existing OpenTelemetry / Jaeger / SkyWalking tracer without pulling extra SDKs.
type TraceHook func(span TraceSpan)

type otelManager struct {
	mu       sync.RWMutex
	cfg      OTelConfig
	running  atomic.Bool
	hook     TraceHook
	sampleN  atomic.Uint64
	spanCh   chan TraceSpan
	stopCh   chan struct{}
	wg       sync.WaitGroup
	httpCli  *http.Client
}

func newOTelManager(hostHook TraceHook) *otelManager {
	return &otelManager{
		cfg: OTelConfig{
			Action:         "stop",
			ServiceName:    "neuronb-go",
			ControlFlag:    true,
			DataFlag:       false,
			DataSampleRate: 0.1,
		},
		hook: hostHook,
		httpCli: &http.Client{
			Timeout: 3 * time.Second,
		},
	}
}

func (m *otelManager) setHostHook(h TraceHook) {
	m.mu.Lock()
	m.hook = h
	m.mu.Unlock()
}

func (m *otelManager) config() OTelConfig {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.cfg
}

func (m *otelManager) applyConfig(cfg OTelConfig) error {
	action := strings.ToLower(strings.TrimSpace(cfg.Action))
	if action != "start" && action != "stop" {
		return fmt.Errorf("%w: action must be 'start' or 'stop'", ErrInvalidArgument)
	}
	if cfg.DataSampleRate < 0 {
		cfg.DataSampleRate = 0
	}
	if cfg.DataSampleRate > 1 {
		cfg.DataSampleRate = 1
	}
	if strings.TrimSpace(cfg.ServiceName) == "" {
		cfg.ServiceName = "neuronb-go"
	}
	cfg.Action = action
	cfg.CollectorURL = strings.TrimSpace(cfg.CollectorURL)
	if action == "start" && cfg.CollectorURL == "" {
		return fmt.Errorf("%w: collector_url is required when starting OTel", ErrInvalidArgument)
	}

	m.stopWorker()

	m.mu.Lock()
	m.cfg = cfg
	if action == "start" {
		m.spanCh = make(chan TraceSpan, 1024)
		m.stopCh = make(chan struct{})
		m.running.Store(true)
		ch := m.spanCh
		stop := m.stopCh
		cfgCopy := cfg
		m.wg.Add(1)
		go m.exportLoop(cfgCopy, ch, stop)
	} else {
		m.running.Store(false)
	}
	m.mu.Unlock()
	return nil
}

func (m *otelManager) close() {
	m.stopWorker()
}

func (m *otelManager) stopWorker() {
	m.mu.Lock()
	if !m.running.Swap(false) {
		m.mu.Unlock()
		return
	}
	stop := m.stopCh
	m.stopCh = nil
	m.mu.Unlock()
	if stop != nil {
		close(stop)
	}
	m.wg.Wait()
}

func (m *otelManager) shouldTraceData() bool {
	m.mu.RLock()
	hasHook := m.hook != nil
	active := m.running.Load()
	dataFlag := m.cfg.DataFlag
	rate := m.cfg.DataSampleRate
	m.mu.RUnlock()
	if !hasHook && (!active || !dataFlag) {
		return false
	}
	if hasHook && !active {
		return true
	}
	if rate <= 0 {
		return false
	}
	if rate >= 1 {
		return true
	}
	step := uint64(1.0 / rate)
	if step < 1 {
		step = 1
	}
	return m.sampleN.Add(1)%step == 0
}

func (m *otelManager) shouldTraceControl() bool {
	m.mu.RLock()
	hasHook := m.hook != nil
	active := m.running.Load()
	ctrlFlag := m.cfg.ControlFlag
	m.mu.RUnlock()
	return hasHook || (active && ctrlFlag)
}

func (m *otelManager) emit(span TraceSpan) {
	if span.TraceID == "" {
		span.TraceID = newRandomHex(16)
	}
	if span.SpanID == "" {
		span.SpanID = newRandomHex(8)
	}
	m.mu.RLock()
	hook := m.hook
	ch := m.spanCh
	active := m.running.Load()
	m.mu.RUnlock()

	if hook != nil {
		hook(span)
	}
	if active && ch != nil {
		select {
		case ch <- span:
		default:
			// Drop oldest/overflow silently; telemetry tracing must never stall northbound data.
		}
	}
}

func (m *otelManager) exportLoop(cfg OTelConfig, ch <-chan TraceSpan, stop <-chan struct{}) {
	defer m.wg.Done()
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	batch := make([]TraceSpan, 0, 64)
	flush := func() {
		if len(batch) == 0 {
			return
		}
		m.sendOTLPBatch(cfg, batch)
		batch = batch[:0]
	}

	for {
		select {
		case <-stop:
			// Drain remaining queued spans best-effort.
			for {
				select {
				case sp := <-ch:
					batch = append(batch, sp)
					if len(batch) >= 64 {
						flush()
					}
				default:
					flush()
					return
				}
			}
		case sp := <-ch:
			batch = append(batch, sp)
			if len(batch) >= 64 {
				flush()
			}
		case <-ticker.C:
			flush()
		}
	}
}

// sendOTLPBatch posts standard OTLP/HTTP JSON (application/json) to {collector_url}/v1/traces
// using only Go's standard library (zero third-party OTel SDK dependencies).
func (m *otelManager) sendOTLPBatch(cfg OTelConfig, spans []TraceSpan) {
	url := strings.TrimRight(cfg.CollectorURL, "/")
	if !strings.HasSuffix(url, "/v1/traces") {
		url += "/v1/traces"
	}

	otlpSpans := make([]map[string]any, 0, len(spans))
	for _, sp := range spans {
		attrs := make([]map[string]any, 0, len(sp.Attributes))
		for k, v := range sp.Attributes {
			attrs = append(attrs, otlpAttribute(k, v))
		}
		status := map[string]any{"code": 1} // STATUS_CODE_OK
		if sp.ErrorMessage != "" {
			status = map[string]any{"code": 2, "message": sp.ErrorMessage} // STATUS_CODE_ERROR
		}
		entry := map[string]any{
			"traceId":           sp.TraceID,
			"spanId":            sp.SpanID,
			"name":              sp.Name,
			"kind":              max(1, sp.Kind),
			"startTimeUnixNano": fmt.Sprintf("%d", sp.StartTimeUnix),
			"endTimeUnixNano":   fmt.Sprintf("%d", sp.EndTimeUnix),
			"attributes":        attrs,
			"status":            status,
		}
		if sp.ParentSpanID != "" {
			entry["parentSpanId"] = sp.ParentSpanID
		}
		otlpSpans = append(otlpSpans, entry)
	}

	payload := map[string]any{
		"resourceSpans": []map[string]any{
			{
				"resource": map[string]any{
					"attributes": []map[string]any{
						otlpAttribute("service.name", cfg.ServiceName),
					},
				},
				"scopeSpans": []map[string]any{
					{
						"scope": map[string]any{
							"name":    "github.com/PaienNate/neuronb-go",
							"version": "1.0.0",
						},
						"spans": otlpSpans,
					},
				},
			},
		},
	}

	body, err := json.Marshal(payload)
	if err != nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		return
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := m.httpCli.Do(req)
	if err != nil {
		return
	}
	_ = resp.Body.Close()
}

func otlpAttribute(key string, val any) map[string]any {
	switch v := val.(type) {
	case bool:
		return map[string]any{"key": key, "value": map[string]any{"boolValue": v}}
	case int:
		return map[string]any{"key": key, "value": map[string]any{"intValue": fmt.Sprintf("%d", v)}}
	case int64:
		return map[string]any{"key": key, "value": map[string]any{"intValue": fmt.Sprintf("%d", v)}}
	case float64:
		return map[string]any{"key": key, "value": map[string]any{"doubleValue": v}}
	default:
		return map[string]any{"key": key, "value": map[string]any{"stringValue": fmt.Sprint(v)}}
	}
}

func newRandomHex(nBytes int) string {
	b := make([]byte, nBytes)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}
