package ekuiper

import (
	"bytes"
	"context"
	cryptorand "crypto/rand"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.nanomsg.org/mangos/v3"
	"go.nanomsg.org/mangos/v3/protocol/pair"
	_ "go.nanomsg.org/mangos/v3/transport/tcp"

	nb "github.com/PaienNate/neuronb-go"
)

//go:embed ekuiper.json
var schemaJSON []byte

var parsedSchema = nb.MustParseNeuronSchema(schemaJSON)

const traceHeaderLen = 26

type plugin struct{}

// New returns the built-in Neuron-compatible eKuiper northbound plugin.
// It listens on an NNG pair0 socket (tcp://host:port) that the official eKuiper
// "neuron" source dials, matching Neuron's libplugin-ekuiper behavior.
func New() nb.Plugin { return &plugin{} }

func (p *plugin) Meta() nb.PluginMeta {
	return nb.PluginMeta{
		Name:             "eKuiper",
		SchemaName:       "ekuiper",
		Description:      "LF Edge eKuiper integration plugin (NNG pair0 JSON stream).",
		DescriptionZh:    "LF Edge eKuiper 一体化插件（NNG pair0 实时 JSON 流）",
		Kind:             nb.PluginKindSystem,
		SupportsTopic:    false,
		SupportsBatchSub: true,
	}
}

func (p *plugin) Schema() []nb.SchemaField { return parsedSchema }

func (p *plugin) NewInstance(nodeName string, hooks nb.RuntimeHooks) nb.PluginInstance {
	return &instance{nodeName: nodeName, hooks: hooks}
}

type instance struct {
	nodeName string
	hooks    nb.RuntimeHooks

	mu   sync.RWMutex
	host string
	port int
	sock mangos.Socket
	gen  atomic.Int64
	wg   sync.WaitGroup

	sendMu sync.Mutex
	linked atomic.Bool
	pipes  atomic.Int32

	stats eKuiperStats
}

func (i *instance) ApplyConfig(params map[string]any) error {
	host := strings.TrimSpace(nb.ConfigString(params, "host", "0.0.0.0"))
	if host == "" {
		return errors.New("host is required")
	}
	port := nb.ConfigInt(params, "port", 7081)
	if port < 1024 || port > 65535 {
		return fmt.Errorf("port must be between 1024 and 65535, got %d", port)
	}
	i.mu.Lock()
	i.host = host
	i.port = port
	i.mu.Unlock()
	return nil
}

func (i *instance) Start(ctx context.Context) error {
	i.mu.Lock()
	host, port := i.host, i.port
	if host == "" {
		host = "0.0.0.0"
	}
	if port == 0 {
		port = 7081
	}
	addr := fmt.Sprintf("tcp://%s:%d", host, port)
	i.mu.Unlock()

	sock, err := pair.NewSocket()
	if err != nil {
		return fmt.Errorf("ekuiper nng pair socket: %w", err)
	}
	_ = sock.SetOption(mangos.OptionSendDeadline, 2*time.Second)
	_ = sock.SetOption(mangos.OptionMaxRecvSize, 4*1024*1024)

	gen := i.gen.Add(1)
	sock.SetPipeEventHook(func(ev mangos.PipeEvent, _ mangos.Pipe) {
		if i.gen.Load() != gen {
			return
		}
		switch ev {
		case mangos.PipeEventAttached:
			n := i.pipes.Add(1)
			if n == 1 {
				i.linked.Store(true)
				if i.hooks.OnLinkChange != nil {
					i.hooks.OnLinkChange(nb.LinkStateConnected)
				}
			}
		case mangos.PipeEventDetached:
			i.stats.recordDisconnect(i.stats.now())
			n := i.pipes.Add(-1)
			if n <= 0 {
				i.pipes.Store(0)
				wasLinked := i.linked.Swap(false)
				if i.hooks.OnDisconnect != nil {
					i.hooks.OnDisconnect()
				}
				if wasLinked && i.hooks.OnLinkChange != nil {
					i.hooks.OnLinkChange(nb.LinkStateDisconnected)
				}
			}
		}
	})

	if err := sock.Listen(addr); err != nil {
		_ = sock.Close()
		return fmt.Errorf("ekuiper nng listen %s: %w", addr, err)
	}
	i.mu.Lock()
	i.sock = sock
	i.mu.Unlock()

	i.wg.Add(1)
	go func() {
		defer i.wg.Done()
		i.recvLoop(ctx, sock)
	}()
	return nil
}

func (i *instance) recvLoop(ctx context.Context, sock mangos.Socket) {
	for {
		msg, err := sock.Recv()
		if err != nil {
			if errors.Is(err, mangos.ErrClosed) || err == mangos.ErrClosed {
				return
			}
			select {
			case <-ctx.Done():
				return
			default:
			}
			time.Sleep(10 * time.Millisecond)
			continue
		}
		i.handleInbound(msg)
	}
}

func (i *instance) handleInbound(msg []byte) {
	payload := msg
	if len(msg) >= traceHeaderLen && msg[0] == 0x0A && msg[1] == 0xCE {
		payload = msg[traceHeaderLen:]
	}
	i.stats.recordRecv(i.stats.now(), int64(len(payload)))
	reqs, err := decodeWriteRequests(payload)
	if err != nil || len(reqs) == 0 || i.hooks.OnWrite == nil {
		return
	}
	for _, req := range reqs {
		req.App = i.nodeName
		_ = i.hooks.OnWrite(req)
	}
}

func (i *instance) Stop() error {
	i.gen.Add(1)
	i.mu.Lock()
	sock := i.sock
	i.sock = nil
	i.mu.Unlock()

	wasLinked := i.linked.Swap(false)
	i.pipes.Store(0)
	if sock != nil {
		_ = sock.Close()
	}
	i.wg.Wait()
	if wasLinked && i.hooks.OnLinkChange != nil {
		i.hooks.OnLinkChange(nb.LinkStateDisconnected)
	}
	return nil
}

func (i *instance) Publish(ctx context.Context, frame nb.DataFrame, _ nb.Subscription) error {
	i.stats.recordTransData(i.stats.now())
	payload, err := encodeEKuiperPayload(frame)
	if err != nil {
		return err
	}

	i.mu.RLock()
	sock := i.sock
	addr := fmt.Sprintf("tcp://%s:%d", i.host, i.port)
	i.mu.RUnlock()

	if sock == nil || !i.linked.Load() {
		err := errors.New("no eKuiper client connected")
		if i.hooks.OnSentMessage != nil {
			i.hooks.OnSentMessage(addr, payload, err)
		}
		return err
	}

	wire := payload
	if traceID, ok := nb.TraceIDFromContext(ctx); ok {
		wire, err = prependTraceHeader(payload, traceID)
		if err != nil {
			if i.hooks.OnSentMessage != nil {
				i.hooks.OnSentMessage(addr, payload, err)
			}
			return err
		}
	}

	i.sendMu.Lock()
	err = sock.Send(wire)
	i.sendMu.Unlock()
	if err != nil {
		if i.hooks.OnSentMessage != nil {
			i.hooks.OnSentMessage(addr, payload, err)
		}
		return fmt.Errorf("send to eKuiper: %w", err)
	}
	i.stats.recordSendBytes(i.stats.now(), int64(len(payload)))
	if i.hooks.OnSendBytes != nil {
		i.hooks.OnSendBytes(int64(len(payload)))
	}
	if i.hooks.OnSentMessage != nil {
		i.hooks.OnSentMessage(addr, payload, nil)
	}
	return nil
}

// prependTraceHeader serializes the Neuron/eKuiper propagation header:
// magic {0x0A, 0xCE} + 16-byte trace ID + 8-byte span ID (26 bytes total).
func prependTraceHeader(payload []byte, traceID [16]byte) ([]byte, error) {
	var spanID [8]byte
	if _, err := cryptorand.Read(spanID[:]); err != nil {
		return nil, fmt.Errorf("generate trace span id: %w", err)
	}
	wire := make([]byte, traceHeaderLen+len(payload))
	wire[0] = 0x0A
	wire[1] = 0xCE
	copy(wire[2:18], traceID[:])
	copy(wire[18:26], spanID[:])
	copy(wire[26:], payload)
	return wire, nil
}

func (i *instance) LinkState() nb.LinkState {
	if i.linked.Load() {
		return nb.LinkStateConnected
	}
	return nb.LinkStateDisconnected
}

func (i *instance) ExtraMetrics() []nb.MetricItem {
	i.mu.RLock()
	host, port := i.host, i.port
	i.mu.RUnlock()
	now := i.stats.now()
	return []nb.MetricItem{
		{Key: "listen_addr", Label: "listen_addr", Value: fmt.Sprintf("%s:%d", host, port)},
		{Key: "connected_clients", Label: "connected_clients", Value: int(i.pipes.Load())},
		{Key: "transport", Label: "transport", Value: "nng-pair0"},
		{Key: "recv_msgs_total", Label: "recv_msgs_total", Value: i.stats.recvMsgsTotal.Load()},
		{Key: "last_5s_trans_data_msgs", Label: "last_5s_trans_data_msgs", Value: i.stats.transData.Sum(now, 5*time.Second)},
		{Key: "last_30s_trans_data_msgs", Label: "last_30s_trans_data_msgs", Value: i.stats.transData.Sum(now, 30*time.Second)},
		{Key: "last_60s_trans_data_msgs", Label: "last_60s_trans_data_msgs", Value: i.stats.transData.Sum(now, 60*time.Second)},
		{Key: "last_5s_send_bytes", Label: "last_5s_send_bytes", Value: i.stats.sendBytes.Sum(now, 5*time.Second)},
		{Key: "last_30s_send_bytes", Label: "last_30s_send_bytes", Value: i.stats.sendBytes.Sum(now, 30*time.Second)},
		{Key: "last_60s_send_bytes", Label: "last_60s_send_bytes", Value: i.stats.sendBytes.Sum(now, 60*time.Second)},
		{Key: "last_5s_recv_bytes", Label: "last_5s_recv_bytes", Value: i.stats.recvBytes.Sum(now, 5*time.Second)},
		{Key: "last_30s_recv_bytes", Label: "last_30s_recv_bytes", Value: i.stats.recvBytes.Sum(now, 30*time.Second)},
		{Key: "last_60s_recv_bytes", Label: "last_60s_recv_bytes", Value: i.stats.recvBytes.Sum(now, 60*time.Second)},
		{Key: "last_5s_recv_msgs", Label: "last_5s_recv_msgs", Value: i.stats.recvMsgs.Sum(now, 5*time.Second)},
		{Key: "last_30s_recv_msgs", Label: "last_30s_recv_msgs", Value: i.stats.recvMsgs.Sum(now, 30*time.Second)},
		{Key: "last_60s_recv_msgs", Label: "last_60s_recv_msgs", Value: i.stats.recvMsgs.Sum(now, 60*time.Second)},
		{Key: "last_60s_disconnections", Label: "last_60s_disconnections", Value: i.stats.disconnects.Sum(now, 60*time.Second)},
		{Key: "last_600s_disconnections", Label: "last_600s_disconnections", Value: i.stats.disconnects.Sum(now, 600*time.Second)},
		{Key: "last_1800s_disconnections", Label: "last_1800s_disconnections", Value: i.stats.disconnects.Sum(now, 1800*time.Second)},
	}
}

// encodeEKuiperPayload produces the exact JSON shape sent by Neuron's
// libplugin-ekuiper (plugins/ekuiper/json_rw.c): node_name, group_name,
// timestamp (ms), values, errors, metas. Per official C behavior, eKuiper
// subscription params/static_tags are ignored.
func encodeEKuiperPayload(frame nb.DataFrame) ([]byte, error) {
	values := make(map[string]any, len(frame.Values))
	for k, v := range frame.Values {
		values[k] = v
	}
	errs := make(map[string]int, len(frame.Errors))
	for k, v := range frame.Errors {
		errs[k] = v
		delete(values, k)
	}
	metas := make(map[string]map[string]any, len(frame.Metas))
	for k, v := range frame.Metas {
		if len(v) > 0 {
			cp := make(map[string]any, len(v))
			for mk, mv := range v {
				cp[mk] = mv
			}
			metas[k] = cp
		}
	}
	ts := frame.Timestamp
	if ts.IsZero() {
		ts = time.Now()
	}
	wire := struct {
		NodeName  string                    `json:"node_name"`
		GroupName string                    `json:"group_name"`
		Timestamp int64                     `json:"timestamp"`
		Values    map[string]any            `json:"values"`
		Errors    map[string]int            `json:"errors"`
		Metas     map[string]map[string]any `json:"metas"`
	}{
		NodeName:  frame.Source,
		GroupName: frame.Group,
		Timestamp: ts.UnixMilli(),
		Values:    values,
		Errors:    errs,
		Metas:     metas,
	}
	return json.Marshal(wire)
}

type wireTagWrite struct {
	TagName   string          `json:"tag_name"`
	Value     json.RawMessage `json:"value"`
	Precision json.RawMessage `json:"precision"`
}

// decodeWriteRequests decodes eKuiper Neuron sink write payloads: either a
// singular {"node_name","group_name","tag_name","value"} or a plural
// {"node_name","group_name","tags":[{"tag_name","value"},...]} request.
func decodeWriteRequests(payload []byte) ([]nb.WriteRequest, error) {
	trimmed := bytes.TrimSpace(payload)
	if len(trimmed) == 0 {
		return nil, errors.New("empty write request")
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(trimmed, &raw); err != nil {
		return nil, err
	}
	nodeName, err := requiredString(raw, "node_name")
	if err != nil {
		return nil, err
	}
	groupName, err := requiredString(raw, "group_name")
	if err != nil {
		return nil, err
	}

	if tagsRaw, ok := raw["tags"]; ok && string(bytes.TrimSpace(tagsRaw)) != "null" {
		var tags []wireTagWrite
		if err := json.Unmarshal(tagsRaw, &tags); err != nil {
			return nil, fmt.Errorf("invalid tags array: %w", err)
		}
		reqs := make([]nb.WriteRequest, 0, len(tags))
		for _, t := range tags {
			tagName := strings.TrimSpace(t.TagName)
			if tagName == "" {
				return nil, errors.New("tag_name is required")
			}
			val, err := decodeJSONValue(t.Value)
			if err != nil {
				return nil, err
			}
			val = applyPrecision(val, parsePrecision(t.Precision))
			reqs = append(reqs, nb.WriteRequest{
				Source: nodeName, Group: groupName, Tag: tagName, Value: val,
			})
		}
		return reqs, nil
	}

	tagName, err := requiredString(raw, "tag_name")
	if err != nil {
		return nil, err
	}
	valRaw, ok := raw["value"]
	if !ok {
		return nil, errors.New("value is required")
	}
	val, err := decodeJSONValue(valRaw)
	if err != nil {
		return nil, err
	}
	val = applyPrecision(val, parsePrecision(raw["precision"]))
	return []nb.WriteRequest{{Source: nodeName, Group: groupName, Tag: tagName, Value: val}}, nil
}

func parsePrecision(raw json.RawMessage) int {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return 0
	}
	var precision int
	if err := json.Unmarshal(trimmed, &precision); err != nil {
		return 0
	}
	return precision
}

// applyPrecision matches upstream decode_write_req_json/decode_write_tags_req_json:
// a positive precision forces a numeric value into NEU_JSON_DOUBLE. Non-numeric
// values are left unchanged instead of producing an invalid double value.
func applyPrecision(v any, precision int) any {
	if precision <= 0 {
		return v
	}
	switch n := v.(type) {
	case int64:
		return float64(n)
	case float64:
		return n
	default:
		return v
	}
}

func requiredString(raw map[string]json.RawMessage, key string) (string, error) {
	b, ok := raw[key]
	if !ok {
		return "", fmt.Errorf("%s is required", key)
	}
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return "", fmt.Errorf("%s must be string: %w", key, err)
	}
	s = strings.TrimSpace(s)
	if s == "" {
		return "", fmt.Errorf("%s is required", key)
	}
	return s, nil
}

func decodeJSONValue(raw json.RawMessage) (any, error) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return nil, errors.New("value is required")
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return nil, fmt.Errorf("invalid value: %w", err)
	}
	return normalizeJSONValue(v), nil
}

func normalizeJSONValue(v any) any {
	switch n := v.(type) {
	case json.Number:
		s := n.String()
		if !strings.ContainsAny(s, ".eE") {
			if iv, err := strconv.ParseInt(s, 10, 64); err == nil {
				return iv
			}
		}
		if fv, err := n.Float64(); err == nil {
			return fv
		}
		return s
	case map[string]any:
		for k, vv := range n {
			n[k] = normalizeJSONValue(vv)
		}
		return n
	case []any:
		for idx, vv := range n {
			n[idx] = normalizeJSONValue(vv)
		}
		return n
	default:
		return v
	}
}
