package northbound

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"sort"
	"strconv"
	"strings"
)

// ErrSkipPublish signals that a DataFrame has no reportable tags (e.g. all tags errored
// while upload_err is false, or ECP-format received only error tags), matching Neuron's
// mqtt_handle.c skip behavior.
var ErrSkipPublish = errors.New("no valid tags to publish")

// UploadFormat matches Neuron's MQTT/Kafka upload payload format values.
const (
	UploadFormatValues   = 0 // values-format
	UploadFormatTags     = 1 // tags-format
	UploadFormatECP      = 2 // ECP-format
	UploadFormatCustom   = 3 // Custom JSON schema template
	UploadFormatProtobuf = 4 // Protobuf (ptformat.proto DataReport)
)

// RuntimeHooks exposes engine callbacks to a PluginInstance.
type RuntimeHooks struct {
	OnLinkChange        func(state LinkState)
	OnSendBytes         func(n int64)
	OnDisconnect        func()
	OnWrite             func(req WriteRequest) error
	IsTagWritable       func(source, group, tag string) bool
	OnSentMessage       func(target string, payload []byte, err error)
	ListSources         func() []SourceMeta
	ListNodeStates      func() []NodeStateSnapshot
	GetSourceState      func(source string) (LinkState, RunningState)
	GetSourceProperties func(source string) map[string]any
	ReadLatest          func(source, group string) (DataFrame, bool)
	OpenOfflineQueue    func(policy CachePolicy) (OfflineQueue, error)
}

// Plugin defines a northbound plugin factory registered with the Engine.
type Plugin interface {
	Meta() PluginMeta
	Schema() []SchemaField
	NewInstance(nodeName string, hooks RuntimeHooks) PluginInstance
}

// PluginInstance is a single configured northbound application runtime.
type PluginInstance interface {
	ApplyConfig(params map[string]any) error
	Start(ctx context.Context) error
	Stop() error
	Publish(ctx context.Context, frame DataFrame, sub Subscription) error
	LinkState() LinkState
	ExtraMetrics() []MetricItem
}

// SubscriptionObserver is an optional interface that a PluginInstance can implement
// to react immediately when its subscribed (source, group) list changes (for example,
// Sparkplug B DBIRTH/DDEATH lifecycle or OPC UA Server dynamic address space updates).
type SubscriptionObserver interface {
	OnSubscriptionsChanged(subs []Subscription)
}

// SourceStateObserver is an optional interface that a PluginInstance can implement
// to react immediately when an upstream source's (LinkState, RunningState) changes
// (for example, MQTT V2 retained {prefix}/{device}/state updates).
type SourceStateObserver interface {
	OnSourceStateChanged(source string, link LinkState, running RunningState)
}

// SourcePropertiesObserver is an optional interface that a PluginInstance can implement
// to react immediately when an upstream source's device properties change
// (for example, MQTT V2 retained {prefix}/{device}/state updates and ${properties}).
type SourcePropertiesObserver interface {
	OnSourcePropertiesChanged(source string, properties map[string]any)
}

// WriteAccessObserver is an optional interface that a PluginInstance can implement
// to react immediately when write handlers or tag-level write permissions change
// (for example, OPC UA Server updating node AccessLevel between CurrentRead and CurrentRead|CurrentWrite).
// An empty source string indicates a global write policy change affecting all sources.
type WriteAccessObserver interface {
	OnWriteAccessChanged(source string)
}

// AuditEvent represents a control-plane configuration change matching EMQX Neuron's Monitor event topics
// (e.g. "/node/add", "/node/delete", "/node/ctl", "/node/setting", "/group/subscribe", "/group/unsubscribe", "/group/update/subscribe").
type AuditEvent struct {
	Suffix  string
	Payload map[string]any
}

// AuditEventObserver is an optional interface implemented by plugins (such as Monitor)
// that publish control-plane configuration change events.
type AuditEventObserver interface {
	OnAuditEvent(ev AuditEvent)
}

// CertManager is an optional interface implemented by plugins that manage X.509 PKI
// certificates (such as OPC UA Server), powering /api/v2/certs/* endpoints.
type CertManager interface {
	SelfSignServerCert(daysValid int) (ServerCertInfo, error)
	UploadServerCert(certRaw, keyRaw string) (ServerCertInfo, error)
	GetServerCert() (ServerCertInfo, bool, error)
	ExportServerCertDER() ([]byte, string, error)
	ListClientCerts() ([]ClientCertInfo, error)
	UploadClientCert(certRaw string) (ClientCertInfo, error)
	TrustClientCert(fingerprint string) (ClientCertInfo, error)
	DeleteClientCert(fingerprint string) error
}

// FormatPayload encodes a DataFrame using Neuron's standard northbound formats
// (values-format, tags-format, ECP-format, Custom AST schema, and Protobuf).
func FormatPayload(format int, customSchema string, uploadErr bool, frame DataFrame, sub Subscription) ([]byte, error) {
	if len(frame.Raw) > 0 && len(frame.Values) == 0 {
		return frame.Raw, nil
	}

	if format == UploadFormatProtobuf {
		return EncodeProtobufReport(uploadErr, frame, sub), nil
	}

	if format == UploadFormatCustom {
		if strings.TrimSpace(customSchema) != "" {
			nodes, err := ParseCustomSchema(customSchema)
			if err != nil {
				return nil, err
			}
			return EncodeCustomSchema(nodes, uploadErr, frame, sub)
		}
		return FormatPayload(UploadFormatValues, "", uploadErr, frame, sub)
	}

	ts := frame.Timestamp.UnixMilli()

	errs := map[string]int{}
	if uploadErr && len(frame.Errors) > 0 {
		maps.Copy(errs, frame.Errors)
	}

	var staticTags map[string]any
	if sub.Params != nil && len(sub.Params.StaticTags) > 0 {
		staticTags = normalizeStaticTags(sub.Params.StaticTags)
	}

	switch format {
	case UploadFormatTags:
		tags := buildTagArray(frame.Values, frame.Metas)
		if uploadErr && len(errs) > 0 {
			tags = append(tags, buildErrorArray(errs)...)
		}
		if len(staticTags) > 0 {
			// Per Neuron docs & mqtt_handle.c, static tags are appended to tags array
			// (duplicate tag names appear as separate items rather than overwriting).
			tags = append(tags, buildTagArray(staticTags, nil)...)
		}
		if len(tags) == 0 {
			return nil, ErrSkipPublish
		}
		return json.Marshal(map[string]any{
			"node":      frame.Source,
			"group":     frame.Group,
			"timestamp": ts,
			"tags":      tags,
		})

	case UploadFormatECP:
		// Per Neuron docs & neu_json_encode_read_resp_ecp:
		// ECP-format emits "tags": [{"name", "value", "type": 1|2|3|4}] and NEVER reports error tags.
		tags := buildECPTagArray(frame.Values, frame.Metas)
		if len(staticTags) > 0 {
			tags = append(tags, buildECPTagArray(staticTags, nil)...)
		}
		if len(tags) == 0 {
			return nil, ErrSkipPublish
		}
		return json.Marshal(map[string]any{
			"node":      frame.Source,
			"group":     frame.Group,
			"timestamp": ts,
			"tags":      tags,
		})

	default: // UploadFormatValues
		values := make(map[string]any, len(frame.Values)+len(staticTags))
		maps.Copy(values, frame.Values)
		for k, v := range staticTags {
			// Per Neuron docs, in Values-format static tags overwrite same-named driver tags.
			values[k] = v
		}
		if len(values) == 0 && len(errs) == 0 {
			return nil, ErrSkipPublish
		}
		metas := map[string]map[string]any{}
		if len(frame.Metas) > 0 {
			maps.Copy(metas, frame.Metas)
		}
		return json.Marshal(map[string]any{
			"node":      frame.Source,
			"group":     frame.Group,
			"timestamp": ts,
			"values":    values,
			"errors":    errs,
			"metas":     metas,
		})
	}
}

func buildECPTagArray(values map[string]any, metas map[string]map[string]any) []map[string]any {
	keys := make([]string, 0, len(values))
	for k := range values {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make([]map[string]any, 0, len(keys))
	for _, k := range keys {
		rawVal := values[k]
		ecpType, normVal := ecpValueTypeAndNorm(rawVal)
		item := map[string]any{
			"name":  k,
			"value": normVal,
			"type":  ecpType,
		}
		if metas != nil {
			for mk, mv := range metas[k] {
				item[mk] = mv
			}
		}
		out = append(out, item)
	}
	return out
}

// ecpValueTypeAndNorm maps Go values to Neuron ECP-format type codes:
// 1 = boolean, 2 = integer, 3 = float, 4 = string.
func ecpValueTypeAndNorm(v any) (int, any) {
	switch val := v.(type) {
	case bool:
		return 1, val
	case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
		return 2, val
	case float32, float64:
		return 3, val
	case json.Number:
		if strings.ContainsAny(val.String(), ".eE") {
			return 3, val
		}
		return 2, val
	case string:
		return 4, val
	default:
		b, err := json.Marshal(val)
		if err != nil {
			return 4, fmt.Sprint(val)
		}
		return 4, string(b)
	}
}

// normalizeStaticTags enforces Neuron's plugins/mqtt/schema.c rule:
// bool, int, float, and string values retain their native JSON type,
// while complex values (arrays, objects) are serialized as JSON strings.
func normalizeStaticTags(raw map[string]any) map[string]any {
	if len(raw) == 0 {
		return nil
	}
	out := make(map[string]any, len(raw))
	for k, v := range raw {
		switch v.(type) {
		case bool, int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, float32, float64, json.Number, string:
			out[k] = v
		default:
			b, err := json.Marshal(v)
			if err != nil {
				out[k] = fmt.Sprint(v)
			} else {
				out[k] = string(b)
			}
		}
	}
	return out
}

// Helper utilities for reading typed values from dynamic config maps.

func ConfigString(params map[string]any, key, def string) string {
	v, ok := params[key]
	if !ok || v == nil {
		return def
	}
	if s, ok := v.(string); ok {
		return s
	}
	return fmt.Sprint(v)
}

func ConfigInt(params map[string]any, key string, def int) int {
	v, ok := params[key]
	if !ok || v == nil {
		return def
	}
	switch n := v.(type) {
	case int:
		return n
	case int64:
		return int(n)
	case float64:
		return int(n)
	case json.Number:
		if i, err := n.Int64(); err == nil {
			return int(i)
		}
	case string:
		if i, err := strconv.Atoi(n); err == nil {
			return i
		}
	}
	return def
}

func ConfigBool(params map[string]any, key string, def bool) bool {
	v, ok := params[key]
	if !ok || v == nil {
		return def
	}
	switch b := v.(type) {
	case bool:
		return b
	case string:
		return strings.EqualFold(b, "true") || b == "1"
	}
	return def
}
