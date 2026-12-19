package northbound

import "time"

// RunningState mirrors Neuron's neu_node_running_state_e.
type RunningState int

const (
	RunningStateInit    RunningState = 1
	RunningStateReady   RunningState = 2
	RunningStateRunning RunningState = 3
	RunningStateStopped RunningState = 4
)

// LinkState mirrors Neuron's neu_node_link_state_e.
type LinkState int

const (
	LinkStateDisconnected LinkState = 0
	LinkStateConnected    LinkState = 1
)

// PluginKind mirrors Neuron's neu_plugin_kind_e.
type PluginKind int

const (
	PluginKindStatic PluginKind = 0
	PluginKindSystem PluginKind = 1
	PluginKindCustom PluginKind = 2
)

// TagAttribute mirrors Neuron's neu_attribute_e bitmask (include/neuron/tag.h).
type TagAttribute uint8

const (
	TagAttrRead      TagAttribute = 1 // NEU_ATTRIBUTE_READ
	TagAttrWrite     TagAttribute = 2 // NEU_ATTRIBUTE_WRITE
	TagAttrSubscribe TagAttribute = 4 // NEU_ATTRIBUTE_SUBSCRIBE
	TagAttrReadWrite TagAttribute = TagAttrRead | TagAttrWrite
)

// Neuron tag type codes (neu_json_type / include/neuron/tag.h) exposed for
// Neuron/NeuronEX-compatible metadata registration.
const (
	TagTypeAuto   = 0
	TagTypeInt8   = 1
	TagTypeUint8  = 2
	TagTypeInt16  = 3
	TagTypeUint16 = 4
	TagTypeInt32  = 5
	TagTypeUint32 = 6
	TagTypeInt64  = 7
	TagTypeUint64 = 8
	TagTypeFloat  = 9
	TagTypeDouble = 10
	TagTypeBit    = 11
	TagTypeBool   = 12
	TagTypeString = 13
	TagTypeBytes  = 14
	TagTypeError  = 15
	TagTypeWord   = 16
	TagTypeDword  = 17
	TagTypeLword  = 18
)

// TagMeta describes one tag's static metadata for Neuron/NeuronEX-compatible
// management APIs. It is optional; hosts that do not register metadata can
// still rely on runtime DataFrame values and type inference.
type TagMeta struct {
	Name         string  `json:"name"`
	Type         int     `json:"type"`
	Attribute    int     `json:"attribute"`
	Address      string  `json:"address,omitempty"`
	Description  string  `json:"description,omitempty"`
	Unit         string  `json:"unit,omitempty"`
	Precision    int     `json:"precision,omitempty"`
	Decimal      float64 `json:"decimal,omitempty"`
	Bias         float64 `json:"bias,omitempty"`
	ResolvedType int     `json:"resolved_type,omitempty"`
}

// ParseTagWritableMeta extracts an optional per-tag writability hint from DataFrame.Metas[tag].
// Supported keys:
//   - "writable": bool
//   - "attribute": TagAttribute / int / int64 / uint8 / float64 bitmask (TagAttrWrite = 2)
func ParseTagWritableMeta(meta map[string]any) (writable bool, specified bool) {
	if len(meta) == 0 {
		return false, false
	}
	if v, ok := meta["writable"]; ok {
		if b, ok := v.(bool); ok {
			return b, true
		}
	}
	if v, ok := meta["attribute"]; ok {
		switch n := v.(type) {
		case TagAttribute:
			return (n & TagAttrWrite) == TagAttrWrite, true
		case int:
			return (n & int(TagAttrWrite)) != 0, true
		case int32:
			return (n & int32(TagAttrWrite)) != 0, true
		case int64:
			return (n & int64(TagAttrWrite)) != 0, true
		case uint:
			return (n & uint(TagAttrWrite)) != 0, true
		case uint8:
			return (n & uint8(TagAttrWrite)) != 0, true
		case uint32:
			return (n & uint32(TagAttrWrite)) != 0, true
		case uint64:
			return (n & uint64(TagAttrWrite)) != 0, true
		case float64:
			return (int(n) & int(TagAttrWrite)) != 0, true
		}
	}
	return false, false
}

// ParseTagSubscribeMeta returns true when DataFrame.Metas[tag] marks the tag with
// Neuron's subscribe-only (report-on-change) attribute (TagAttrSubscribe = 4 or "subscribe": true).
func ParseTagSubscribeMeta(meta map[string]any) bool {
	if len(meta) == 0 {
		return false
	}
	if v, ok := meta["subscribe"]; ok {
		if b, ok := v.(bool); ok && b {
			return true
		}
	}
	if v, ok := meta["attribute"]; ok {
		switch n := v.(type) {
		case TagAttribute:
			return (n & TagAttrSubscribe) == TagAttrSubscribe
		case int:
			return (n & int(TagAttrSubscribe)) != 0
		case int32:
			return (n & int32(TagAttrSubscribe)) != 0
		case int64:
			return (n & int64(TagAttrSubscribe)) != 0
		case uint:
			return (n & uint(TagAttrSubscribe)) != 0
		case uint8:
			return (n & uint8(TagAttrSubscribe)) != 0
		case uint32:
			return (n & uint32(TagAttrSubscribe)) != 0
		case uint64:
			return (n & uint64(TagAttrSubscribe)) != 0
		case float64:
			return (int(n) & int(TagAttrSubscribe)) != 0
		}
	}
	return false
}

// BackpressurePolicy controls what happens when a northbound app's buffer is full.
type BackpressurePolicy int

const (
	// BackpressureDropOldest evicts the oldest queued frame to keep real-time data fresh.
	BackpressureDropOldest BackpressurePolicy = iota
	// BackpressureDropNewest drops the incoming frame when the queue is full.
	BackpressureDropNewest
)

// DataFrame is the core real-time data unit pushed into the northbound engine.
// It corresponds to Neuron's neu_reqresp_trans_data_t.
type DataFrame struct {
	Source     string                    `json:"source"`
	Group      string                    `json:"group"`
	Timestamp  time.Time                 `json:"timestamp"`
	Values     map[string]any            `json:"values"`
	Errors     map[string]int            `json:"errors,omitempty"`
	Metas      map[string]map[string]any `json:"metas,omitempty"`
	Properties map[string]any            `json:"properties,omitempty"`
	Raw        []byte                    `json:"-"`
}

// SourceMeta describes a registered upstream real-time source and its groups.
// Displayed in the Northbound UI's "Add Subscription" dialog dropdowns and used for
// MQTT driver state / MQTT V2 device state & ${properties} reporting.
type SourceMeta struct {
	Name       string         `json:"name"`
	Groups     []string       `json:"groups"`
	Plugin     string         `json:"plugin,omitempty"`
	Link       LinkState      `json:"link,omitempty"`
	Running    RunningState   `json:"running,omitempty"`
	Properties map[string]any `json:"properties,omitempty"`
}

// PluginMeta describes a registered northbound plugin.
type PluginMeta struct {
	Name             string     `json:"name"`
	SchemaName       string     `json:"schema_name"`
	Description      string     `json:"description"`
	DescriptionZh    string     `json:"description_zh"`
	Kind             PluginKind `json:"kind"`
	Single           bool       `json:"single"`
	SingleName       string     `json:"single_name,omitempty"`
	SupportsTopic    bool       `json:"supports_topic"`
	SupportsBatchSub bool       `json:"supports_batch_sub"`
}

// SchemaMapOption represents a single select/radio option in a Neuron schema map field.
type SchemaMapOption struct {
	Key   string `json:"key"`
	Value int    `json:"value"`
}

// SchemaCondition defines conditional visibility for a schema field.
type SchemaCondition struct {
	Field  string `json:"field"`
	Value  any    `json:"value,omitempty"`
	Values []any  `json:"values,omitempty"`
	Regex  string `json:"regex,omitempty"`
}

// SchemaValid holds validation constraints for a schema field.
type SchemaValid struct {
	Min       *int              `json:"min,omitempty"`
	Max       *int              `json:"max,omitempty"`
	Length    *int              `json:"length,omitempty"`
	Regex     string            `json:"regex,omitempty"`
	Map       []SchemaMapOption `json:"map,omitempty"`
	MinLength *int              `json:"min_length,omitempty"`
	MaxLength *int              `json:"max_length,omitempty"`
}

// SchemaField represents a single ordered configuration item compatible with Neuron's plugin JSON schema.
type SchemaField struct {
	Key           string           `json:"key"`
	Name          string           `json:"name"`
	NameZh        string           `json:"name_zh,omitempty"`
	Description   string           `json:"description,omitempty"`
	DescriptionZh string           `json:"description_zh,omitempty"`
	Attribute     string           `json:"attribute"` // "required" | "optional"
	Type          string           `json:"type"`      // "int" | "string" | "bool" | "map" | "file"
	Default       any              `json:"default,omitempty"`
	Condition     *SchemaCondition `json:"condition,omitempty"`
	Valid         SchemaValid      `json:"valid"`
}

// NodeInfo represents a northbound application instance.
type NodeInfo struct {
	Name              string       `json:"name"`
	Plugin            string       `json:"plugin"`
	SchemaName        string       `json:"schema_name"`
	PluginKind        PluginKind   `json:"plugin_kind"`
	Single            bool         `json:"single"`
	Running           RunningState `json:"running"`
	Link              LinkState    `json:"link"`
	LogLevel          string       `json:"log_level"`
	SupportsTopic     bool         `json:"supports_topic"`
	SupportsBatchSub  bool         `json:"supports_batch_sub"`
	SubscriptionCount int          `json:"subscription_count"`
}

// NodeStateSnapshot holds live running/link status for polling.
type NodeStateSnapshot struct {
	Node    string       `json:"node"`
	Running RunningState `json:"running"`
	Link    LinkState    `json:"link"`
}

// SubscriptionParams holds per-subscription overrides (e.g., MQTT upload topic).
type SubscriptionParams struct {
	Topic      string         `json:"topic,omitempty"`
	StaticTags map[string]any `json:"static_tags,omitempty"`
}

// Subscription binds a northbound app to an upstream (Source, Group).
type Subscription struct {
	App    string              `json:"app"`
	Source string              `json:"source"`
	Group  string              `json:"group"`
	Params *SubscriptionParams `json:"params,omitempty"`
}

// MetricItem is a single metric row displayed in the Data Statistics drawer.
type MetricItem struct {
	Key   string `json:"key"`
	Label string `json:"label"`
	Value any    `json:"value"`
}

// MetricPoint is a 1-second real-time telemetry sample for live ECharts trend visualization.
type MetricPoint struct {
	Timestamp  int64   `json:"timestamp"`
	MsgRate    float64 `json:"msg_rate"`
	ErrRate    float64 `json:"err_rate"`
	ByteRate   float64 `json:"byte_rate"`
	CachedMsgs int     `json:"cached_msgs"`
	TotalMsgs  int64   `json:"total_msgs"`
	TotalErrs  int64   `json:"total_errs"`
	TotalBytes int64   `json:"total_bytes"`
}

// RecentMessage captures a recently dispatched northbound payload for live inspection.
type RecentMessage struct {
	Timestamp int64  `json:"timestamp"`
	Target    string `json:"target"`
	Payload   string `json:"payload"`
	Size      int    `json:"size"`
	Error     string `json:"error,omitempty"`
}

// ServerCertInfo describes an OPC UA server X.509 certificate.
type ServerCertInfo struct {
	AppName      string   `json:"app_name"`
	CommonName   string   `json:"common_name"`
	Subject      string   `json:"subject"`
	Issuer       string   `json:"issuer"`
	SerialNumber string   `json:"serial_number"`
	Fingerprint  string   `json:"fingerprint"`
	NotBefore    string   `json:"not_before"`
	NotAfter     string   `json:"not_after"`
	Valid        bool     `json:"valid"`
	SANs         []string `json:"sans,omitempty"`
}

// ClientCertInfo describes an OPC UA client X.509 certificate in trusted (1) or rejected (0) store.
type ClientCertInfo struct {
	AppName      string `json:"app_name"`
	CommonName   string `json:"common_name"`
	Subject      string `json:"subject"`
	Issuer       string `json:"issuer"`
	SerialNumber string `json:"serial_number"`
	Fingerprint  string `json:"fingerprint"`
	NotBefore    string `json:"not_before"`
	NotAfter     string `json:"not_after"`
	Valid        bool   `json:"valid"`
	TrustStatus  int    `json:"trust_status"` // 1 = trusted, 0 = rejected (pending trust)
}

// ExportedApp captures one northbound app's plugin, settings, running preference, and subscriptions.
type ExportedApp struct {
	Name          string         `json:"name"`
	Plugin        string         `json:"plugin"`
	Configured    bool           `json:"configured"`
	Running       bool           `json:"running"`
	LogLevel      string         `json:"log_level,omitempty"`
	Params        map[string]any `json:"params,omitempty"`
	Subscriptions []Subscription `json:"subscriptions,omitempty"`
}

// ExportAppsBundle is the portable JSON format for /api/v2/global/apps export & import.
type ExportAppsBundle struct {
	Version    string        `json:"version"`
	ExportedAt string        `json:"exported_at"`
	Apps       []ExportedApp `json:"apps"`
}

// ImportAppsResult summarizes the outcome of ImportApps.
type ImportAppsResult struct {
	Created  int      `json:"created"`
	Updated  int      `json:"updated"`
	Warnings []string `json:"warnings,omitempty"`
}

// WriteRequest represents an optional southbound write-back command triggered from a northbound app.
type WriteRequest struct {
	App    string `json:"app"`
	Source string `json:"source"`
	Group  string `json:"group"`
	Tag    string `json:"tag"`
	Value  any    `json:"value"`
}

// CatalogFunc dynamically returns the available upstream sources & groups.
type CatalogFunc func() []SourceMeta

// WriteHandler handles optional write-back commands from northbound plugins.
type WriteHandler func(req WriteRequest) error
