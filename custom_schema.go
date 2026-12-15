package northbound

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"sort"
	"strings"

	"google.golang.org/protobuf/encoding/protowire"
)

// CustomSchemaNode mirrors Neuron's mqtt_schema_vt_t in plugins/mqtt/schema.c.
type CustomSchemaNode struct {
	Key      string
	Kind     string // "timestamp"|"node"|"group"|"tags"|"static_tags"|"tag_values"|"static_tag_values"|"tag_errors"|"tag_error_values"|"const"|"object"
	ConstVal any
	Children []CustomSchemaNode
}

var customSchemaVars = map[string]string{
	"${timestamp}":         "timestamp",
	"${node}":              "node",
	"${group}":             "group",
	"${tags}":              "tags",
	"${static_tags}":       "static_tags",
	"${tag_values}":        "tag_values",
	"${values}":            "tag_values", // ergonomic alias
	"${static_tag_values}": "static_tag_values",
	"${tag_errors}":        "tag_errors",
	"${tag_error_values}":  "tag_error_values",
	"${errors}":            "tag_error_values", // ergonomic alias
}

// ParseCustomSchema parses and validates a Neuron MQTT Custom JSON schema template
// (up to 3 levels of object nesting, matching plugins/mqtt/schema.c).
func ParseCustomSchema(raw string) ([]CustomSchemaNode, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, errors.New("custom schema cannot be empty")
	}
	dec := json.NewDecoder(strings.NewReader(trimmed))
	dec.UseNumber()
	nodes, err := parseCustomSchemaObject(dec, 1)
	if err != nil {
		return nil, err
	}
	return nodes, nil
}

func parseCustomSchemaObject(dec *json.Decoder, depth int) ([]CustomSchemaNode, error) {
	tok, err := dec.Token()
	if err != nil {
		return nil, fmt.Errorf("invalid JSON schema: %w", err)
	}
	delim, ok := tok.(json.Delim)
	if !ok || delim != '{' {
		return nil, errors.New("custom schema must be a JSON object")
	}

	var nodes []CustomSchemaNode
	for dec.More() {
		keyTok, err := dec.Token()
		if err != nil {
			return nil, fmt.Errorf("read schema key: %w", err)
		}
		key, ok := keyTok.(string)
		if !ok {
			return nil, errors.New("schema key must be a string")
		}

		var rawVal json.RawMessage
		if err := dec.Decode(&rawVal); err != nil {
			return nil, fmt.Errorf("decode field %q: %w", key, err)
		}
		trimVal := bytes.TrimSpace(rawVal)
		if len(trimVal) == 0 {
			return nil, fmt.Errorf("empty value for field %q", key)
		}

		if trimVal[0] == '{' {
			if depth >= 3 {
				return nil, fmt.Errorf("field %q exceeds maximum nesting depth (3)", key)
			}
			subDec := json.NewDecoder(bytes.NewReader(trimVal))
			subDec.UseNumber()
			children, err := parseCustomSchemaObject(subDec, depth+1)
			if err != nil {
				return nil, err
			}
			nodes = append(nodes, CustomSchemaNode{
				Key:      key,
				Kind:     "object",
				Children: children,
			})
			continue
		}

		var val any
		subDec := json.NewDecoder(bytes.NewReader(trimVal))
		subDec.UseNumber()
		if err := subDec.Decode(&val); err != nil {
			return nil, fmt.Errorf("decode value for %q: %w", key, err)
		}

		switch v := val.(type) {
		case string:
			if kind, ok := customSchemaVars[v]; ok {
				nodes = append(nodes, CustomSchemaNode{Key: key, Kind: kind})
			} else if strings.HasPrefix(v, "${") && strings.HasSuffix(v, "}") {
				return nil, fmt.Errorf("unsupported schema placeholder %q in field %q", v, key)
			} else {
				nodes = append(nodes, CustomSchemaNode{Key: key, Kind: "const", ConstVal: v})
			}
		case json.Number, bool:
			nodes = append(nodes, CustomSchemaNode{Key: key, Kind: "const", ConstVal: v})
		default:
			return nil, fmt.Errorf("unsupported JSON type for field %q (allowed: string, number, bool, object)", key)
		}
	}

	// consume closing '}'
	if _, err := dec.Token(); err != nil {
		return nil, err
	}
	return nodes, nil
}

// EncodeCustomSchema renders a parsed Neuron Custom Schema into ordered JSON bytes.
func EncodeCustomSchema(nodes []CustomSchemaNode, uploadErr bool, frame DataFrame, sub Subscription) ([]byte, error) {
	var buf bytes.Buffer
	if err := encodeCustomNodes(&buf, nodes, uploadErr, frame, sub); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func encodeCustomNodes(buf *bytes.Buffer, nodes []CustomSchemaNode, uploadErr bool, frame DataFrame, sub Subscription) error {
	buf.WriteByte('{')
	for i, n := range nodes {
		if i > 0 {
			buf.WriteByte(',')
		}
		keyBytes, _ := json.Marshal(n.Key)
		buf.Write(keyBytes)
		buf.WriteByte(':')

		var val any
		switch n.Kind {
		case "timestamp":
			val = frame.Timestamp.UnixMilli()
		case "node":
			val = frame.Source
		case "group":
			val = frame.Group
		case "tag_values":
			m := make(map[string]any, len(frame.Values))
			maps.Copy(m, frame.Values)
			val = m
		case "tags":
			val = buildTagArray(frame.Values, frame.Metas)
		case "static_tag_values":
			m := map[string]any{}
			if sub.Params != nil && len(sub.Params.StaticTags) > 0 {
				maps.Copy(m, normalizeStaticTags(sub.Params.StaticTags))
			}
			val = m
		case "static_tags":
			if sub.Params != nil && len(sub.Params.StaticTags) > 0 {
				val = buildTagArray(normalizeStaticTags(sub.Params.StaticTags), nil)
			} else {
				val = []any{}
			}
		case "tag_error_values":
			m := map[string]int{}
			if uploadErr && len(frame.Errors) > 0 {
				maps.Copy(m, frame.Errors)
			}
			val = m
		case "tag_errors":
			if uploadErr && len(frame.Errors) > 0 {
				val = buildErrorArray(frame.Errors)
			} else {
				val = []any{}
			}
		case "const":
			val = n.ConstVal
		case "object":
			if err := encodeCustomNodes(buf, n.Children, uploadErr, frame, sub); err != nil {
				return err
			}
			continue
		}

		encoded, err := json.Marshal(val)
		if err != nil {
			return err
		}
		buf.Write(encoded)
	}
	buf.WriteByte('}')
	return nil
}

func buildTagArray(values map[string]any, metas map[string]map[string]any) []map[string]any {
	keys := make([]string, 0, len(values))
	for k := range values {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make([]map[string]any, 0, len(keys))
	for _, k := range keys {
		item := map[string]any{
			"name":  k,
			"value": values[k],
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

func buildErrorArray(errs map[string]int) []map[string]any {
	keys := make([]string, 0, len(errs))
	for k := range errs {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make([]map[string]any, 0, len(keys))
	for _, k := range keys {
		out = append(out, map[string]any{
			"name":  k,
			"error": errs[k],
		})
	}
	return out
}

// EncodeProtobufReport encodes a DataFrame in exact wire-format compatibility with
// Neuron's plugins/mqtt/ptformat.proto DataReport message:
//
//	message DataReport {
//	  required string node = 1;
//	  required string group = 2;
//	  required int64 timestamp = 3;
//	  repeated DataItem tags = 4;
//	}
func EncodeProtobufReport(uploadErr bool, frame DataFrame, sub Subscription) []byte {
	var out []byte
	out = protowire.AppendTag(out, 1, protowire.BytesType)
	out = protowire.AppendString(out, frame.Source)
	out = protowire.AppendTag(out, 2, protowire.BytesType)
	out = protowire.AppendString(out, frame.Group)
	out = protowire.AppendTag(out, 3, protowire.VarintType)
	out = protowire.AppendVarint(out, uint64(frame.Timestamp.UnixMilli()))

	merged := make(map[string]any, len(frame.Values))
	maps.Copy(merged, frame.Values)
	if sub.Params != nil && len(sub.Params.StaticTags) > 0 {
		for k, v := range normalizeStaticTags(sub.Params.StaticTags) {
			merged[k] = v
		}
	}

	keys := make([]string, 0, len(merged))
	for k := range merged {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	for _, k := range keys {
		itemBytes := encodeProtoDataItemValue(k, merged[k])
		out = protowire.AppendTag(out, 4, protowire.BytesType)
		out = protowire.AppendBytes(out, itemBytes)
	}

	if uploadErr && len(frame.Errors) > 0 {
		errKeys := make([]string, 0, len(frame.Errors))
		for k := range frame.Errors {
			errKeys = append(errKeys, k)
		}
		sort.Strings(errKeys)
		for _, k := range errKeys {
			var itemBytes []byte
			itemBytes = protowire.AppendTag(itemBytes, 1, protowire.BytesType)
			itemBytes = protowire.AppendString(itemBytes, k)
			itemBytes = protowire.AppendTag(itemBytes, 3, protowire.VarintType)
			itemBytes = protowire.AppendVarint(itemBytes, uint64(int32(frame.Errors[k])))
			out = protowire.AppendTag(out, 4, protowire.BytesType)
			out = protowire.AppendBytes(out, itemBytes)
		}
	}
	return out
}

func encodeProtoDataItemValue(name string, val any) []byte {
	var valBytes []byte
	switch v := val.(type) {
	case int:
		valBytes = protowire.AppendTag(valBytes, 1, protowire.VarintType)
		valBytes = protowire.AppendVarint(valBytes, uint64(int64(v)))
	case int32:
		valBytes = protowire.AppendTag(valBytes, 1, protowire.VarintType)
		valBytes = protowire.AppendVarint(valBytes, uint64(int64(v)))
	case int64:
		valBytes = protowire.AppendTag(valBytes, 1, protowire.VarintType)
		valBytes = protowire.AppendVarint(valBytes, uint64(v))
	case uint64:
		valBytes = protowire.AppendTag(valBytes, 1, protowire.VarintType)
		valBytes = protowire.AppendVarint(valBytes, v)
	case float32:
		valBytes = protowire.AppendTag(valBytes, 2, protowire.Fixed32Type)
		valBytes = protowire.AppendFixed32(valBytes, math.Float32bits(v))
	case float64:
		valBytes = protowire.AppendTag(valBytes, 2, protowire.Fixed32Type)
		valBytes = protowire.AppendFixed32(valBytes, math.Float32bits(float32(v)))
	case bool:
		valBytes = protowire.AppendTag(valBytes, 4, protowire.VarintType)
		valBytes = protowire.AppendVarint(valBytes, protowire.EncodeBool(v))
	case string:
		valBytes = protowire.AppendTag(valBytes, 3, protowire.BytesType)
		valBytes = protowire.AppendString(valBytes, v)
	default:
		b, _ := json.Marshal(v)
		valBytes = protowire.AppendTag(valBytes, 3, protowire.BytesType)
		valBytes = protowire.AppendString(valBytes, string(b))
	}

	var item []byte
	item = protowire.AppendTag(item, 1, protowire.BytesType)
	item = protowire.AppendString(item, name)
	item = protowire.AppendTag(item, 2, protowire.BytesType)
	item = protowire.AppendBytes(item, valBytes)
	return item
}
