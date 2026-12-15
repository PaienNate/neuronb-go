package northbound

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
)

// ParseNeuronSchema parses a Neuron plugin JSON schema file while preserving
// the exact field declaration order from the JSON object.
func ParseNeuronSchema(raw []byte) ([]SchemaField, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	tok, err := dec.Token()
	if err != nil {
		return nil, fmt.Errorf("read schema start token: %w", err)
	}
	if delim, ok := tok.(json.Delim); !ok || delim != '{' {
		return nil, fmt.Errorf("schema root must be a JSON object")
	}

	var fields []SchemaField
	for dec.More() {
		keyTok, err := dec.Token()
		if err != nil {
			return nil, fmt.Errorf("read schema field key: %w", err)
		}
		key, ok := keyTok.(string)
		if !ok {
			return nil, fmt.Errorf("schema key must be string")
		}

		var field SchemaField
		if err := dec.Decode(&field); err != nil {
			return nil, fmt.Errorf("decode schema field %q: %w", key, err)
		}
		field.Key = key
		if field.Attribute == "" {
			field.Attribute = "optional"
		}
		fields = append(fields, field)
	}
	return fields, nil
}

// MustParseNeuronSchema parses embedded Neuron schema JSON and panics on invalid syntax.
func MustParseNeuronSchema(raw []byte) []SchemaField {
	fields, err := ParseNeuronSchema(raw)
	if err != nil {
		panic(err)
	}
	return fields
}

// ExpandSchemaDefaults clones schema fields and resolves Neuron's ${random_str}
// placeholder in string defaults with a fresh random suffix.
func ExpandSchemaDefaults(fields []SchemaField) []SchemaField {
	randStr := randomHex(4)
	out := make([]SchemaField, len(fields))
	for i, f := range fields {
		cp := f
		if s, ok := f.Default.(string); ok && strings.Contains(s, "${random_str}") {
			cp.Default = strings.ReplaceAll(s, "${random_str}", randStr)
		}
		out[i] = cp
	}
	return out
}

func randomHex(nBytes int) string {
	buf := make([]byte, nBytes)
	_, _ = rand.Read(buf)
	return hex.EncodeToString(buf)
}
