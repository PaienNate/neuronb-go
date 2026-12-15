package mqttv2

import (
	"encoding/json"
	"errors"
	"math"
	"strings"
	"testing"
	"time"

	nb "github.com/PaienNate/neuronb-go"
)

func TestTemplateCompileValidation(t *testing.T) {
	validData := []string{
		`{"timestamp":"${timestamp}","device":"${device}","group":"${group}","tags":"${tags}"}`,
		`{"ts": ${timestamp}, "tags": ${tags_kv}, "gw": "${properties[gateway_id]}", "props": "${properties}"}`,
		`{"t_utc": "${TIME_UTC}", "t_fmt": "${TIME:%Y-%m-%d %H:%M:%S}", "t_tag": "${TIME_UTC(tags[temp].sourceTimestamp)}"}`,
		`{"${device}_${group}": "${tags[temp].unit}"}`,
	}
	for _, tpl := range validData {
		if _, err := compileTemplate(tpl, tmplKindData); err != nil {
			t.Fatalf("expected valid data-template %s, got err: %v", tpl, err)
		}
	}

	validTag := []string{
		`{"name":"${tag.name}","value":${tag.value},"timestamp":"${tag.timestamp}","quality":"${tag.quality}","description":"${tag.description}","unit":"${tag.unit}","error":"${tag.error}","type":"${tag.type}"}`,
		`{"${tag.name}": "${tag.value}", "src_ts": "${TIME_UTC(tag.sourceTimestamp)}"}`,
	}
	for _, tpl := range validTag {
		if _, err := compileTemplate(tpl, tmplKindTag); err != nil {
			t.Fatalf("expected valid tag-template %s, got err: %v", tpl, err)
		}
	}

	invalidCases := []struct {
		kind tmplKind
		tpl  string
		want string
	}{
		{tmplKindData, `{"v": "${tag.value}"}`, "can only be used in the tag template"},
		{tmplKindData, `{"t": "${TIME_UTC(tag.timestamp)}"}`, "can only be used in the tag template"},
		{tmplKindTag, `{"all": "${tags}"}`, "cannot be used in the tag template"},
		{tmplKindTag, `{"kv": "${tags_kv}"}`, "cannot be used in the tag template"},
		{tmplKindTag, `{"one": "${tags[temp].value}"}`, "cannot be used in the tag template"},
		{tmplKindTag, `{"t": "${TIME_UTC(tags[temp].timestamp)}"}`, "cannot be used in the tag template"},
		{tmplKindData, `{"x": "${unknown_var}"}`, "unknown variable"},
		{tmplKindData, `{"p": "${properties[]}"}`, "empty property key"},
		{tmplKindTag, `{"t": "${TIME_UTC(tag.value)}"}`, "is not a timestamp"},
		{tmplKindData, `{"t": "${TIME:}"}`, "invalid time format"},
		{tmplKindData, `{invalid json`, "invalid JSON"},
	}
	for _, tc := range invalidCases {
		if _, err := compileTemplate(tc.tpl, tc.kind); err == nil {
			t.Fatalf("expected error for %q, got nil", tc.tpl)
		} else if !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("expected error containing %q for %q, got %v", tc.want, tc.tpl, err)
		}
	}
}

func TestTemplateMetaAliasesAndOmission(t *testing.T) {
	dataTmpl, err := compileTemplate(`{
		"timestamp": ${timestamp},
		"device": "${device}",
		"group": "${group}",
		"sub_topic": "${sub_topic}",
		"gateway_id": "${properties[gateway_id]}",
		"missing_prop": "${properties[nope]}",
		"properties": "${properties}",
		"temp_unit": "${tags[temp].unit}",
		"temp_desc": "${tags[temp].description}",
		"temp_src_utc": "${TIME_UTC(tags[temp].sourceTimestamp)}",
		"tags": "${tags}",
		"tags_kv": "${tags_kv}"
	}`, tmplKindData)
	if err != nil {
		t.Fatalf("compile data-template: %v", err)
	}
	tagTmpl, err := compileTemplate(`{
		"name": "${tag.name}",
		"value": ${tag.value},
		"timestamp": "${tag.timestamp}",
		"sourceTimestamp": "${tag.sourceTimestamp}",
		"serverTimestamp": "${tag.serverTimestamp}",
		"quality": "${tag.quality}",
		"description": "${tag.description}",
		"unit": "${tag.unit}",
		"type": "${tag.type}",
		"error": "${tag.error}"
	}`, tmplKindTag)
	if err != nil {
		t.Fatalf("compile tag-template: %v", err)
	}

	ts := time.Date(2026, 6, 15, 10, 20, 30, 456000000, time.UTC)
	srcTsMs := time.Date(2026, 6, 15, 10, 20, 29, 123000000, time.UTC).UnixMilli()
	srvTsMs := time.Date(2026, 6, 15, 10, 20, 30, 200000000, time.UTC).UnixMilli()

	frame := nb.DataFrame{
		Source:    "plc-01",
		Group:     "g1",
		Timestamp: ts,
		Values: map[string]any{
			"temp":  float64(25.5),
			"plain": int64(42),
		},
		Errors: map[string]int{
			"broken": 3001,
		},
		Metas: map[string]map[string]any{
			"temp": {
				"q":                192,
				"source_timestamp": srcTsMs,
				"server_timestamp": srvTsMs,
				"desc":             "Spindle Temp",
				"unit":             "C",
			},
		},
	}
	props := map[string]any{
		"gateway_id": "FT84321554903",
		"plant":      "East",
	}

	raw, err := renderCompiledPayload(dataTmpl, tagTmpl, "mqtt-v2-app", "neuron/mqtt-v2-app/plc-01/data", props, frame, nb.Subscription{})
	if err != nil {
		t.Fatalf("render failed: %v", err)
	}

	var got map[string]any
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatalf("unmarshal rendered JSON: %v\nraw=%s", err, string(raw))
	}

	if got["gateway_id"] != "FT84321554903" {
		t.Fatalf("expected gateway_id FT84321554903, got %v", got["gateway_id"])
	}
	if _, exists := got["missing_prop"]; exists {
		t.Fatalf("expected missing_prop to be omitted, got %v", got["missing_prop"])
	}
	if got["temp_unit"] != "C" || got["temp_desc"] != "Spindle Temp" {
		t.Fatalf("expected tags[temp].unit/description, got unit=%v desc=%v", got["temp_unit"], got["temp_desc"])
	}
	if got["temp_src_utc"] != "2026-06-15T10:20:29.123Z" {
		t.Fatalf("expected temp_src_utc 2026-06-15T10:20:29.123Z, got %v", got["temp_src_utc"])
	}

	tagsKV := got["tags_kv"].(map[string]any)
	tempTag := tagsKV["temp"].(map[string]any)
	if tempTag["quality"] != float64(192) {
		t.Fatalf("expected quality alias q->192, got %v", tempTag["quality"])
	}
	if tempTag["sourceTimestamp"] != float64(srcTsMs) || tempTag["serverTimestamp"] != float64(srvTsMs) {
		t.Fatalf("expected sourceTimestamp & serverTimestamp aliases, got %v", tempTag)
	}
	if tempTag["timestamp"] != float64(srcTsMs) {
		t.Fatalf("expected tag.timestamp to fall back to sourceTimestamp alias, got %v", tempTag["timestamp"])
	}
	if tempTag["type"] != "DOUBLE" {
		t.Fatalf("expected Neuron type DOUBLE, got %v", tempTag["type"])
	}
	if _, hasErr := tempTag["error"]; hasErr {
		t.Fatalf("normal tag should not have error field: %v", tempTag)
	}

	plainTag := tagsKV["plain"].(map[string]any)
	for _, omitted := range []string{"timestamp", "sourceTimestamp", "serverTimestamp", "quality", "description", "unit", "error"} {
		if _, exists := plainTag[omitted]; exists {
			t.Fatalf("expected %q to be omitted on plain tag, got %v", omitted, plainTag)
		}
	}
	if plainTag["type"] != "INT64" {
		t.Fatalf("expected plain type INT64, got %v", plainTag["type"])
	}

	brokenTag := tagsKV["broken"].(map[string]any)
	if brokenTag["error"] != float64(3001) {
		t.Fatalf("expected broken error=3001, got %v", brokenTag)
	}
	if _, hasVal := brokenTag["value"]; hasVal {
		t.Fatalf("error tag must omit value: %v", brokenTag)
	}
}

func TestTemplateErrorOmittedWhenTagErrorUnused(t *testing.T) {
	dataTmpl, err := compileTemplate(`{"tags":"${tags}"}`, tmplKindData)
	if err != nil {
		t.Fatal(err)
	}
	tagTmpl, err := compileTemplate(`{"name":"${tag.name}","value":"${tag.value}"}`, tmplKindTag)
	if err != nil {
		t.Fatal(err)
	}
	if tagTmpl.reportsError {
		t.Fatalf("expected reportsError=false when ${tag.error} is not in tag-template")
	}

	// Only error tags + NaN -> should return ErrSkipPublish
	frame := nb.DataFrame{
		Source:    "dev1",
		Group:     "g1",
		Timestamp: time.Now(),
		Values:    map[string]any{"bad_nan": math.NaN()},
		Errors:    map[string]int{"err_tag": 1005},
	}
	if _, err := renderCompiledPayload(dataTmpl, tagTmpl, "app", "t", nil, frame, nb.Subscription{}); !errors.Is(err, nb.ErrSkipPublish) {
		t.Fatalf("expected ErrSkipPublish when all tags are errored and ${tag.error} unused, got %v", err)
	}

	// Mixed good + error -> only good tag is emitted
	frame.Values["ok"] = 123
	raw, err := renderCompiledPayload(dataTmpl, tagTmpl, "app", "t", nil, frame, nb.Subscription{})
	if err != nil {
		t.Fatalf("render mixed frame: %v", err)
	}
	if strings.Contains(string(raw), "err_tag") || strings.Contains(string(raw), "bad_nan") {
		t.Fatalf("error tags should have been filtered out: %s", string(raw))
	}
}

func TestTemplateTimeFormattingAndDynamicKeys(t *testing.T) {
	dataTmpl, err := compileTemplate(`{
		"utc": "${TIME_UTC}",
		"unix": ${TIME_UNIX},
		"custom": "${TIME:%Y/%m/%d}",
		"local": "${TIME_LOCAL}",
		"rfc3339": "${TIME_RFC3339}",
		"kv": "${tags_kv}",
		"dyn_${device}": "${tags[a]}"
	}`, tmplKindData)
	if err != nil {
		t.Fatal(err)
	}
	tagTmpl, err := compileTemplate(`{"${tag.name}": ${tag.value}, "ts_fmt": "${TIME:%H:%M:%S(tag.timestamp)}"}`, tmplKindTag)
	if err != nil {
		t.Fatal(err)
	}

	ts := time.Date(2026, 3, 5, 14, 9, 8, 7000000, time.UTC)
	frame := nb.DataFrame{
		Source:    "devA",
		Group:     "g1",
		Timestamp: ts,
		Values:    map[string]any{"a": 99},
		Metas: map[string]map[string]any{
			"a": {"t": ts.UnixMilli()},
		},
	}
	raw, err := renderCompiledPayload(dataTmpl, tagTmpl, "app", "sub/t", nil, frame, nb.Subscription{})
	if err != nil {
		t.Fatalf("render failed: %v", err)
	}

	var got map[string]any
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if got["utc"] != "2026-03-05T14:09:08.007Z" {
		t.Fatalf("unexpected TIME_UTC: %v", got["utc"])
	}
	if got["unix"] != float64(ts.Unix()) {
		t.Fatalf("unexpected TIME_UNIX: %v", got["unix"])
	}
	expectedCustom := ts.Local().Format("2006/01/02")
	if got["custom"] != expectedCustom {
		t.Fatalf("expected custom %q, got %v", expectedCustom, got["custom"])
	}
	expectedLocal := ts.Local().Format("2006-01-02 15:04:05.000")
	if got["local"] != expectedLocal {
		t.Fatalf("expected local %q, got %v", expectedLocal, got["local"])
	}
	dynObj := got["dyn_devA"].(map[string]any)
	if dynObj["a"] != float64(99) {
		t.Fatalf("expected dynamic tag key 'a'=99, got %v", dynObj)
	}
	if dynObj["ts_fmt"] != ts.Local().Format("15:04:05") {
		t.Fatalf("unexpected tag TIME strftime: %v", dynObj["ts_fmt"])
	}
}

func TestSourcePropertiesHookAndStatePayload(t *testing.T) {
	eng, err := nb.New()
	if err != nil {
		t.Fatal(err)
	}
	src := eng.EmbedSource("gw_dev_1", "telemetry").SetProperties(map[string]any{
		"gateway_id": "FT84321554903",
		"model":      "CNC-X5",
	})
	props := src.Properties()
	if props["gateway_id"] != "FT84321554903" || props["model"] != "CNC-X5" {
		t.Fatalf("unexpected source properties: %v", props)
	}

	// Verify fixed fields win over colliding properties in retained device state
	stateBytes := buildDeviceStatePayload(1700000000000, "gw_dev_1", nb.LinkStateConnected, nb.RunningStateRunning, map[string]any{
		"gateway_id": "FT84321554903",
		"name":       "spoofed-name",
		"state":      999,
	}, map[string]any{
		"area": "A1",
	})
	var st map[string]any
	if err := json.Unmarshal(stateBytes, &st); err != nil {
		t.Fatal(err)
	}
	if st["name"] != "gw_dev_1" || st["state"] != float64(1) {
		t.Fatalf("fixed fields must win over properties: %v", st)
	}
	if st["gateway_id"] != "FT84321554903" || st["area"] != "A1" {
		t.Fatalf("expected properties & static tags in state: %v", st)
	}
}
