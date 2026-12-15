package mqttv2

import (
	"encoding/json"
	"testing"
	"time"

	nb "github.com/PaienNate/neuronb-go"
)

func TestMQTTv2WriteProtocolOfficialAndAutoGroup(t *testing.T) {
	frames := map[string]nb.DataFrame{
		"plc1/telemetry": {
			Source: "plc1", Group: "telemetry", Timestamp: time.Now(),
			Values: map[string]any{"temp": 25.0},
		},
		"plc1/ctrl": {
			Source: "plc1", Group: "ctrl", Timestamp: time.Now(),
			Values: map[string]any{"setpoint": 50.0},
		},
	}

	var written []nb.WriteRequest
	inst := New().NewInstance("mv2", nb.RuntimeHooks{
		ReadLatest: func(source, group string) (nb.DataFrame, bool) {
			f, ok := frames[source+"/"+group]
			return f, ok
		},
		IsTagWritable: func(source, group, tag string) bool {
			return group == "ctrl" && tag == "setpoint"
		},
		OnWrite: func(req nb.WriteRequest) error {
			if req.Group != "ctrl" || req.Tag != "setpoint" {
				return nb.ErrTagNotWritable
			}
			written = append(written, req)
			return nil
		},
	}).(*instance)

	inst.OnSubscriptionsChanged([]nb.Subscription{
		{App: "mv2", Source: "plc1", Group: "telemetry"},
		{App: "mv2", Source: "plc1", Group: "ctrl"},
	})

	// 1. Official Neuron MQTT V2 format WITHOUT params.group (auto-resolves across subscribed groups).
	respBytes := inst.processDeviceWrite("plc1", []byte(`{
		"id": "req-42",
		"version": "1.0",
		"params": {
			"values": {
				"setpoint": 66.5,
				"temp": 10.0,
				"missing_tag": 1
			}
		}
	}`))
	var resp struct {
		ID      string         `json:"id"`
		Version string         `json:"version"`
		Error   int            `json:"error"`
		Tags    map[string]int `json:"tags"`
	}
	if err := json.Unmarshal(respBytes, &resp); err != nil {
		t.Fatalf("unmarshal resp: %v", err)
	}
	if resp.ID != "req-42" || resp.Version != "1.0" {
		t.Fatalf("unexpected header: %+v", resp)
	}
	if resp.Tags["setpoint"] != 0 {
		t.Fatalf("expected setpoint=0, got %+v", resp.Tags)
	}
	if resp.Tags["temp"] != 2012 {
		t.Fatalf("expected temp=2012 (not writable), got %+v", resp.Tags)
	}
	if resp.Tags["missing_tag"] != 2015 {
		t.Fatalf("expected missing_tag=2015 (not exist), got %+v", resp.Tags)
	}
	if resp.Error == 0 {
		t.Fatalf("expected non-zero overall error when partial tags fail, got %+v", resp)
	}
	if len(written) != 1 || written[0].Group != "ctrl" || written[0].Tag != "setpoint" || written[0].Value.(float64) != 66.5 {
		t.Fatalf("unexpected written calls: %+v", written)
	}

	// 2. Explicit unsubscribed group -> 2011 (NEU_ERR_GROUP_NOT_SUBSCRIBE).
	respUnsub := inst.processDeviceWrite("plc1", []byte(`{
		"id": 99,
		"params": {"group": "other_grp", "values": {"setpoint": 1}}
	}`))
	var r2 struct {
		ID    int            `json:"id"`
		Error int            `json:"error"`
		Tags  map[string]int `json:"tags"`
	}
	_ = json.Unmarshal(respUnsub, &r2)
	if r2.ID != 99 || r2.Error != 2011 || r2.Tags["setpoint"] != 2011 {
		t.Fatalf("expected 2011 for unsubscribed group, got %+v", r2)
	}

	// 3. Unsupported version -> 1003 (NEU_ERR_PARAM_IS_WRONG).
	respBadVer := inst.processDeviceWrite("plc1", []byte(`{"id":"v","version":"9.9","params":{"values":{"setpoint":1}}}`))
	var r3 struct {
		Error int `json:"error"`
	}
	_ = json.Unmarshal(respBadVer, &r3)
	if r3.Error != 1003 {
		t.Fatalf("expected 1003 for unsupported version, got %+v", r3)
	}

	// 4. Legacy flat format still works.
	written = nil
	respFlat := inst.processDeviceWrite("plc1", []byte(`{"uuid":"u-1","group":"ctrl","tag":"setpoint","value":77}`))
	var r4 struct {
		UUID  string         `json:"uuid"`
		Error int            `json:"error"`
		Tags  map[string]int `json:"tags"`
	}
	_ = json.Unmarshal(respFlat, &r4)
	if r4.UUID != "u-1" || r4.Error != 0 || r4.Tags["setpoint"] != 0 || len(written) != 1 {
		t.Fatalf("legacy flat format failed: resp=%+v written=%+v", r4, written)
	}
}
