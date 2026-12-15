package mqtt

import (
	"encoding/json"
	"testing"

	nb "github.com/PaienNate/neuronb-go"
)

func TestMQTTv1CrossGroupGTagsWrite(t *testing.T) {
	var written []nb.WriteRequest
	inst := New().NewInstance("mq1", nb.RuntimeHooks{
		OnWrite: func(req nb.WriteRequest) error {
			if req.Tag == "readonly_tag" {
				return nb.ErrTagNotWritable
			}
			written = append(written, req)
			return nil
		},
	}).(*instance)

	resp := inst.processWriteReq([]byte(`{
		"uuid": "g-1",
		"node": "plc-1",
		"groups": [
			{"group": "g1", "tags": [{"tag": "a", "value": 1}]},
			{"group": "g2", "tags": [{"tag": "b", "value": true}]}
		]
	}`))
	var out struct {
		UUID  string `json:"uuid"`
		Error int    `json:"error"`
	}
	if err := json.Unmarshal(resp, &out); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if out.UUID != "g-1" || out.Error != 0 || len(written) != 2 {
		t.Fatalf("unexpected gtags result: out=%+v written=%+v", out, written)
	}
	if written[0].Group != "g1" || written[0].Tag != "a" || written[1].Group != "g2" || written[1].Tag != "b" {
		t.Fatalf("unexpected write order: %+v", written)
	}

	// Read-only tag returns Neuron error code 2012.
	respRO := inst.processWriteReq([]byte(`{"uuid":"ro-1","node":"plc-1","group":"g1","tag":"readonly_tag","value":5}`))
	_ = json.Unmarshal(respRO, &out)
	if out.UUID != "ro-1" || out.Error != 2012 {
		t.Fatalf("expected 2012 for read-only tag, got %+v", out)
	}
}
