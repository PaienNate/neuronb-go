package main

import (
	"testing"
)

func TestParseA11SingleObjectPayload(t *testing.T) {
	// Exact format from A11_PLATFORM_APP/2.json
	raw := `{
		"mid": "",
		"timestamp": "1741330447484",
		"module": "baseline_check",
		"mark": "",
		"deviceId": "middle_industry_host_security_guard_system_a2fe463065cdb7ab",
		"model": "middle_industry_host_security_guard_system",
		"data": {
			"dev_ip": {"val": "10.201.250.1"},
			"dev_name": {"val": "ad_win7_64"},
			"score": {"val": "100"},
			"policy_result": {"val": "失败"},
			"empty_field": {"val": ""}
		},
		"token": ""
	}`
	topic := "v1/FT84321554903/host/middle_industry_host_security_guard_system_a2fe463065cdb7ab/data"

	tmeta, frames, err := ParseA11Payload(topic, []byte(raw), true)
	if err != nil {
		t.Fatalf("ParseA11Payload failed: %v", err)
	}
	if tmeta.GatewayID != "FT84321554903" || tmeta.Category != "host" {
		t.Fatalf("unexpected topic meta: %+v", tmeta)
	}
	if len(frames) != 1 {
		t.Fatalf("expected 1 frame, got %d", len(frames))
	}
	f := frames[0]
	if f.Source != "middle_industry_host_security_guard_system_a2fe463065cdb7ab" || f.Group != "baseline_check" {
		t.Fatalf("unexpected source/group: %s/%s", f.Source, f.Group)
	}
	if f.Timestamp.UnixMilli() != 1741330447484 {
		t.Fatalf("unexpected timestamp: %d", f.Timestamp.UnixMilli())
	}
	if f.Values["score"] != int64(100) {
		t.Fatalf("expected score=int64(100), got %T(%v)", f.Values["score"], f.Values["score"])
	}
	if f.Values["dev_ip"] != "10.201.250.1" {
		t.Fatalf("expected dev_ip string, got %v", f.Values["dev_ip"])
	}
	if f.Properties["gateway_id"] != "FT84321554903" || f.Properties["model"] != "middle_industry_host_security_guard_system" {
		t.Fatalf("unexpected properties: %+v", f.Properties)
	}
}

func TestParseA11ArrayPayload(t *testing.T) {
	raw := `[
		{
			"timestamp": "1741330450000",
			"module": "running_params",
			"data": {
				"temperature": {"val": "28.65"},
				"running": {"val": "true"},
				"code": {"val": "00123"}
			}
		},
		{
			"timestamp": "1741330451000",
			"module": "alarm_status",
			"data": {
				"fault_code": {"val": "0"}
			}
		}
	]`
	topic := "v1/FT84321554903/plc/siemens_s7_1200_817b8d655368430b/data"

	_, frames, err := ParseA11Payload(topic, []byte(raw), true)
	if err != nil {
		t.Fatalf("ParseA11Payload array failed: %v", err)
	}
	if len(frames) != 2 {
		t.Fatalf("expected 2 frames, got %d", len(frames))
	}
	if frames[0].Source != "siemens_s7_1200_817b8d655368430b" || frames[0].Group != "running_params" {
		t.Fatalf("unexpected frame 0 source/group: %s/%s", frames[0].Source, frames[0].Group)
	}
	if frames[0].Values["temperature"] != float64(28.65) {
		t.Fatalf("expected float64(28.65), got %T(%v)", frames[0].Values["temperature"], frames[0].Values["temperature"])
	}
	if frames[0].Values["running"] != true {
		t.Fatalf("expected bool(true), got %T(%v)", frames[0].Values["running"], frames[0].Values["running"])
	}
	if frames[0].Values["code"] != "00123" {
		t.Fatalf("expected leading-zero string '00123', got %T(%v)", frames[0].Values["code"], frames[0].Values["code"])
	}
	if frames[0].Properties["model"] != "siemens_s7_1200" {
		t.Fatalf("expected derived model 'siemens_s7_1200', got %v", frames[0].Properties["model"])
	}
}
