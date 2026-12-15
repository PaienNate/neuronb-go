package northbound_test

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/gin-gonic/gin"

	nb "github.com/PaienNate/neuronb-go"
	"github.com/PaienNate/neuronb-go/webui"
)

func TestHTTPReadWriteAndHostMiddleware(t *testing.T) {
	gin.SetMode(gin.TestMode)

	eng, err := nb.New()
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	var (
		mu     sync.Mutex
		writes []nb.WriteRequest
	)
	eng.EmbedSource("PLC-01", "g1", "g2").OnWrite(func(req nb.WriteRequest) error {
		mu.Lock()
		writes = append(writes, req)
		mu.Unlock()
		return nil
	})
	eng.Publish(nb.DataFrame{
		Source:    "PLC-01",
		Group:     "g1",
		Timestamp: time.Now(),
		Values: map[string]any{
			"temp":     26.5,
			"pressure": 101.2,
			"rpm":      1500,
		},
		Errors: map[string]int{
			"sensor_err": 3001,
		},
		Metas: map[string]map[string]any{
			"temp": {"unit": "C", "description": "Spindle Temp"},
		},
	})

	var auditTrail []string
	authMW := func(c *gin.Context) {
		if c.GetHeader("X-Host-Token") != "valid-token" {
			c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": "unauthorized"})
			return
		}
		c.Next()
	}
	writeRoleMW := func(c *gin.Context) {
		if c.GetHeader("X-Role") != "operator" {
			c.AbortWithStatusJSON(http.StatusForbidden, gin.H{"error": "write forbidden"})
			return
		}
		auditTrail = append(auditTrail, "before:"+c.Request.URL.Path)
		c.Next()
		auditTrail = append(auditTrail, "after:"+c.Request.URL.Path)
	}

	r := gin.New()
	webui.MountGin(r, "/nb", eng,
		webui.WithAuthMiddleware(authMW),
		webui.WithWriteMiddleware(writeRoleMW),
	)

	doReq := func(method, path string, body any, headers map[string]string) *httptest.ResponseRecorder {
		var buf bytes.Buffer
		if body != nil {
			_ = json.NewEncoder(&buf).Encode(body)
		}
		req := httptest.NewRequest(method, path, &buf)
		if body != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		for k, v := range headers {
			req.Header.Set(k, v)
		}
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, req)
		return rec
	}

	// 1. Static UI root remains accessible without host API token.
	if rec := doReq(http.MethodGet, "/nb/", nil, nil); rec.Code != http.StatusOK {
		t.Fatalf("expected /nb/ static UI 200, got %d", rec.Code)
	}

	// 2. API endpoints require host AuthMiddleware.
	if rec := doReq(http.MethodGet, "/nb/api/v1/apps", nil, nil); rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected /nb/api/v1/apps 401 without token, got %d", rec.Code)
	}
	if rec := doReq(http.MethodPost, "/nb/api/v2/read", map[string]any{"node": "PLC-01", "group": "g1"}, nil); rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected /nb/api/v2/read 401 without token, got %d", rec.Code)
	}

	authHdr := map[string]string{"X-Host-Token": "valid-token"}

	// 3. POST /api/v2/read with desc filter & whitelist.
	rec := doReq(http.MethodPost, "/nb/api/v2/read", map[string]any{
		"node":  "PLC-01",
		"group": "g1",
		"desc":  "spindle",
	}, authHdr)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected /api/v2/read 200, got %d body=%s", rec.Code, rec.Body.String())
	}
	var readResp struct {
		Tags []struct {
			Name  string         `json:"name"`
			Value any            `json:"value"`
			Error int            `json:"error"`
			Metas map[string]any `json:"metas"`
		} `json:"tags"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &readResp); err != nil {
		t.Fatal(err)
	}
	if len(readResp.Tags) != 1 || readResp.Tags[0].Name != "temp" || readResp.Tags[0].Value != float64(26.5) {
		t.Fatalf("unexpected filtered read tags: %+v", readResp.Tags)
	}

	// 4. POST /api/v2/read/paginate (normal pagination + is_error filter).
	rec = doReq(http.MethodPost, "/nb/api/v2/read/paginate", map[string]any{
		"node":         "PLC-01",
		"group":        "g1",
		"current_page": 1,
		"page_size":    2,
	}, authHdr)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected paginate 200, got %d body=%s", rec.Code, rec.Body.String())
	}
	var pagResp struct {
		Meta struct {
			CurrentPage int `json:"current_page"`
			PageSize    int `json:"page_size"`
			Total       int `json:"total"`
		} `json:"meta"`
		Tags []map[string]any `json:"tags"`
	}
	_ = json.Unmarshal(rec.Body.Bytes(), &pagResp)
	if pagResp.Meta.Total != 4 || len(pagResp.Tags) != 2 {
		t.Fatalf("unexpected paginate result: %+v", pagResp)
	}

	rec = doReq(http.MethodPost, "/nb/api/v2/read/paginate", map[string]any{
		"node":     "PLC-01",
		"group":    "g1",
		"is_error": true,
	}, authHdr)
	_ = json.Unmarshal(rec.Body.Bytes(), &pagResp)
	if pagResp.Meta.Total != 1 || pagResp.Tags[0]["name"] != "sensor_err" {
		t.Fatalf("expected only sensor_err when is_error=true, got %+v", pagResp)
	}

	// 5. Write endpoints enforce WithWriteMiddleware RBAC (403 without operator role).
	rec = doReq(http.MethodPost, "/nb/api/v2/write", map[string]any{
		"node": "PLC-01", "group": "g1", "tag": "sp", "value": 42,
	}, authHdr)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("expected /api/v2/write 403 without operator role, got %d", rec.Code)
	}

	opHdr := map[string]string{"X-Host-Token": "valid-token", "X-Role": "operator"}

	// 6. POST /api/v2/write, /api/v2/write/tags, /api/v2/write/gtags succeed with operator role.
	if rec := doReq(http.MethodPost, "/nb/api/v2/write", map[string]any{
		"node": "PLC-01", "group": "g1", "tag": "sp", "value": 42,
	}, opHdr); rec.Code != http.StatusOK {
		t.Fatalf("write single failed: %d %s", rec.Code, rec.Body.String())
	}

	if rec := doReq(http.MethodPost, "/nb/api/v2/write/tags", map[string]any{
		"node":  "PLC-01",
		"group": "g1",
		"tags":  []map[string]any{{"tag": "a", "value": 1}, {"tag": "b", "value": 2}},
	}, opHdr); rec.Code != http.StatusOK {
		t.Fatalf("write tags failed: %d %s", rec.Code, rec.Body.String())
	}

	if rec := doReq(http.MethodPost, "/nb/api/v2/write/gtags", map[string]any{
		"node": "PLC-01",
		"groups": []map[string]any{
			{"group": "g1", "tags": []map[string]any{{"tag": "c", "value": true}}},
			{"group": "g2", "tags": []map[string]any{{"tag": "d", "value": "run"}}},
		},
	}, opHdr); rec.Code != http.StatusOK {
		t.Fatalf("write gtags failed: %d %s", rec.Code, rec.Body.String())
	}

	mu.Lock()
	gotCount := len(writes)
	mu.Unlock()
	if gotCount != 5 {
		t.Fatalf("expected 5 total write dispatches, got %d", gotCount)
	}
	if len(auditTrail) != 6 || auditTrail[0] != "before:/nb/api/v2/write" || auditTrail[1] != "after:/nb/api/v2/write" {
		t.Fatalf("expected native Gin around-middleware execution, got %v", auditTrail)
	}
}

func TestDisableWriteAPI(t *testing.T) {
	gin.SetMode(gin.TestMode)
	eng, err := nb.New()
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()
	eng.PublishValues("PLC-01", "g1", map[string]any{"temp": 20})

	r := gin.New()
	webui.MountGin(r, "", eng, webui.WithDisableWriteAPI(true))

	// Read still works
	req := httptest.NewRequest(http.MethodPost, "/api/v2/read", bytes.NewBufferString(`{"node":"PLC-01","group":"g1"}`))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected /api/v2/read 200 when write API disabled, got %d", rec.Code)
	}

	// Write is not registered -> 404
	wReq := httptest.NewRequest(http.MethodPost, "/api/v2/write", bytes.NewBufferString(`{"node":"PLC-01","group":"g1","tag":"temp","value":1}`))
	wReq.Header.Set("Content-Type", "application/json")
	wRec := httptest.NewRecorder()
	r.ServeHTTP(wRec, wReq)
	if wRec.Code != http.StatusNotFound {
		t.Fatalf("expected /api/v2/write 404 when disabled, got %d", wRec.Code)
	}
}
