package northbound_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	nb "github.com/PaienNate/neuronb-go"
	"github.com/PaienNate/neuronb-go/plugins/webhook"
)

func TestDiskOfflineQueueCrashRecoveryAndStrictFIFO(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "app-wal")
	policy := nb.CachePolicy{
		Enabled:      true,
		MaxMemBytes:  256 * 1024,
		MaxDiskBytes: 2 * 1024 * 1024,
		SyncInterval: 20 * time.Millisecond,
	}

	q, err := nb.NewDiskOfflineQueue(dir, policy)
	if err != nil {
		t.Fatalf("open DiskOfflineQueue: %v", err)
	}
	ctx := context.Background()
	for i := 1; i <= 10; i++ {
		if _, err := q.Enqueue(ctx, nb.CacheItem{
			Target:  "t/data",
			QoS:     1,
			Payload: []byte(fmt.Sprintf("msg-%02d", i)),
		}); err != nil {
			t.Fatalf("enqueue %d: %v", i, err)
		}
	}
	if q.Len() != 10 {
		t.Fatalf("expected len 10, got %d", q.Len())
	}

	// Ack first 3 messages before simulated crash/restart.
	for i := 1; i <= 3; i++ {
		item, ok, err := q.Peek(ctx)
		if err != nil || !ok {
			t.Fatalf("peek %d: ok=%v err=%v", i, ok, err)
		}
		want := fmt.Sprintf("msg-%02d", i)
		if string(item.Payload) != want {
			t.Fatalf("expected %s, got %s", want, string(item.Payload))
		}
		if err := q.Ack(ctx, item.ID); err != nil {
			t.Fatalf("ack %d: %v", i, err)
		}
	}
	if err := q.Close(); err != nil {
		t.Fatalf("close before restart: %v", err)
	}

	// Reopen on the same directory and verify exact FIFO continuation 04..10.
	q2, err := nb.NewDiskOfflineQueue(dir, policy)
	if err != nil {
		t.Fatalf("reopen DiskOfflineQueue: %v", err)
	}
	defer q2.Close()

	if q2.Len() != 7 {
		t.Fatalf("expected 7 pending items after reopen, got %d", q2.Len())
	}
	for i := 4; i <= 10; i++ {
		item, ok, err := q2.Peek(ctx)
		if err != nil || !ok {
			t.Fatalf("reopen peek %d: ok=%v err=%v", i, ok, err)
		}
		want := fmt.Sprintf("msg-%02d", i)
		if string(item.Payload) != want {
			t.Fatalf("after reopen expected %s, got %s", want, string(item.Payload))
		}
		if err := q2.Ack(ctx, item.ID); err != nil {
			t.Fatalf("reopen ack %d: %v", i, err)
		}
	}
	if q2.Len() != 0 {
		t.Fatalf("expected empty queue after draining, got %d", q2.Len())
	}
}

func TestDiskOfflineQueueCorruptTailTruncation(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "corrupt-wal")
	policy := nb.CachePolicy{
		Enabled:      true,
		MaxMemBytes:  128 * 1024,
		MaxDiskBytes: 1024 * 1024,
	}

	q, err := nb.NewDiskOfflineQueue(dir, policy)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	for i := 1; i <= 3; i++ {
		if _, err := q.Enqueue(ctx, nb.CacheItem{Target: "t", Payload: []byte(fmt.Sprintf("ok-%d", i))}); err != nil {
			t.Fatal(err)
		}
	}
	_ = q.Close()

	// Append half-written / corrupted bytes to the active segment file.
	segPath := filepath.Join(dir, "00000001.seg")
	f, err := os.OpenFile(segPath, os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = f.Write([]byte("NBQ1\x00\x00\x00\x00\xde\xad\xbe\xefhalf-written-powerloss"))
	_ = f.Close()

	q2, err := nb.NewDiskOfflineQueue(dir, policy)
	if err != nil {
		t.Fatalf("reopen after corrupt tail: %v", err)
	}
	defer q2.Close()

	if q2.Len() != 3 {
		t.Fatalf("expected 3 valid items after truncating corrupt tail, got %d", q2.Len())
	}
	// Enqueue one more item to verify segment stays writable cleanly.
	if _, err := q2.Enqueue(ctx, nb.CacheItem{Target: "t", Payload: []byte("ok-4")}); err != nil {
		t.Fatalf("enqueue after recovery: %v", err)
	}
	for i := 1; i <= 4; i++ {
		item, ok, err := q2.Peek(ctx)
		if err != nil || !ok || string(item.Payload) != fmt.Sprintf("ok-%d", i) {
			t.Fatalf("item %d mismatch: got %q ok=%v err=%v", i, string(item.Payload), ok, err)
		}
		_ = q2.Ack(ctx, item.ID)
	}
}

func TestDiskOfflineQueueSegmentEviction(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "evict-wal")
	policy := nb.CachePolicy{
		Enabled:      true,
		MaxMemBytes:  16 * 1024,
		MaxDiskBytes: 64 * 1024, // rotates segments at 16KB, evicts oldest segments once > 64KB
	}

	q, err := nb.NewDiskOfflineQueue(dir, policy)
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()

	ctx := context.Background()
	chunk := make([]byte, 2048)
	totalEvicted := 0
	for i := 1; i <= 60; i++ {
		copy(chunk, fmt.Sprintf("seq-%03d:", i))
		ev, err := q.Enqueue(ctx, nb.CacheItem{Target: "t", Payload: chunk})
		if err != nil {
			t.Fatalf("enqueue %d: %v", i, err)
		}
		totalEvicted += ev
	}
	if totalEvicted == 0 {
		t.Fatalf("expected oldest segments to be evicted under 64KB disk cap")
	}

	// Verify remaining messages are strictly increasing in ID & sequence order.
	var prevID uint64
	remaining := 0
	for {
		item, ok, err := q.Peek(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if !ok {
			break
		}
		if item.ID <= prevID {
			t.Fatalf("out-of-order ID after eviction: prev=%d cur=%d", prevID, item.ID)
		}
		prevID = item.ID
		remaining++
		_ = q.Ack(ctx, item.ID)
	}
	if remaining == 0 {
		t.Fatal("expected surviving recent items after eviction")
	}
}

func TestRunCacheSyncLoopStrictFIFORetryHead(t *testing.T) {
	q := nb.NewMemoryOfflineQueue(nb.CachePolicy{Enabled: true, MaxMemBytes: 1024 * 1024})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	for i := 1; i <= 5; i++ {
		_, _ = q.Enqueue(ctx, nb.CacheItem{Target: "t", Payload: []byte(fmt.Sprintf("%d", i))})
	}

	var (
		mu        sync.Mutex
		delivered []string
		failOnce  = 2
	)
	done := make(chan struct{})

	go nb.RunCacheSyncLoop(
		ctx,
		q,
		10*time.Millisecond,
		func() bool { return true },
		func(_ context.Context, item nb.CacheItem) error {
			mu.Lock()
			defer mu.Unlock()
			if string(item.Payload) == "1" && failOnce > 0 {
				failOnce--
				return errors.New("transient broker error")
			}
			delivered = append(delivered, string(item.Payload))
			if len(delivered) == 5 {
				close(done)
			}
			return nil
		},
		nil,
	)

	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatalf("timeout waiting for replay; delivered=%v", delivered)
	}
	cancel()

	want := []string{"1", "2", "3", "4", "5"}
	for i := range want {
		if delivered[i] != want[i] {
			t.Fatalf("expected strict FIFO %v, got %v", want, delivered)
		}
	}
}

func TestNaNSanitizerAndWebhookDiskOfflineCacheStrictFIFO(t *testing.T) {
	var healthy atomic.Bool
	var (
		mu       sync.Mutex
		received []int
		rawMsgs  []string
	)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		if !healthy.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		var doc struct {
			Values map[string]any `json:"values"`
			Errors map[string]int `json:"errors"`
		}
		if err := json.Unmarshal(body, &doc); err == nil {
			if seq, ok := doc.Values["seq"].(float64); ok {
				mu.Lock()
				received = append(received, int(seq))
				rawMsgs = append(rawMsgs, string(body))
				mu.Unlock()
			}
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	cacheDir := filepath.Join(t.TempDir(), "nb-cache")
	var factoryCalled atomic.Int32
	diskFactory := nb.NewDiskOfflineQueueFactory(cacheDir)

	eng, err := nb.New(
		nb.WithPlugins(webhook.New()),
		nb.WithOfflineQueueFactory(func(appName string, policy nb.CachePolicy) (nb.OfflineQueue, error) {
			factoryCalled.Add(1)
			return diskFactory(appName, policy)
		}),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer eng.Close()

	_, err = eng.CreateNode("wh-cache", "Webhook")
	if err != nil {
		t.Fatal(err)
	}
	if err := eng.SetNodeSetting("wh-cache", map[string]any{
		"url":                 srv.URL,
		"format":              nb.UploadFormatValues,
		"timeout-ms":          500,
		"offline-cache":       true,
		"cache-mem-size":      1,
		"cache-disk-size":     2,
		"cache-sync-interval": 20,
	}); err != nil {
		t.Fatal(err)
	}
	if err := eng.AddSubscription(nb.Subscription{
		App:    "wh-cache",
		Source: "PLC-1",
		Group:  "g1",
	}); err != nil {
		t.Fatal(err)
	}

	if factoryCalled.Load() == 0 {
		t.Fatal("expected custom pluggable OfflineQueueFactory to be called")
	}

	// Endpoint is currently returning 503 -> frames 1..5 must be durably cached on disk,
	// and NaN/+Inf values in frame 1 must be sanitized into Errors rather than breaking JSON!
	for i := 1; i <= 5; i++ {
		vals := map[string]any{"seq": i}
		if i == 1 {
			vals["bad_nan"] = math.NaN()
			vals["bad_inf"] = math.Inf(1)
		}
		eng.Publish(nb.DataFrame{
			Source: "PLC-1",
			Group:  "g1",
			Values: vals,
		})
	}

	// Wait until all 5 are queued on disk.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		m, _ := eng.GetNodeMetrics("wh-cache")
		for _, item := range m {
			if item.Key == "cached_msgs" {
				if n, ok := item.Value.(int); ok && n == 5 {
					goto recovered
				}
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatal("expected 5 messages cached while webhook returned 503")

recovered:
	// Recover endpoint and simultaneously push live frames 6 & 7:
	// Strict FIFO must deliver 1, 2, 3, 4, 5, 6, 7 with ZERO live cut-in!
	healthy.Store(true)
	eng.PublishValues("PLC-1", "g1", map[string]any{"seq": 6})
	eng.PublishValues("PLC-1", "g1", map[string]any{"seq": 7})

	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		n := len(received)
		mu.Unlock()
		if n == 7 {
			break
		}
		time.Sleep(30 * time.Millisecond)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(received) != 7 {
		t.Fatalf("expected 7 delivered messages, got %v", received)
	}
	for i, got := range received {
		if got != i+1 {
			t.Fatalf("expected strict FIFO [1..7], got %v", received)
		}
	}
	// Verify frame 1 isolated bad_nan & bad_inf into Errors with ErrCodeInvalidTagValue.
	var firstDoc struct {
		Values map[string]any `json:"values"`
		Errors map[string]int `json:"errors"`
	}
	if err := json.Unmarshal([]byte(rawMsgs[0]), &firstDoc); err != nil {
		t.Fatalf("unmarshal frame 1: %v", err)
	}
	if firstDoc.Errors["bad_nan"] != nb.ErrCodeInvalidTagValue || firstDoc.Errors["bad_inf"] != nb.ErrCodeInvalidTagValue {
		t.Fatalf("expected NaN/Inf isolated into Errors[%d], got %v", nb.ErrCodeInvalidTagValue, firstDoc.Errors)
	}
	if _, exists := firstDoc.Values["bad_nan"]; exists {
		t.Fatalf("bad_nan should have been removed from Values: %v", firstDoc.Values)
	}
}
