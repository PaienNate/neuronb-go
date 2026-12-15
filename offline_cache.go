package northbound

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// ErrCodeInvalidTagValue is assigned to DataFrame.Errors[tag] when a float32/float64
// tag value is NaN or +/-Inf so a single bad sensor reading never breaks JSON encoding
// for the remaining valid tags in the same frame.
const ErrCodeInvalidTagValue = 2014

// FrameSanitizer inspects or transforms an incoming DataFrame before fan-out.
// Returning keep=false drops the frame (e.g. for custom deadband, range clamping, or dedup).
type FrameSanitizer func(frame DataFrame) (sanitized DataFrame, keep bool)

// DefaultSanitizeFrame isolates NaN/Inf numeric values into DataFrame.Errors and
// fills missing/non-positive timestamps with time.Now().
func DefaultSanitizeFrame(frame DataFrame) DataFrame {
	if frame.Timestamp.IsZero() || frame.Timestamp.Unix() <= 0 {
		frame.Timestamp = time.Now()
	}
	if len(frame.Values) == 0 {
		return frame
	}
	var badKeys []string
	for k, v := range frame.Values {
		switch fv := v.(type) {
		case float64:
			if math.IsNaN(fv) || math.IsInf(fv, 0) {
				badKeys = append(badKeys, k)
			}
		case float32:
			if math.IsNaN(float64(fv)) || math.IsInf(float64(fv), 0) {
				badKeys = append(badKeys, k)
			}
		}
	}
	if len(badKeys) == 0 {
		return frame
	}
	cleanVals := make(map[string]any, len(frame.Values)-len(badKeys))
	badSet := make(map[string]struct{}, len(badKeys))
	for _, k := range badKeys {
		badSet[k] = struct{}{}
	}
	for k, v := range frame.Values {
		if _, bad := badSet[k]; !bad {
			cleanVals[k] = v
		}
	}
	cleanErrs := make(map[string]int, len(frame.Errors)+len(badKeys))
	for k, code := range frame.Errors {
		cleanErrs[k] = code
	}
	for _, k := range badKeys {
		if _, exists := cleanErrs[k]; !exists {
			cleanErrs[k] = ErrCodeInvalidTagValue
		}
	}
	frame.Values = cleanVals
	frame.Errors = cleanErrs
	return frame
}

// CacheItem represents a single serialized outbound message stored in an OfflineQueue.
type CacheItem struct {
	ID        uint64         `json:"id"`
	Target    string         `json:"target"` // MQTT topic, Sparkplug device ID, Kafka topic, Webhook URL, etc.
	QoS       byte           `json:"qos,omitempty"`
	Payload   []byte         `json:"payload"`
	Meta      map[string]any `json:"meta,omitempty"`
	CreatedAt int64          `json:"created_at"` // Unix milliseconds
}

// CachePolicy configures capacity limits and replay pacing for a northbound app's OfflineQueue.
type CachePolicy struct {
	Enabled      bool
	MaxMemBytes  int64
	MaxDiskBytes int64
	SyncInterval time.Duration
}

// OfflineQueue defines a pluggable, strictly ordered FIFO store-and-forward queue
// for a single northbound application. Host applications may implement this interface
// on top of Redis (Stream/List), PostgreSQL, or use the built-in zero-CGO
// MemoryOfflineQueue / DiskOfflineQueue implementations.
type OfflineQueue interface {
	// Enqueue appends an item to the tail. When capacity limits are exceeded,
	// oldest items are evicted and the evicted count is returned.
	Enqueue(ctx context.Context, item CacheItem) (evicted int, err error)

	// Peek returns the oldest pending item without removing it (strict FIFO, crash-safe).
	// Returns (zero, false, nil) when the queue is empty.
	Peek(ctx context.Context) (item CacheItem, ok bool, err error)

	// Ack removes/acknowledges the head item (matched by ID) after downstream delivery succeeds.
	Ack(ctx context.Context, id uint64) error

	// Len returns the number of currently queued items.
	Len() int

	// Bytes returns the approximate total payload bytes currently queued.
	Bytes() int64

	// Close flushes and releases resources cleanly.
	Close() error
}

// OfflineQueueFactory creates or reopens an OfflineQueue scoped to a specific northbound app.
type OfflineQueueFactory func(appName string, policy CachePolicy) (OfflineQueue, error)

// RunCacheSyncLoop runs a strict-FIFO Peek -> Send -> Ack replay loop paced by syncInterval.
// When sendFn fails, the head item stays at the head (never re-enqueued to the tail) and
// is retried with capped exponential backoff so strict chronological ordering is preserved.
func RunCacheSyncLoop(
	ctx context.Context,
	q OfflineQueue,
	syncInterval time.Duration,
	isReady func() bool,
	sendFn func(ctx context.Context, item CacheItem) error,
	onAck func(item CacheItem),
) {
	if q == nil {
		return
	}
	if syncInterval < 10*time.Millisecond {
		syncInterval = 10 * time.Millisecond
	}
	const maxBackoff = 5 * time.Second
	backoff := syncInterval

	timer := time.NewTimer(syncInterval)
	defer timer.Stop()

	resetTimer := func(d time.Duration) {
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timer.Reset(d)
	}

	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}

		if isReady != nil && !isReady() {
			backoff = syncInterval
			resetTimer(syncInterval)
			continue
		}

		item, ok, err := q.Peek(ctx)
		if err != nil || !ok {
			backoff = syncInterval
			resetTimer(syncInterval)
			continue
		}

		if err := sendFn(ctx, item); err != nil {
			// Preserve strict FIFO: do NOT ack or push to tail; retry head after backoff.
			nextWait := backoff
			backoff *= 2
			if backoff > maxBackoff {
				backoff = maxBackoff
			}
			resetTimer(nextWait)
			continue
		}

		_ = q.Ack(ctx, item.ID)
		if onAck != nil {
			onAck(item)
		}
		backoff = syncInterval
		resetTimer(syncInterval)
	}
}

// --- Built-in MemoryOfflineQueue ---

// MemoryOfflineQueue is a thread-safe in-memory strict-FIFO OfflineQueue.
type MemoryOfflineQueue struct {
	mu       sync.Mutex
	maxBytes int64
	nextID   uint64
	items    []CacheItem
	bytes    int64
}

// NewMemoryOfflineQueue creates a pure in-memory OfflineQueue bounded by policy.MaxMemBytes.
func NewMemoryOfflineQueue(policy CachePolicy) *MemoryOfflineQueue {
	limit := policy.MaxMemBytes
	if limit <= 0 {
		limit = 8 * 1024 * 1024
	}
	return &MemoryOfflineQueue{maxBytes: limit}
}

// NewMemoryOfflineQueueFactory returns an OfflineQueueFactory backed by MemoryOfflineQueue.
func NewMemoryOfflineQueueFactory() OfflineQueueFactory {
	return func(_ string, policy CachePolicy) (OfflineQueue, error) {
		return NewMemoryOfflineQueue(policy), nil
	}
}

func (q *MemoryOfflineQueue) Enqueue(_ context.Context, item CacheItem) (int, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.nextID++
	item.ID = q.nextID
	if item.CreatedAt == 0 {
		item.CreatedAt = time.Now().UnixMilli()
	}
	item.Payload = append([]byte(nil), item.Payload...)
	sz := int64(len(item.Payload))

	evicted := 0
	for q.bytes+sz > q.maxBytes && len(q.items) > 0 {
		q.bytes -= int64(len(q.items[0].Payload))
		q.items = q.items[1:]
		evicted++
	}
	q.items = append(q.items, item)
	q.bytes += sz
	return evicted, nil
}

func (q *MemoryOfflineQueue) Peek(_ context.Context) (CacheItem, bool, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.items) == 0 {
		return CacheItem{}, false, nil
	}
	cp := q.items[0]
	cp.Payload = append([]byte(nil), cp.Payload...)
	return cp, true, nil
}

func (q *MemoryOfflineQueue) Ack(_ context.Context, id uint64) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.items) > 0 && q.items[0].ID == id {
		q.bytes -= int64(len(q.items[0].Payload))
		q.items = q.items[1:]
	}
	return nil
}

func (q *MemoryOfflineQueue) Len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.items)
}

func (q *MemoryOfflineQueue) Bytes() int64 {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.bytes
}

func (q *MemoryOfflineQueue) Close() error { return nil }

// --- Built-in Zero-CGO Segmented WAL DiskOfflineQueue ---

var walMagic = [4]byte{'N', 'B', 'Q', '1'}

const (
	walHeaderSize  = 24 // 4B magic + 8B id + 4B metaLen + 4B payloadLen + 4B crc32
	walMinSegBytes = 256 * 1024
	walMaxSegBytes = 4 * 1024 * 1024
)

type walRecordMeta struct {
	Target    string         `json:"t"`
	QoS       byte           `json:"q,omitempty"`
	Meta      map[string]any `json:"m,omitempty"`
	CreatedAt int64          `json:"c"`
}

type walCursor struct {
	AckedID uint64 `json:"acked_id"`
	ReadSeg uint64 `json:"read_seg"`
	ReadOff int64  `json:"read_off"`
}

type walSegmentInfo struct {
	num  uint64
	size int64
}

// DiskOfflineQueue is a zero-CGO, crash-safe, strictly FIFO two-tier offline queue:
//   - Every Enqueue durably appends a CRC32-checksummed frame to sequential WAL segment files;
//   - A bounded in-memory hot buffer mirrors upcoming head items for fast Peek/Ack;
//   - On restart after crash/power loss, corrupted/half-written tail frames are cleanly truncated
//     and unacknowledged messages resume in exact FIFO order from cursor.meta;
//   - When total disk usage exceeds MaxDiskBytes, the oldest completed segment file is deleted via os.Remove.
type DiskOfflineQueue struct {
	mu           sync.Mutex
	dir          string
	maxMemBytes  int64
	maxDiskBytes int64
	segMaxBytes  int64

	segments   []walSegmentInfo // ascending by segment number
	writeSeg   uint64
	writeFile  *os.File
	writeSize  int64
	totalDisk  int64
	nextID     uint64
	cursor     walCursor
	count      int
	payloadSum int64

	// Cached head entry to make repeated Peek retries O(1) without extra disk reads.
	headValid   bool
	headItem    CacheItem
	headNextSeg uint64
	headNextOff int64

	closed bool
}

// NewDiskOfflineQueueFactory returns an OfflineQueueFactory storing per-app WAL segments
// under `<baseDir>/<sanitizedAppName>/`.
func NewDiskOfflineQueueFactory(baseDir string) OfflineQueueFactory {
	return func(appName string, policy CachePolicy) (OfflineQueue, error) {
		safe := sanitizeDirSegment(appName)
		if safe == "" {
			safe = "default"
		}
		return NewDiskOfflineQueue(filepath.Join(baseDir, safe), policy)
	}
}

func sanitizeDirSegment(name string) string {
	var b strings.Builder
	for _, r := range name {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' || r == '.' {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	return strings.Trim(b.String(), ".")
}

// NewDiskOfflineQueue opens or creates a crash-safe segmented WAL OfflineQueue in dir.
func NewDiskOfflineQueue(dir string, policy CachePolicy) (*DiskOfflineQueue, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("create offline cache dir %q: %w", dir, err)
	}
	maxMem := policy.MaxMemBytes
	if maxMem <= 0 {
		maxMem = 1 * 1024 * 1024
	}
	maxDisk := policy.MaxDiskBytes
	if maxDisk < maxMem {
		maxDisk = maxMem
	}
	if maxDisk < 64*1024 {
		maxDisk = 64 * 1024
	}
	segMax := maxDisk / 4
	if segMax < walMinSegBytes {
		segMax = min(maxDisk, walMinSegBytes)
	}
	if segMax > walMaxSegBytes {
		segMax = walMaxSegBytes
	}
	if segMax < 16*1024 {
		segMax = 16 * 1024
	}

	q := &DiskOfflineQueue{
		dir:          dir,
		maxMemBytes:  maxMem,
		maxDiskBytes: maxDisk,
		segMaxBytes:  segMax,
	}
	if err := q.recover(); err != nil {
		return nil, err
	}
	return q, nil
}

func (q *DiskOfflineQueue) segPath(num uint64) string {
	return filepath.Join(q.dir, fmt.Sprintf("%08d.seg", num))
}

func (q *DiskOfflineQueue) cursorPath() string {
	return filepath.Join(q.dir, "cursor.meta")
}

func (q *DiskOfflineQueue) loadCursor() walCursor {
	data, err := os.ReadFile(q.cursorPath())
	if err != nil {
		return walCursor{}
	}
	var c walCursor
	if err := json.Unmarshal(data, &c); err != nil {
		return walCursor{}
	}
	return c
}

func (q *DiskOfflineQueue) saveCursorLocked() error {
	data, err := json.Marshal(q.cursor)
	if err != nil {
		return err
	}
	tmp := q.cursorPath() + ".tmp"
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, q.cursorPath())
}

func (q *DiskOfflineQueue) recover() error {
	entries, err := os.ReadDir(q.dir)
	if err != nil {
		return err
	}
	var segNums []uint64
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".seg") {
			continue
		}
		numStr := strings.TrimSuffix(e.Name(), ".seg")
		n, err := strconv.ParseUint(numStr, 10, 64)
		if err != nil || n == 0 {
			continue
		}
		segNums = append(segNums, n)
	}
	sort.Slice(segNums, func(i, j int) bool { return segNums[i] < segNums[j] })

	q.cursor = q.loadCursor()
	q.nextID = q.cursor.AckedID

	// Validate each segment, truncating any corrupted half-written tail frames.
	for idx, num := range segNums {
		// Remove segments strictly older than cursor.ReadSeg
		if q.cursor.ReadSeg > 0 && num < q.cursor.ReadSeg {
			_ = os.Remove(q.segPath(num))
			continue
		}

		path := q.segPath(num)
		f, err := os.OpenFile(path, os.O_RDWR, 0o644)
		if err != nil {
			return err
		}
		var off int64
		var validEnd int64
		for {
			item, nextOff, frameErr := readWALFrameAt(f, off)
			if frameErr != nil {
				if !errors.Is(frameErr, io.EOF) {
					// Half-written / CRC-corrupted tail: truncate cleanly at last valid boundary.
					_ = f.Truncate(validEnd)
				}
				break
			}
			validEnd = nextOff
			if item.ID > q.nextID {
				q.nextID = item.ID
			}
			// Count unacknowledged items at or after cursor position.
			inActive := true
			if q.cursor.ReadSeg > 0 {
				if num == q.cursor.ReadSeg && off < q.cursor.ReadOff {
					inActive = false
				}
			}
			if inActive && item.ID > q.cursor.AckedID {
				q.count++
				q.payloadSum += int64(len(item.Payload))
			}
			off = nextOff
		}
		_ = f.Close()

		// If this segment has no unacked records and isn't the last segment, drop it.
		isLast := idx == len(segNums)-1
		if q.cursor.ReadSeg == num && q.cursor.ReadOff >= validEnd && !isLast {
			_ = os.Remove(path)
			continue
		}
		q.segments = append(q.segments, walSegmentInfo{num: num, size: validEnd})
		q.totalDisk += validEnd
	}

	if len(q.segments) == 0 {
		if err := q.openNewSegmentLocked(1); err != nil {
			return err
		}
		q.cursor.ReadSeg = 1
		q.cursor.ReadOff = 0
		_ = q.saveCursorLocked()
		return nil
	}

	// Ensure cursor points to an existing segment and offset is within segment bounds.
	if q.cursor.ReadSeg == 0 || q.cursor.ReadSeg < q.segments[0].num {
		q.cursor.ReadSeg = q.segments[0].num
		q.cursor.ReadOff = 0
	} else if q.cursor.ReadSeg == q.segments[0].num && q.cursor.ReadOff > q.segments[0].size {
		q.cursor.ReadOff = q.segments[0].size
	}

	// Open the last segment for appending.
	last := q.segments[len(q.segments)-1]
	f, err := os.OpenFile(q.segPath(last.num), os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Seek(last.size, io.SeekStart); err != nil {
		_ = f.Close()
		return err
	}
	q.writeSeg = last.num
	q.writeFile = f
	q.writeSize = last.size
	return nil
}

func (q *DiskOfflineQueue) openNewSegmentLocked(num uint64) error {
	if q.writeFile != nil {
		_ = q.writeFile.Close()
		q.writeFile = nil
	}
	f, err := os.OpenFile(q.segPath(num), os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	q.writeSeg = num
	q.writeFile = f
	q.writeSize = 0
	q.segments = append(q.segments, walSegmentInfo{num: num, size: 0})
	return nil
}

func encodeWALFrame(item CacheItem) ([]byte, error) {
	metaBytes, err := json.Marshal(walRecordMeta{
		Target:    item.Target,
		QoS:       item.QoS,
		Meta:      item.Meta,
		CreatedAt: item.CreatedAt,
	})
	if err != nil {
		return nil, err
	}
	buf := make([]byte, walHeaderSize+len(metaBytes)+len(item.Payload))
	copy(buf[0:4], walMagic[:])
	binary.BigEndian.PutUint64(buf[4:12], item.ID)
	binary.BigEndian.PutUint32(buf[12:16], uint32(len(metaBytes)))
	binary.BigEndian.PutUint32(buf[16:20], uint32(len(item.Payload)))
	copy(buf[walHeaderSize:walHeaderSize+len(metaBytes)], metaBytes)
	copy(buf[walHeaderSize+len(metaBytes):], item.Payload)

	h := crc32.NewIEEE()
	_, _ = h.Write(buf[4:20])
	_, _ = h.Write(buf[walHeaderSize:])
	binary.BigEndian.PutUint32(buf[20:24], h.Sum32())
	return buf, nil
}

func readWALFrameAt(f *os.File, off int64) (CacheItem, int64, error) {
	var hdr [walHeaderSize]byte
	n, err := f.ReadAt(hdr[:], off)
	if err != nil {
		if errors.Is(err, io.EOF) && n == 0 {
			return CacheItem{}, off, io.EOF
		}
		return CacheItem{}, off, fmt.Errorf("short WAL header: %w", err)
	}
	if hdr[0] != walMagic[0] || hdr[1] != walMagic[1] || hdr[2] != walMagic[2] || hdr[3] != walMagic[3] {
		return CacheItem{}, off, errors.New("invalid WAL magic")
	}
	id := binary.BigEndian.Uint64(hdr[4:12])
	metaLen := binary.BigEndian.Uint32(hdr[12:16])
	payloadLen := binary.BigEndian.Uint32(hdr[16:20])
	wantCRC := binary.BigEndian.Uint32(hdr[20:24])

	const maxFrameBody = 64 * 1024 * 1024
	bodyLen := uint64(metaLen) + uint64(payloadLen)
	if bodyLen > maxFrameBody {
		return CacheItem{}, off, errors.New("WAL frame exceeds max size")
	}
	body := make([]byte, bodyLen)
	if bodyLen > 0 {
		if _, err := f.ReadAt(body, off+walHeaderSize); err != nil {
			return CacheItem{}, off, fmt.Errorf("short WAL body: %w", err)
		}
	}

	h := crc32.NewIEEE()
	_, _ = h.Write(hdr[4:20])
	_, _ = h.Write(body)
	if h.Sum32() != wantCRC {
		return CacheItem{}, off, errors.New("WAL frame CRC mismatch")
	}

	var rm walRecordMeta
	if err := json.Unmarshal(body[:metaLen], &rm); err != nil {
		return CacheItem{}, off, fmt.Errorf("decode WAL meta: %w", err)
	}
	payload := make([]byte, payloadLen)
	copy(payload, body[metaLen:])

	return CacheItem{
		ID:        id,
		Target:    rm.Target,
		QoS:       rm.QoS,
		Payload:   payload,
		Meta:      rm.Meta,
		CreatedAt: rm.CreatedAt,
	}, off + walHeaderSize + int64(bodyLen), nil
}

func (q *DiskOfflineQueue) Enqueue(_ context.Context, item CacheItem) (int, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return 0, errors.New("offline queue is closed")
	}

	q.nextID++
	item.ID = q.nextID
	if item.CreatedAt == 0 {
		item.CreatedAt = time.Now().UnixMilli()
	}

	frameBytes, err := encodeWALFrame(item)
	if err != nil {
		return 0, err
	}

	// Rotate segment when current segment would exceed target segment size.
	if q.writeSize > 0 && q.writeSize+int64(len(frameBytes)) > q.segMaxBytes {
		if err := q.openNewSegmentLocked(q.writeSeg + 1); err != nil {
			return 0, err
		}
	}

	if _, err := q.writeFile.Write(frameBytes); err != nil {
		return 0, err
	}
	q.writeSize += int64(len(frameBytes))
	q.totalDisk += int64(len(frameBytes))
	q.segments[len(q.segments)-1].size = q.writeSize
	q.count++
	q.payloadSum += int64(len(item.Payload))

	// Enforce MaxDiskBytes by evicting oldest segment(s) while preserving at least the active write segment.
	evicted := 0
	for q.totalDisk > q.maxDiskBytes && len(q.segments) > 1 {
		oldest := q.segments[0]
		dropped, droppedBytes, lastID := q.countUnackedInSegmentLocked(oldest.num)
		_ = os.Remove(q.segPath(oldest.num))
		q.segments = q.segments[1:]
		q.totalDisk -= oldest.size
		if q.totalDisk < 0 {
			q.totalDisk = 0
		}
		q.count -= dropped
		if q.count < 0 {
			q.count = 0
		}
		q.payloadSum -= droppedBytes
		if q.payloadSum < 0 {
			q.payloadSum = 0
		}
		evicted += dropped
		if q.cursor.ReadSeg <= oldest.num {
			q.cursor.ReadSeg = q.segments[0].num
			q.cursor.ReadOff = 0
			if lastID > q.cursor.AckedID {
				q.cursor.AckedID = lastID
			}
			q.headValid = false
			_ = q.saveCursorLocked()
		}
	}

	return evicted, nil
}

func (q *DiskOfflineQueue) countUnackedInSegmentLocked(segNum uint64) (int, int64, uint64) {
	f, err := os.Open(q.segPath(segNum))
	if err != nil {
		return 0, 0, 0
	}
	defer f.Close()

	var off int64
	if q.cursor.ReadSeg == segNum {
		off = q.cursor.ReadOff
	}
	var cnt int
	var bytes int64
	var lastID uint64
	for {
		item, nextOff, err := readWALFrameAt(f, off)
		if err != nil {
			break
		}
		if item.ID > q.cursor.AckedID {
			cnt++
			bytes += int64(len(item.Payload))
			lastID = item.ID
		}
		off = nextOff
	}
	return cnt, bytes, lastID
}

func (q *DiskOfflineQueue) Peek(_ context.Context) (CacheItem, bool, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed || q.count == 0 {
		return CacheItem{}, false, nil
	}
	if q.headValid {
		cp := q.headItem
		cp.Payload = append([]byte(nil), cp.Payload...)
		return cp, true, nil
	}

	for len(q.segments) > 0 {
		seg := q.segments[0]
		if q.cursor.ReadSeg < seg.num {
			q.cursor.ReadSeg = seg.num
			q.cursor.ReadOff = 0
		}
		f, err := os.Open(q.segPath(q.cursor.ReadSeg))
		if err != nil {
			return CacheItem{}, false, err
		}
		off := q.cursor.ReadOff
		var found bool
		var item CacheItem
		var nextOff int64
		for {
			it, nOff, rErr := readWALFrameAt(f, off)
			if rErr != nil {
				break
			}
			if it.ID <= q.cursor.AckedID {
				off = nOff
				continue
			}
			item = it
			nextOff = nOff
			found = true
			break
		}
		_ = f.Close()

		if found {
			q.headValid = true
			q.headItem = item
			q.headNextSeg = q.cursor.ReadSeg
			q.headNextOff = nextOff
			cp := item
			cp.Payload = append([]byte(nil), cp.Payload...)
			return cp, true, nil
		}

		// Reached end of current read segment; if newer segments exist, advance and remove completed segment.
		if len(q.segments) > 1 && q.segments[0].num == q.cursor.ReadSeg {
			done := q.segments[0]
			_ = os.Remove(q.segPath(done.num))
			q.segments = q.segments[1:]
			q.totalDisk -= done.size
			if q.totalDisk < 0 {
				q.totalDisk = 0
			}
			q.cursor.ReadSeg = q.segments[0].num
			q.cursor.ReadOff = 0
			_ = q.saveCursorLocked()
			continue
		}
		break
	}

	// Queue is empty; normalize counters.
	q.count = 0
	q.payloadSum = 0
	return CacheItem{}, false, nil
}

func (q *DiskOfflineQueue) Ack(_ context.Context, id uint64) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed || !q.headValid || q.headItem.ID != id {
		return nil
	}
	payloadLen := int64(len(q.headItem.Payload))
	q.cursor.AckedID = id
	q.cursor.ReadSeg = q.headNextSeg
	q.cursor.ReadOff = q.headNextOff
	q.headValid = false
	q.headItem = CacheItem{}

	if q.count > 0 {
		q.count--
	}
	q.payloadSum -= payloadLen
	if q.payloadSum < 0 {
		q.payloadSum = 0
	}

	// Clean up completed older segment immediately if cursor reached its end and a newer segment exists.
	if len(q.segments) > 1 && q.segments[0].num == q.cursor.ReadSeg && q.cursor.ReadOff >= q.segments[0].size {
		done := q.segments[0]
		_ = os.Remove(q.segPath(done.num))
		q.segments = q.segments[1:]
		q.totalDisk -= done.size
		if q.totalDisk < 0 {
			q.totalDisk = 0
		}
		q.cursor.ReadSeg = q.segments[0].num
		q.cursor.ReadOff = 0
	} else if q.count == 0 && len(q.segments) == 1 && q.writeSize > 0 {
		// Entire single segment is drained: reset cleanly to reclaim disk space immediately.
		segNum := q.segments[0].num
		if q.writeFile != nil {
			_ = q.writeFile.Truncate(0)
			_, _ = q.writeFile.Seek(0, io.SeekStart)
		}
		q.writeSize = 0
		q.totalDisk = 0
		q.segments[0].size = 0
		q.cursor.ReadSeg = segNum
		q.cursor.ReadOff = 0
	}

	return q.saveCursorLocked()
}

func (q *DiskOfflineQueue) Len() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.count
}

func (q *DiskOfflineQueue) Bytes() int64 {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.payloadSum
}

func (q *DiskOfflineQueue) Close() error {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closed {
		return nil
	}
	q.closed = true
	_ = q.saveCursorLocked()
	if q.writeFile != nil {
		_ = q.writeFile.Sync()
		err := q.writeFile.Close()
		q.writeFile = nil
		return err
	}
	return nil
}
