package ekuiper

import (
	"sync"
	"sync/atomic"
	"time"
)

// rollingWindowSeconds is the longest rolling window exposed by the official
// Neuron eKuiper plugin metrics (last_1800s_disconnections).
const rollingWindowSeconds = 1800

// rollingCounter tracks non-negative increments in one-second buckets so the
// plugin can expose Neuron-compatible 5s/30s/60s/600s/1800s rolling counters
// without keeping an unbounded event history.
type rollingCounter struct {
	mu     sync.Mutex
	values [rollingWindowSeconds]int64
	stamps [rollingWindowSeconds]int64
}

func (r *rollingCounter) Add(now time.Time, delta int64) {
	if delta <= 0 {
		return
	}
	sec := now.Unix()
	idx := int(sec % rollingWindowSeconds)
	if idx < 0 {
		idx += rollingWindowSeconds
	}
	r.mu.Lock()
	if r.stamps[idx] != sec {
		r.stamps[idx] = sec
		r.values[idx] = 0
	}
	r.values[idx] += delta
	r.mu.Unlock()
}

func (r *rollingCounter) Sum(now time.Time, window time.Duration) int64 {
	seconds := int64(window / time.Second)
	if seconds <= 0 {
		return 0
	}
	if seconds > rollingWindowSeconds {
		seconds = rollingWindowSeconds
	}
	sec := now.Unix()
	r.mu.Lock()
	defer r.mu.Unlock()
	var total int64
	for ts := sec - seconds + 1; ts <= sec; ts++ {
		idx := int(ts % rollingWindowSeconds)
		if idx < 0 {
			idx += rollingWindowSeconds
		}
		if r.stamps[idx] == ts {
			total += r.values[idx]
		}
	}
	return total
}

// eKuiperStats mirrors the rolling counters registered by upstream
// plugins/ekuiper/plugin_ekuiper.c and updated in read_write.c / pipe_rm_cb.
// The clock is injectable for deterministic tests.
type eKuiperStats struct {
	clockMu sync.RWMutex
	clockFn func() time.Time

	recvMsgsTotal atomic.Int64

	transData   rollingCounter
	sendBytes   rollingCounter
	recvBytes   rollingCounter
	recvMsgs    rollingCounter
	disconnects rollingCounter
}

func (s *eKuiperStats) now() time.Time {
	s.clockMu.RLock()
	fn := s.clockFn
	s.clockMu.RUnlock()
	if fn != nil {
		return fn()
	}
	return time.Now()
}

func (s *eKuiperStats) setClock(fn func() time.Time) {
	s.clockMu.Lock()
	s.clockFn = fn
	s.clockMu.Unlock()
}

func (s *eKuiperStats) recordTransData(now time.Time) {
	s.transData.Add(now, 1)
}

func (s *eKuiperStats) recordSendBytes(now time.Time, n int64) {
	s.sendBytes.Add(now, n)
}

func (s *eKuiperStats) recordRecv(now time.Time, n int64) {
	s.recvMsgsTotal.Add(1)
	s.recvMsgs.Add(now, 1)
	s.recvBytes.Add(now, n)
}

func (s *eKuiperStats) recordDisconnect(now time.Time) {
	s.disconnects.Add(now, 1)
}
