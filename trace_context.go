package northbound

import (
	"context"
	"encoding/hex"
)

type traceIDContextKey struct{}

// WithTraceID attaches a 16-byte W3C trace ID to ctx for northbound plugins.
// Plugins that forward data to external systems (for example eKuiper) can
// serialize it into their own trace propagation header.
func WithTraceID(ctx context.Context, traceID [16]byte) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, traceIDContextKey{}, traceID)
}

// TraceIDFromContext returns the 16-byte trace ID attached to ctx, if any.
func TraceIDFromContext(ctx context.Context) ([16]byte, bool) {
	var zero [16]byte
	if ctx == nil {
		return zero, false
	}
	id, ok := ctx.Value(traceIDContextKey{}).([16]byte)
	if !ok || id == zero {
		return zero, false
	}
	return id, true
}

func traceIDFromHex(s string) ([16]byte, bool) {
	var id [16]byte
	if len(s) != 32 {
		return id, false
	}
	b, err := hex.DecodeString(s)
	if err != nil || len(b) != len(id) {
		return id, false
	}
	copy(id[:], b)
	return id, true
}
