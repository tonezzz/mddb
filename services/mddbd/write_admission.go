package main

import (
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"sync/atomic"
	"time"

	"mddb/internal/envconf"

	json "mddb/internal/jsonx"
)

// Write admission backpressure (MEM-2768).
//
// Every collection-data write — document add/update/delete, FTS, vector,
// geo, TTL, meta-index — ends in a bbolt write transaction, and bbolt has
// exactly one writer per file. Under CPU saturation each transaction
// stretches from milliseconds to minutes while handlers keep arriving:
// on 2026-12-19/20 idc03 logged /v1/add handlers that finished after
// 8m50s against a 120s MDDB_HTTP_WRITE_TIMEOUT, ~300 goroutines deep on
// the writer lock, and each watchdog restart paid ~73s open + ~3min
// vector rebuild + a catch-up storm that re-saturated the box.
//
// writeAdmission bounds how many write transactions may be in flight at
// once and how long a caller waits for a slot. Past MDDB_WRITE_ADMISSION_
// WAIT the write is refused with WriteAdmissionError — HTTP 503 +
// Retry-After, gRPC Unavailable, MCP/GraphQL the same detail — instead of
// queueing on the writer lock for minutes. Clients (job-emit,
// sync-ssot-to-mddb, board-api, prune-old-docs) already treat 5xx as
// retryable; fail-fast turns an unbounded pileup into bounded retries.
//
// MDDB_WRITE_MAX_INFLIGHT sets the slot count (default 16 — sized for
// idc03's 4 cores; 0 disables the gate entirely). MDDB_WRITE_ADMISSION_
// WAIT sets the queue wait (default 5s).

// WriteAdmissionError refuses a write that could not get an admission
// slot inside the wait budget. It is the saturation counterpart of
// writeBlocked's 503s: same status, same Retry-After contract, different
// cause — the database is healthy, just saturated.
type WriteAdmissionError struct {
	Inflight int // writes holding a slot when the refusal happened
	Limit    int // MDDB_WRITE_MAX_INFLIGHT
	Waited   time.Duration
}

// Error names the refusal and the retry hint every transport shares.
func (e *WriteAdmissionError) Error() string {
	return fmt.Sprintf("write admission saturated: %d writes in flight (limit %d), none finished within %s — retry later (503)",
		e.Inflight, e.Limit, e.Waited.Round(time.Millisecond))
}

// retryAfterSeconds is the wait rounded up, floored at 5s: a saturated
// writer drains on transaction completions, which under load are seconds
// apart at best.
func (e *WriteAdmissionError) retryAfterSeconds() int64 {
	return max(int64((e.Waited+time.Second-1)/time.Second), 5)
}

// detail is the refusal as structured data: the REST body, the MCP
// structured content and the GraphQL extensions.
func (e *WriteAdmissionError) detail() map[string]any {
	return map[string]any{
		"error":             e.Error(),
		"code":              "WRITE_ADMISSION_SATURATED",
		"status":            http.StatusServiceUnavailable,
		"inflight":          e.Inflight,
		"limit":             e.Limit,
		"retryAfterSeconds": e.retryAfterSeconds(),
	}
}

// asWriteAdmissionError finds a WriteAdmissionError in err's chain.
func asWriteAdmissionError(err error) *WriteAdmissionError {
	var ae *WriteAdmissionError
	if errors.As(err, &ae) {
		return ae
	}
	return nil
}

// writeAdmissionError answers a saturation refusal over HTTP and reports
// whether err was one. Called from bad(), so every REST handler that
// reports a write failure maps it without knowing about admission.
func writeAdmissionError(w http.ResponseWriter, err error) bool {
	ae := asWriteAdmissionError(err)
	if ae == nil {
		return false
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Retry-After", strconv.FormatInt(ae.retryAfterSeconds(), 10))
	w.WriteHeader(http.StatusServiceUnavailable)
	_ = json.NewEncoder(w).Encode(ae.detail())
	return true
}

// writeAdmission is the slot pool. A nil *writeAdmission admits
// everything, which is what tests and MDDB_WRITE_MAX_INFLIGHT=0 get.
type writeAdmission struct {
	slots   chan struct{}
	wait    time.Duration
	limit   int
	refused atomic.Uint64
}

// newWriteAdmission reads the env knobs; nil when the gate is disabled.
func newWriteAdmission() *writeAdmission {
	limit := envconf.Int("MDDB_WRITE_MAX_INFLIGHT", 16)
	if limit <= 0 {
		return nil
	}
	wait := 5 * time.Second
	if raw := envconf.String("MDDB_WRITE_ADMISSION_WAIT", ""); raw != "" {
		if d, err := time.ParseDuration(raw); err == nil && d > 0 {
			wait = d
		} else {
			slog.Warn("MDDB_WRITE_ADMISSION_WAIT is not a positive duration; using the default",
				"value", raw, "default", wait)
		}
	}
	return &writeAdmission{
		slots: make(chan struct{}, limit),
		wait:  wait,
		limit: limit,
	}
}

// do runs fn holding one admission slot, refusing with
// WriteAdmissionError when no slot frees within the wait budget.
func (a *writeAdmission) do(fn func() error) error {
	select {
	case a.slots <- struct{}{}:
	case <-time.After(a.wait):
		a.refused.Add(1)
		return &WriteAdmissionError{
			Inflight: a.limit,
			Limit:    a.limit,
			Waited:   a.wait,
		}
	}
	defer func() { <-a.slots }()
	return fn()
}

// stats reports slots held and refusals since start, for /health.
func (a *writeAdmission) stats() (inflight, limit int, refused uint64) {
	if a == nil {
		return 0, 0, 0
	}
	return len(a.slots), a.limit, a.refused.Load()
}

// admittedWrite runs fn inside the server's admission gate. A nil gate
// (disabled, or a Server assembled in a test) runs fn directly.
func (s *Server) admittedWrite(fn func() error) error {
	if s.writeAdmission == nil {
		return fn()
	}
	err := s.writeAdmission.do(fn)
	if ae := asWriteAdmissionError(err); ae != nil && s.Metrics != nil {
		s.Metrics.IncOp("write", "admission_saturated")
	}
	return err
}
