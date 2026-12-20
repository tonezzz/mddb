package main

import (
	"errors"
	"net/http/httptest"
	"testing"
	"time"
)

// MEM-2768: write admission bounds in-flight write transactions and
// refuses fast with a retryable 503 instead of queueing on the bbolt
// writer lock for minutes.

func TestWriteAdmissionAdmitsAndReleases(t *testing.T) {
	t.Setenv("MDDB_WRITE_MAX_INFLIGHT", "2")
	t.Setenv("MDDB_WRITE_ADMISSION_WAIT", "50ms")
	a := newWriteAdmission()
	if a == nil {
		t.Fatal("newWriteAdmission returned nil with a positive limit")
	}

	release := make(chan struct{})
	done := make(chan error, 2)
	for i := 0; i < 2; i++ {
		go func() { done <- a.do(func() error { <-release; return nil }) }()
	}
	// Wait until both slots are held.
	deadline := time.Now().Add(2 * time.Second)
	for len(a.slots) != 2 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if got := len(a.slots); got != 2 {
		t.Fatalf("in-flight slots = %d, want 2", got)
	}

	// A third write waits the budget, then is refused — not queued forever.
	err := a.do(func() error { return nil })
	var ae *WriteAdmissionError
	if !errors.As(err, &ae) {
		t.Fatalf("err = %v, want WriteAdmissionError", err)
	}
	if ae.Limit != 2 || ae.Waited != 50*time.Millisecond {
		t.Fatalf("admission error = %+v", ae)
	}

	close(release)
	for i := 0; i < 2; i++ {
		if err := <-done; err != nil {
			t.Fatalf("held write failed: %v", err)
		}
	}
	// Slots are back: a new write runs.
	if err := a.do(func() error { return nil }); err != nil {
		t.Fatalf("write after release: %v", err)
	}
}

func TestWriteAdmissionDisabled(t *testing.T) {
	t.Setenv("MDDB_WRITE_MAX_INFLIGHT", "0")
	if a := newWriteAdmission(); a != nil {
		t.Fatal("MDDB_WRITE_MAX_INFLIGHT=0 must disable the gate")
	}
}

func TestWriteAdmissionHTTPMapping(t *testing.T) {
	rec := httptest.NewRecorder()
	err := &WriteAdmissionError{Inflight: 16, Limit: 16, Waited: 5 * time.Second}
	if !writeAdmissionError(rec, err) {
		t.Fatal("writeAdmissionError did not claim the error")
	}
	if rec.Code != 503 {
		t.Fatalf("status = %d, want 503", rec.Code)
	}
	if ra := rec.Header().Get("Retry-After"); ra == "" {
		t.Fatal("no Retry-After header")
	}
	// bad() must route it too, so every REST handler maps it.
	rec2 := httptest.NewRecorder()
	bad(rec2, err)
	if rec2.Code != 503 {
		t.Fatalf("bad() status = %d, want 503", rec2.Code)
	}
	// An unrelated error is not claimed.
	if writeAdmissionError(httptest.NewRecorder(), errors.New("boom")) {
		t.Fatal("writeAdmissionError claimed an unrelated error")
	}
}

func TestAdmittedWriteNilGate(t *testing.T) {
	s := &Server{} // writeAdmission nil, as in tests
	ran := false
	if err := s.admittedWrite(func() error { ran = true; return nil }); err != nil || !ran {
		t.Fatalf("nil gate: ran=%v err=%v", ran, err)
	}
}
