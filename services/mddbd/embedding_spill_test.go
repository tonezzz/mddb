package main

import (
	"path/filepath"
	"testing"
	"time"
)

// MEM-2768: parked embed jobs spill to disk and reload on the next
// worker, so a restart no longer silently drops them.

func TestEmbedSpillRoundTrip(t *testing.T) {
	path := filepath.Join(t.TempDir(), "queue.embed-queue")
	sp, err := openEmbedSpill(path)
	if err != nil {
		t.Fatalf("openEmbedSpill: %v", err)
	}
	defer sp.file.Close()

	jobs := []EmbeddingJob{
		{Collection: "c1", DocID: "d1", ContentMD: "one"},
		{Collection: "c1", DocID: "d2", ContentMD: "two", Attempts: 3},
		{Collection: "c2", DocID: "d1", ContentMD: "three", Image: true},
	}
	for _, j := range jobs {
		sp.append(j)
	}

	// A fresh handle sees the same lines.
	sp2, err := openEmbedSpill(path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer sp2.file.Close()
	got, bad := sp2.load()
	if bad != 0 || len(got) != 3 {
		t.Fatalf("load: %d jobs, %d corrupt; want 3/0", len(got), bad)
	}
	if got[1].Attempts != 3 || !got[2].Image || got[0].ContentMD != "one" {
		t.Fatalf("round-trip mismatch: %+v", got)
	}
}

func TestEmbedSpillLoadKeepLastAndCorrupt(t *testing.T) {
	path := filepath.Join(t.TempDir(), "queue.embed-queue")
	sp, err := openEmbedSpill(path)
	if err != nil {
		t.Fatalf("openEmbedSpill: %v", err)
	}
	defer sp.file.Close()

	sp.append(EmbeddingJob{Collection: "c", DocID: "d", ContentMD: "old"})
	sp.append(EmbeddingJob{Collection: "c", DocID: "d", ContentMD: "new"})
	sp.append(EmbeddingJob{Collection: "c", DocID: "e", ContentMD: "other"})
	// A torn tail, as a crash mid-append leaves.
	if _, err := sp.file.WriteString("{not json\n"); err != nil {
		t.Fatal(err)
	}

	sp2, err := openEmbedSpill(path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer sp2.file.Close()
	got, bad := sp2.load()
	if bad != 1 {
		t.Fatalf("corrupt lines = %d, want 1", bad)
	}
	if len(got) != 2 {
		t.Fatalf("jobs = %d, want 2 (keep-last dedup)", len(got))
	}
	for _, j := range got {
		if j.DocID == "d" && j.ContentMD != "new" {
			t.Fatalf("keep-last failed: %+v", j)
		}
	}
}

func TestEmbedSpillCompact(t *testing.T) {
	path := filepath.Join(t.TempDir(), "queue.embed-queue")
	sp, err := openEmbedSpill(path)
	if err != nil {
		t.Fatalf("openEmbedSpill: %v", err)
	}
	defer sp.file.Close()

	sp.append(EmbeddingJob{Collection: "c", DocID: "d1", ContentMD: "one"})
	sp.append(EmbeddingJob{Collection: "c", DocID: "d2", ContentMD: "two"})
	sp.append(EmbeddingJob{Collection: "c", DocID: "d3", ContentMD: "three"})
	if sp.lines != 3 {
		t.Fatalf("lines = %d, want 3", sp.lines)
	}

	// d2 left parked (queued or dropped): the file converges to {d1,d3}.
	still := []EmbeddingJob{
		{Collection: "c", DocID: "d1", ContentMD: "one"},
		{Collection: "c", DocID: "d3", ContentMD: "three"},
	}
	if err := sp.compact(still); err != nil {
		t.Fatalf("compact: %v", err)
	}
	if sp.lines != 2 {
		t.Fatalf("lines after compact = %d, want 2", sp.lines)
	}
	// The append handle still works on the renamed file.
	sp.append(EmbeddingJob{Collection: "c", DocID: "d4", ContentMD: "four"})

	sp2, err := openEmbedSpill(path)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer sp2.file.Close()
	got, _ := sp2.load()
	if len(got) != 3 {
		t.Fatalf("jobs after compact+append = %d, want 3", len(got))
	}
}

func TestWorkerParkSpillsAndReloads(t *testing.T) {
	_, vs, vi := embWorkerSetup(t)
	provider := &embWorkerMockProvider{model: "m", dims: 3, vector: []float32{1, 2, 3}}
	spillPath := filepath.Join(t.TempDir(), "queue.embed-queue")

	w := NewEmbeddingWorker(provider, vs, vi, 10)
	w.SetSpillPath(spillPath)
	job := EmbeddingJob{Collection: "c", DocID: "d1", ContentMD: "parked content"}
	// An hour-long recheck keeps releaseParked from firing mid-test.
	if !w.park(job, time.Hour) {
		t.Fatal("park refused")
	}
	// No worker started: the job sits parked, spilled to disk.
	w.parkMu.Lock()
	n := len(w.parked)
	w.parkMu.Unlock()
	if n != 1 {
		t.Fatalf("parked = %d, want 1", n)
	}

	// A new worker on the same spill file picks the job back up.
	w2 := NewEmbeddingWorker(provider, vs, vi, 10)
	w2.SetSpillPath(spillPath)
	w2.parkMu.Lock()
	defer w2.parkMu.Unlock()
	if len(w2.parked) != 1 || w2.parked[0].DocID != "d1" || w2.parked[0].ContentMD != "parked content" {
		t.Fatalf("reloaded parked = %+v", w2.parked)
	}
	if !w2.Pending().IsPending("c", "d1") {
		t.Fatal("reloaded job not marked pending")
	}
}

func TestSpillPathResolution(t *testing.T) {
	t.Setenv("MDDB_EMBED_SPILL_FILE", "")
	if got := spillPath("/data/mddb.db"); got != "/data/mddb.db.embed-queue" {
		t.Fatalf("default spill path = %q", got)
	}
	t.Setenv("MDDB_EMBED_SPILL_FILE", "off")
	if got := spillPath("/data/mddb.db"); got != "" {
		t.Fatalf("off spill path = %q", got)
	}
	t.Setenv("MDDB_EMBED_SPILL_FILE", "/tmp/custom.spill")
	if got := spillPath("/data/mddb.db"); got != "/tmp/custom.spill" {
		t.Fatalf("custom spill path = %q", got)
	}
}
