package main

import (
	"context"
	"fmt"
	"mddb/internal/embedding"
	"mddb/internal/testsync"
	"mddb/internal/vector"
	"path/filepath"
	"sync"
	"testing"
	"time"

	bolt "go.etcd.io/bbolt"
)

// embWorkerMockProvider is a mock embedding provider for worker tests.
type embWorkerMockProvider struct {
	mu        sync.Mutex
	callCount int
	failUntil int // fail the first N calls
	model     string
	dims      int
	vector    []float32
}

func (m *embWorkerMockProvider) Embed(_ context.Context, _ string, _ embedding.Role) ([]float32, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.callCount++
	if m.callCount <= m.failUntil {
		return nil, fmt.Errorf("mock embed error (call %d)", m.callCount)
	}
	vec := make([]float32, len(m.vector))
	copy(vec, m.vector)
	return vec, nil
}

func (m *embWorkerMockProvider) EmbedBatch(_ context.Context, texts []string, _ embedding.Role) ([][]float32, error) {
	results := make([][]float32, len(texts))
	for i := range texts {
		v, err := m.Embed(context.Background(), texts[i], embedding.RoleDocument)
		if err != nil {
			return nil, err
		}
		results[i] = v
	}
	return results, nil
}

func (m *embWorkerMockProvider) Model() string   { return m.model }
func (m *embWorkerMockProvider) Dimensions() int { return m.dims }

func (m *embWorkerMockProvider) getCallCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.callCount
}

// embWorkerSetup creates a VectorStore, VectorIndex, and opens a temp DB.
func embWorkerSetup(t *testing.T) (*bolt.DB, *vector.VectorStore, *vector.VectorIndex) {
	t.Helper()
	dbPath := filepath.Join(t.TempDir(), "worker_test.db")
	db, err := bolt.Open(dbPath, 0600, nil)
	if err != nil {
		t.Fatalf("bolt.Open: %v", err)
	}

	vs := vector.NewVectorStore(db)
	if err := vs.EnsureBucket(); err != nil {
		t.Fatalf("EnsureBucket: %v", err)
	}

	vi := vector.NewVectorIndex()
	vi.SetReady()

	t.Cleanup(func() { _ = db.Close() })
	return db, vs, vi
}

func TestEmbeddingWorker_NewAndStartStop(t *testing.T) {
	_, vs, vi := embWorkerSetup(t)
	provider := &embWorkerMockProvider{
		model:  "test-model",
		dims:   3,
		vector: []float32{1.0, 2.0, 3.0},
	}

	w := NewEmbeddingWorker(provider, vs, vi, 10)
	if w == nil {
		t.Fatal("NewEmbeddingWorker returned nil")
	}

	w.Start(2)
	w.Stop()
}

func TestEmbeddingWorker_Enqueue(t *testing.T) {
	_, vs, vi := embWorkerSetup(t)
	provider := &embWorkerMockProvider{
		model:  "test-model",
		dims:   3,
		vector: []float32{0.1, 0.2, 0.3},
	}

	w := NewEmbeddingWorker(provider, vs, vi, 10)
	w.Start(1)
	defer w.Stop()

	ok := w.Enqueue(EmbeddingJob{
		Collection: "test-col",
		DocID:      "doc-1",
		ContentMD:  "Hello world",
	})
	if !ok {
		t.Error("Enqueue returned false, expected true")
	}

	// The index, not the store. Get returns (nil, nil) for a document that has
	// not been embedded yet, so waiting on err == nil would return before the
	// worker had done anything — but waiting on the stored record is not enough
	// either: the worker writes the store first and the in-memory index after,
	// and this test asserts both. The last write is the one to wait for.
	//
	// The store-only version passed on Linux for months and failed on the first
	// Windows run with "VectorIndex size = 0, want 1". The window was always
	// there; only its width changed.
	testsync.Wait(t, "the embedding to reach the store and the index", func() bool {
		rec, err := vs.Get("test-col", "doc-1")
		return err == nil && rec != nil && vi.CollectionSize("test-col") > 0
	})

	// Verify the embedding was stored
	rec, err := vs.Get("test-col", "doc-1")
	if err != nil {
		t.Fatalf("VectorStore.Get: %v", err)
	}
	if rec == nil {
		t.Fatal("expected embedding record, got nil")
		return
	}
	if rec.Model != "test-model" {
		t.Errorf("Model = %q, want %q", rec.Model, "test-model")
	}
	if len(rec.Vector) != 3 {
		t.Errorf("Vector length = %d, want 3", len(rec.Vector))
	}

	// Verify in-memory index was updated
	size := vi.CollectionSize("test-col")
	if size != 1 {
		t.Errorf("VectorIndex size = %d, want 1", size)
	}
}

func TestEmbeddingWorker_EnqueueFull(t *testing.T) {
	_, vs, vi := embWorkerSetup(t)
	provider := &embWorkerMockProvider{
		model:  "test-model",
		dims:   3,
		vector: []float32{0.1, 0.2, 0.3},
	}

	// Drop immediately rather than waiting: this test is about what happens
	// when the queue gives up, and the default now waits first (#232) and
	// then parks the job (GO-054), unless parking is off.
	t.Setenv("MDDB_EMBEDDING_QUEUE_WAIT", "0")
	t.Setenv("MDDB_EMBEDDING_PARK_MAX", "0")

	// Buffer size of 1 and no workers started to fill the queue
	w := NewEmbeddingWorker(provider, vs, vi, 1)
	// Don't start workers, so the queue stays full

	// First enqueue should succeed (fills the buffer)
	ok1 := w.Enqueue(EmbeddingJob{Collection: "c", DocID: "d1", ContentMD: "text1"})
	if !ok1 {
		t.Error("first Enqueue should succeed")
	}

	// Second enqueue should fail (buffer full, no workers draining)
	ok2 := w.Enqueue(EmbeddingJob{Collection: "c", DocID: "d2", ContentMD: "text2"})
	if ok2 {
		t.Error("second Enqueue should fail when queue is full")
	}
}

func TestEmbeddingWorker_EnqueueOpenBreakerParksFast(t *testing.T) {
	_, vs, vi := embWorkerSetup(t)
	provider := &embWorkerMockProvider{
		model:  "test-model",
		dims:   3,
		vector: []float32{0.1, 0.2, 0.3},
	}

	// A long queue wait and a tripped breaker: while the provider circuit
	// is open the queue cannot drain, so Enqueue must not sit out the wait —
	// that wait is what pushed /v1/add past the HTTP write timeout on
	// 2026-11-19 (mddb-cms stall).
	t.Setenv("MDDB_EMBEDDING_QUEUE_WAIT", "30s")
	t.Setenv("MDDB_EMBEDDING_BREAKER_THRESHOLD", "1")
	t.Setenv("MDDB_EMBEDDING_BREAKER_BASE", "60s")
	t.Setenv("MDDB_EMBEDDING_BREAKER_MAX", "60s")

	w := NewEmbeddingWorker(provider, vs, vi, 1)
	// Don't start workers, so the queue stays full.

	if ok := w.Enqueue(EmbeddingJob{Collection: "c", DocID: "d1", ContentMD: "text1"}); !ok {
		t.Fatal("first Enqueue should succeed")
	}

	// One failure past threshold=1 trips the breaker open for 60s.
	w.breaker.fail()
	if !w.breaker.open() {
		t.Fatal("breaker should be open after fail()")
	}

	start := time.Now()
	ok := w.Enqueue(EmbeddingJob{Collection: "c", DocID: "d2", ContentMD: "text2"})
	elapsed := time.Since(start)
	if !ok {
		t.Error("Enqueue should accept (park) the job while breaker is open and queue is full")
	}
	if elapsed > 5*time.Second {
		t.Errorf("Enqueue waited %v with breaker open; want fast park", elapsed)
	}
	// The job is parked, not dropped: it embeds once the breaker half-opens.
	parked := 0
	for _, n := range w.ParkedDepths() {
		parked += n
	}
	if parked != 1 {
		t.Errorf("parked jobs = %d, want 1", parked)
	}
	if _, _, dropped, _, _ := w.QueueStats(); dropped != 0 {
		t.Error("a parked job must not count as dropped")
	}
}

func TestEmbeddingWorker_SkipUpToDateEmbedding(t *testing.T) {
	_, vs, vi := embWorkerSetup(t)
	provider := &embWorkerMockProvider{
		model:  "test-model",
		dims:   3,
		vector: []float32{0.1, 0.2, 0.3},
	}

	content := "Hello world"
	contentHash := vector.ContentHash(content)

	// Pre-store an embedding with the same content hash
	if err := vs.Put("col", "doc-1", []float32{0.1, 0.2, 0.3}, "test-model", contentHash); err != nil {
		t.Fatalf("VectorStore.Put: %v", err)
	}

	w := NewEmbeddingWorker(provider, vs, vi, 10)
	w.Start(1)
	defer w.Stop()

	w.Enqueue(EmbeddingJob{
		Collection: "col",
		DocID:      "doc-1",
		ContentMD:  content,
	})

	// Deliberate: this asserts the provider was NOT called, and absence
	// cannot be polled for — only "not yet". The wait gives the worker room to
	// have made the call it should not make. Kept short because the queue is
	// otherwise idle here (TEST-004 triage: time passage, not synchronisation).
	time.Sleep(200 * time.Millisecond)

	// Provider should not have been called since embedding is up to date
	if provider.getCallCount() != 0 {
		t.Errorf("expected 0 embed calls (up-to-date), got %d", provider.getCallCount())
	}
}

func TestEmbeddingWorker_ReembedOnContentChange(t *testing.T) {
	_, vs, vi := embWorkerSetup(t)
	provider := &embWorkerMockProvider{
		model:  "test-model",
		dims:   3,
		vector: []float32{0.4, 0.5, 0.6},
	}

	// Pre-store an embedding with a different content hash
	if err := vs.Put("col", "doc-1", []float32{0.1, 0.2, 0.3}, "test-model", "old-hash"); err != nil {
		t.Fatalf("VectorStore.Put: %v", err)
	}

	w := NewEmbeddingWorker(provider, vs, vi, 10)
	w.Start(1)
	defer w.Stop()

	w.Enqueue(EmbeddingJob{
		Collection: "col",
		DocID:      "doc-1",
		ContentMD:  "New content",
	})

	// Wait for the store to be rewritten, not for the provider to be called.
	// Those are two events — the provider returning a vector, and the worker
	// persisting it — and waiting on the first races the second. This test
	// failed in CI exactly that way, reading the pre-stored 0.1 after the call
	// count had already reached 1.
	//
	// The condition is the content hash rather than the vector, so the value
	// assertion below still asserts something.
	testsync.Wait(t, "the stored embedding to be rewritten for the new content", func() bool {
		rec, err := vs.Get("col", "doc-1")
		return err == nil && rec != nil && rec.ContentHash != "old-hash"
	})

	// Provider should have been called since content changed
	if provider.getCallCount() == 0 {
		t.Error("expected embed call for changed content")
	}

	// Verify new embedding was stored
	rec, err := vs.Get("col", "doc-1")
	if err != nil {
		t.Fatalf("VectorStore.Get: %v", err)
	}
	if rec == nil {
		t.Fatal("expected updated embedding")
	}
	if rec.Vector[0] != 0.4 {
		t.Errorf("Vector[0] = %f, want 0.4", rec.Vector[0])
	}
}

func TestEmbeddingWorker_MultipleJobs(t *testing.T) {
	_, vs, vi := embWorkerSetup(t)
	provider := &embWorkerMockProvider{
		model:  "test-model",
		dims:   2,
		vector: []float32{1.0, 0.0},
	}

	w := NewEmbeddingWorker(provider, vs, vi, 100)
	w.Start(2)
	defer w.Stop()

	for i := 0; i < 10; i++ {
		w.Enqueue(EmbeddingJob{
			Collection: "col",
			DocID:      fmt.Sprintf("doc-%d", i),
			ContentMD:  fmt.Sprintf("Content %d", i),
		})
	}

	testsync.WaitForCount(t, "all ten documents to be embedded", 10,
		func() int { return vi.CollectionSize("col") })

	// All 10 should have been processed
	size := vi.CollectionSize("col")
	if size != 10 {
		t.Errorf("VectorIndex size = %d, want 10", size)
	}
}

func TestEmbeddingWorker_StopDrainsQueue(t *testing.T) {
	_, vs, vi := embWorkerSetup(t)
	provider := &embWorkerMockProvider{
		model:  "test-model",
		dims:   2,
		vector: []float32{1.0, 0.0},
	}

	w := NewEmbeddingWorker(provider, vs, vi, 100)
	// Enqueue before starting workers
	for i := 0; i < 5; i++ {
		w.Enqueue(EmbeddingJob{
			Collection: "drain",
			DocID:      fmt.Sprintf("doc-%d", i),
			ContentMD:  fmt.Sprintf("Content %d", i),
		})
	}

	w.Start(1)
	// Stop should drain remaining
	w.Stop()

	// All should have been processed
	size := vi.CollectionSize("drain")
	if size != 5 {
		t.Errorf("VectorIndex size = %d, want 5 (drain on stop)", size)
	}
}

// A document written without its vector is invisible to every kind of search
// MDDB offers, and the write said nothing about it: Enqueue returned false, no
// caller read it, and the only trace was a log line (#232). These four cover
// the two halves of the fix — do not lose the job, and when you must, say so.

func TestAFullQueueWaitsForRoomInsteadOfDroppingTheJob(t *testing.T) {
	_, vs, vi := embWorkerSetup(t)
	provider := &embWorkerMockProvider{model: "test-model", dims: 3, vector: []float32{0.1, 0.2, 0.3}}

	t.Setenv("MDDB_EMBEDDING_QUEUE_WAIT", "5s")
	w := NewEmbeddingWorker(provider, vs, vi, 1)

	if !w.Enqueue(EmbeddingJob{Collection: "c", DocID: "d1", ContentMD: "one"}) {
		t.Fatal("the first job did not fit an empty queue")
	}

	// Nothing is draining yet, so this second job can only succeed if Enqueue
	// waits — which is the whole point. The worker starts a moment later, as a
	// slow provider would.
	go func() {
		time.Sleep(50 * time.Millisecond)
		w.Start(1)
	}()

	if !w.Enqueue(EmbeddingJob{Collection: "c", DocID: "d2", ContentMD: "two"}) {
		t.Error("a job was abandoned while the queue was about to have room")
	}
	w.Stop()

	if _, _, dropped, _, _ := w.QueueStats(); dropped != 0 {
		t.Errorf("dropped = %d, want 0 — nothing was lost here", dropped)
	}
}

func TestAbandonedJobsAreCounted(t *testing.T) {
	_, vs, vi := embWorkerSetup(t)
	provider := &embWorkerMockProvider{model: "test-model", dims: 3, vector: []float32{0.1, 0.2, 0.3}}

	t.Setenv("MDDB_EMBEDDING_QUEUE_WAIT", "0")
	t.Setenv("MDDB_EMBEDDING_PARK_MAX", "0") // GO-054: parking off
	w := NewEmbeddingWorker(provider, vs, vi, 1)

	_ = w.Enqueue(EmbeddingJob{Collection: "c", DocID: "fits", ContentMD: "one"})
	for i := 0; i < 3; i++ {
		if w.Enqueue(EmbeddingJob{Collection: "c", DocID: "lost", ContentMD: "x"}) {
			t.Fatal("a job fit a queue that should be full")
		}
	}

	size, depth, dropped, _, wait := w.QueueStats()
	if dropped != 3 {
		t.Errorf("dropped = %d, want 3 — the count is what makes the loss visible", dropped)
	}
	if size != 1 || depth != 1 {
		t.Errorf("size/depth = %d/%d, want 1/1", size, depth)
	}
	if wait != 0 {
		t.Errorf("wait = %v, want the configured 0", wait)
	}
}

func TestTheQueueSizeIsConfigurable(t *testing.T) {
	if got := EmbeddingQueueSize(); got != 1000 {
		t.Errorf("default = %d, want the 1000 that was hardcoded before", got)
	}

	t.Setenv("MDDB_EMBEDDING_QUEUE_SIZE", "8192")
	if got := EmbeddingQueueSize(); got != 8192 {
		t.Errorf("configured = %d, want 8192", got)
	}

	// A queue of zero would drop every job on a server that looks configured.
	t.Setenv("MDDB_EMBEDDING_QUEUE_SIZE", "0")
	if got := EmbeddingQueueSize(); got < 1 {
		t.Errorf("size = %d, want at least one slot", got)
	}
}

func TestAnUnparseableWaitFallsBackToTheDefault(t *testing.T) {
	t.Setenv("MDDB_EMBEDDING_QUEUE_WAIT", "soon")
	if got := embeddingEnqueueWait(); got != 5*time.Second {
		t.Errorf("wait = %v, want the 5s default rather than zero — a typo must not silently switch dropping back on", got)
	}

	t.Setenv("MDDB_EMBEDDING_QUEUE_WAIT", "250ms")
	if got := embeddingEnqueueWait(); got != 250*time.Millisecond {
		t.Errorf("wait = %v, want 250ms", got)
	}
}

func TestEmbedBreakerTripsAfterThreshold(t *testing.T) {
	b := &embedBreaker{threshold: 3, base: 10 * time.Millisecond, max: 40 * time.Millisecond}
	for i := 0; i < 3; i++ {
		if b.deadline().After(time.Now()) {
			t.Fatalf("circuit opened early at fail %d", i+1)
		}
		b.fail()
	}
	if !b.deadline().After(time.Now()) {
		t.Fatal("circuit did not open at threshold")
	}
	// re-trip while tripped is immediate — a half-open failure doubles
	// the backoff without needing the threshold again
	b.consecutive.Store(0)
	b.fail()
	if bo := time.Duration(b.backoff.Load()); bo != 20*time.Millisecond {
		t.Fatalf("backoff after re-trip = %v, want 20ms", bo)
	}
	b.succeed()
	if b.consecutive.Load() != 0 || b.backoff.Load() != 0 {
		t.Fatal("succeed did not reset the breaker")
	}
}

func TestEmbedBreakerBackoffCapsAtMax(t *testing.T) {
	b := &embedBreaker{threshold: 1, base: 10 * time.Millisecond, max: 15 * time.Millisecond}
	b.fail() // trips at base
	b.fail() // re-trip: 20ms > max -> clamped
	if bo := time.Duration(b.backoff.Load()); bo != 15*time.Millisecond {
		t.Fatalf("backoff = %v, want capped 15ms", bo)
	}
}

func TestEmbeddingWorker_BreakerPausesDuringOutage(t *testing.T) {
	t.Setenv("MDDB_EMBEDDING_BREAKER_THRESHOLD", "1")
	t.Setenv("MDDB_EMBEDDING_BREAKER_BASE", "1s")
	t.Setenv("MDDB_EMBEDDING_BREAKER_MAX", "2s")
	_, vs, vi := embWorkerSetup(t)
	provider := &embWorkerMockProvider{
		model:     "test-model",
		dims:      3,
		vector:    []float32{0.1, 0.2, 0.3},
		failUntil: 1 << 30, // provider dead for the whole test
	}
	w := NewEmbeddingWorker(provider, vs, vi, 10)
	w.Start(1)
	defer w.Stop()

	// a dead provider trips the circuit after `threshold` failures;
	// the worker then waits the cooldown instead of burning retries
	for i := 0; i < 6; i++ {
		w.Enqueue(EmbeddingJob{
			Collection: "test-col",
			DocID:      fmt.Sprintf("doc-%d", i),
			ContentMD:  "text",
		})
	}
	deadline := time.Now().Add(5 * time.Second)
	for !w.breaker.deadline().After(time.Now()) {
		if time.Now().After(deadline) {
			t.Fatal("breaker never opened under sustained failure")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestEmbeddingWorker_RetryThenSucceeds(t *testing.T) {
	_, vs, vi := embWorkerSetup(t)
	// failUntil covers all three in-chunk attempts of the first
	// processing — the job must come back via the requeue path, not the
	// in-chunk retry loop.
	provider := &embWorkerMockProvider{
		model: "test-model", dims: 3,
		vector: []float32{0.1, 0.2, 0.3}, failUntil: 3,
	}
	w := NewEmbeddingWorker(provider, vs, vi, 10)
	w.Start(1)
	defer w.Stop()

	if !w.Enqueue(EmbeddingJob{Collection: "c", DocID: "d", ContentMD: "body"}) {
		t.Fatal("enqueue refused")
	}
	testsync.Wait(t, "the retried job to land its embedding", func() bool {
		rec, err := vs.Get("c", "d")
		return err == nil && rec != nil && vi.CollectionSize("c") > 0
	})
	if _, _, _, retried, _ := w.QueueStats(); retried != 1 {
		t.Errorf("retried = %d, want 1 — the job survived one failed processing", retried)
	}
	if _, _, dropped, _, _ := w.QueueStats(); dropped != 0 {
		t.Errorf("dropped = %d, want 0 — a recoverable failure is not a loss", dropped)
	}
}

func TestEmbeddingWorker_AttemptBudgetDropsPoisonJob(t *testing.T) {
	_, vs, vi := embWorkerSetup(t)
	provider := &embWorkerMockProvider{
		model: "test-model", dims: 3,
		vector: []float32{0.1, 0.2, 0.3}, failUntil: 1 << 30,
	}
	t.Setenv("MDDB_EMBEDDING_JOB_MAX_ATTEMPTS", "2")
	t.Setenv("MDDB_EMBEDDING_BREAKER_THRESHOLD", "0") // isolate the job budget from the breaker
	w := NewEmbeddingWorker(provider, vs, vi, 10)
	w.Start(1)
	defer w.Stop()

	if !w.Enqueue(EmbeddingJob{Collection: "c", DocID: "poison", ContentMD: "x"}) {
		t.Fatal("enqueue refused")
	}
	// two processings × ~3s of in-chunk backoff sleeps overshoots
	// testsync's default window — poll on a manual deadline instead.
	deadline := time.Now().Add(30 * time.Second)
	for {
		_, _, dropped, _, _ := w.QueueStats()
		if dropped == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the poison job never exhausted its budget")
		}
		time.Sleep(100 * time.Millisecond)
	}
	if _, _, _, retried, _ := w.QueueStats(); retried != 1 {
		t.Errorf("retried = %d, want 1 — first failure requeues, second drops", retried)
	}
}

// MEM-3515: a store refusal (here every PutChunks fails — no vectors
// bucket) must park the job for a paced retry, not hot-requeue it into a
// fresh provider call. The wedge amplifier was exactly that loop: saturated
// write admission -> store fails -> requeue -> re-embed -> more provider
// load -> deeper saturation.
func TestEmbeddingWorker_StoreFailureParksJob(t *testing.T) {
	t.Setenv("MDDB_EMBEDDING_STORE_RETRY_WAIT", "100ms")
	vs := covAVectorStore(t, false) // no vectors bucket: every PutChunks fails
	vi := vector.NewVectorIndex()
	vi.SetReady()
	provider := &embWorkerMockProvider{
		model:  "test-model",
		dims:   3,
		vector: []float32{0.1, 0.2, 0.3},
	}
	w := NewEmbeddingWorker(provider, vs, vi, 10)
	w.Start(1)
	defer w.Stop()

	if !w.Enqueue(EmbeddingJob{Collection: "c", DocID: "d", ContentMD: "body"}) {
		t.Fatal("enqueue refused")
	}

	// The job must reach the parked state — pending, waiting out
	// storeRetryWait — rather than cycling the immediate requeue path.
	deadline := time.Now().Add(10 * time.Second)
	for {
		parked := 0
		for _, n := range w.ParkedDepths() {
			parked += n
		}
		if parked > 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("store-failed job never parked")
		}
		time.Sleep(10 * time.Millisecond)
	}

	// Across several park cycles the provider is re-asked (the vectors were
	// never persisted, so each retry re-embeds) — but paced, and never via
	// the jobFailed requeue path.
	time.Sleep(550 * time.Millisecond)
	calls := provider.getCallCount()
	if calls < 2 {
		t.Fatalf("embed calls = %d, want >= 2 — the parked job never retried", calls)
	}
	if _, _, dropped, retried, _ := w.QueueStats(); retried != 0 {
		t.Errorf("retried = %d, want 0 — a store failure must not take the requeue path", retried)
	} else if dropped != 0 {
		t.Errorf("dropped = %d, want 0 — 550ms of 100ms park cycles stays far under maxJobAttempts", dropped)
	}
}
