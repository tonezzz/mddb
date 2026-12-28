package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"mddb/internal/embedding"
	"mddb/internal/envconf"
	"mddb/internal/fairq"
	"mddb/internal/metrics"
	"mddb/internal/pending"
	"mddb/internal/tracing"
	vec "mddb/internal/vector"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// EmbeddingJob represents a document that needs embedding.
type EmbeddingJob struct {
	Collection string
	DocID      string
	ContentMD  string
	// ChunkMode must match what retrieval uses to re-derive the passage
	// (CODE-003). Chunks are not stored, only their index — so if the two
	// disagree, chunk 3 at read time is not chunk 3 at write time and every
	// passage is wrong.
	ChunkMode ChunkMode
	// ChunkSize is the collection's chunk size (#325); 0 uses the worker's.
	ChunkSize int
	// Summary is the document's client-written summary (RAG-009), embedded
	// as a vector of its own after the chunks; "" removes one it had.
	Summary string
	// Image is true for an image document (RAG-010): its picture is embedded
	// after the summary, when the provider embeds images.
	Image bool
	// trace is the span of the request that queued the job, so its
	// ingest.embed span joins that request's trace (OPS-024). Zero = none.
	trace tracing.SpanContext
	// Attempts counts processings that ended in a provider error, including
	// outage recirculations — it bounds a job's total life so a document
	// the provider always rejects cannot recirculate forever.
	Attempts int
}

// EmbeddingWorker processes embedding jobs asynchronously.
type EmbeddingWorker struct {
	provider     embedding.Provider
	vectorStore  *vec.VectorStore
	vectorIndex  *vec.VectorIndex
	queue        *fairq.Queue[EmbeddingJob] // GO-054: per tenant, served in turn (embedding_queue.go)
	wg           sync.WaitGroup
	stopCh       chan struct{}
	chunkSize    int
	chunkEnabled bool
	metrics      *metrics.Metrics
	tracer       *tracing.Tracer // OPS-024; nil = tracing off

	// enqueueWait is how long a writer waits for room in a full queue before
	// the job is abandoned. It is the difference between an import that takes
	// longer than expected and one that quietly embeds a fraction of what it
	// wrote (#232): a full queue drains continuously, so waiting turns a bulk
	// load into backpressure rather than loss. Zero restores the old
	// drop-immediately behaviour for anyone who wants ingest latency fixed.
	enqueueWait time.Duration

	// dropped counts jobs the queue could not take. It exists because the
	// information was being computed and thrown away: Enqueue has always
	// returned false on a drop, no caller has ever read it, and the only
	// trace was a log line. A number an operator can read — in
	// /v1/vector-stats — is what makes "1,002 of 4,000 embedded" a state
	// rather than a mystery.
	dropped atomic.Uint64

	// pending tracks jobs from Enqueue to the end of processing, per
	// collection and per document, so a search can report or wait for them
	// (GO-042). The channel alone knows only its global length.
	pending *pending.Tracker

	// retried counts jobs handed back to the queue after a provider error
	// (2026-11-12: before retry existed, a failed job was abandoned silently
	// — the doc lost its vector with no trace until a full reindex).
	retried atomic.Uint64

	// maxJobAttempts bounds a job's total life: every failed processing
	// requeues it (provider outage included — the document is not at fault
	// during an outage and must survive it), but past this budget it drops
	// so a permanently-poisoned document cannot hold the breaker open
	// forever while hiding behind free recirculation.
	maxJobAttempts int

	// indexer receives every chunk the worker embeds, and drops the chunks a
	// shrunken document no longer has. The server sets it to all of its
	// indexes; left alone it is the flat index, which is what tests of the
	// worker in isolation want.
	indexer chunkIndexer

	// budget is the server's per-collection embedding budget (GO-043); nil
	// when nothing set it, which is every worker built outside a server.
	// Jobs of a collection that spent its budget are parked here, still
	// pending, until releaseParked finds room for them. So are jobs that
	// found their tenant's queue full (GO-054), instead of being dropped.
	budget    *embeddingBudget
	parkMu    sync.Mutex
	parked    []EmbeddingJob
	parkTimer *time.Timer
	parkDue   time.Time // when parkTimer fires
	parkMax   int       // MDDB_EMBEDDING_PARK_MAX: past it a job is dropped

	// spill persists parked jobs to disk (MEM-2768): without it a restart
	// — graceful or crashed — kept the documents but dropped every embed
	// still waiting, which is exactly the loss the 2026-12-19 wedge
	// windows produced. nil = spilling disabled.
	spill *embedSpill

	// storeRetryWait is how long a job whose vectors the store refused waits
	// before it is queued again (MEM-3515). Parked, not requeued: the wait
	// is what keeps a saturated writer from being answered with a fresh
	// provider call per job per second.
	storeRetryWait time.Duration

	// observe is told the tenant and queue wait of every job a worker takes
	// (GO-054: mddb_tenant_queue_wait_seconds). nil = nobody asks.
	observe func(tenant string, waited time.Duration)

	// breaker pauses embed attempts while the provider looks dead.
	// Without it a dead upstream turns a full queue into hours of
	// retries×timeout burn — the 2026-11-08 bge-lessons-shadow storm held
	// a core at ~90% for 7.5h doing exactly that.
	breaker *embedBreaker
}

// jobOutcome is what processing a job came to.
type jobOutcome int

const (
	jobDone   jobOutcome = iota // embedded, or nothing to embed
	jobFailed                   // left without the vectors it should have
	jobParked                   // waiting for the collection's embedding budget
	// jobStoreFailed: the vectors were computed but the store refused them —
	// write-admission saturation, not a provider or document fault. The job
	// parks for a paced retry instead of hot-requeueing: a requeue re-embeds
	// every chunk, so during the 2026-12-28 mddb-cms wedge each saturated
	// store slot was answered with another full provider call, deepening the
	// very saturation that caused it (MEM-3515).
	jobStoreFailed
)

// chunkIndexer is where freshly embedded chunks go.
// documentChecker is implemented by an indexer that can tell whether a
// document still exists; the worker asks before storing vectors.
type documentChecker interface {
	DocumentExists(collection, docID string) bool
}

type chunkIndexer interface {
	IndexChunk(collection, chunkKey string, vector []float32) error
	Remove(collection, chunkKey string)
}

// flatIndexer is the worker's view of a lone flat index.
type flatIndexer struct{ index *vec.VectorIndex }

func (f flatIndexer) IndexChunk(collection, chunkKey string, vector []float32) error {
	if vectorIndexSkipped(collection) {
		return nil
	}
	return f.index.Add(collection, chunkKey, vector)
}

func (f flatIndexer) Remove(collection, chunkKey string) { f.index.Remove(collection, chunkKey) }

// SetIndexer replaces where embedded chunks go. The server passes every index
// it keeps, so a document embedded after startup reaches HNSW, IVF and the
// rest instead of the flat index alone.
func (w *EmbeddingWorker) SetIndexer(ix chunkIndexer) {
	w.indexer = ix
}

// NewEmbeddingWorker creates a new background embedding worker.
func NewEmbeddingWorker(provider embedding.Provider, store *vec.VectorStore, index *vec.VectorIndex, bufferSize int) *EmbeddingWorker {
	return &EmbeddingWorker{
		provider:       provider,
		vectorStore:    store,
		vectorIndex:    index,
		queue:          fairq.New[EmbeddingJob](bufferSize),
		parkMax:        max(envconf.Int("MDDB_EMBEDDING_PARK_MAX", 100000), 0),
		stopCh:         make(chan struct{}),
		chunkSize:      envconf.Int("MDDB_EMBEDDING_CHUNK_SIZE", 1500),
		chunkEnabled:   envconf.String("MDDB_EMBEDDING_CHUNK_ENABLED", "true") == "true",
		enqueueWait:    embeddingEnqueueWait(),
		storeRetryWait: embeddingStoreRetryWait(),
		indexer:        flatIndexer{index},
		pending:        pending.New(),
		breaker:        newEmbedBreaker(),
		maxJobAttempts: maxEmbeddingJobAttempts(),
	}
}

// EmbeddingQueueSize is how many pending jobs the worker will hold for one
// tenant (GO-054: per tenant, so one tenant's import cannot fill it for all).
//
// It was 1000, hardcoded at both construction sites, which is fine until an
// import is larger than it — and then there was no lever at all.
func EmbeddingQueueSize() int {
	size := envconf.Int("MDDB_EMBEDDING_QUEUE_SIZE", 1000)
	if size < 1 {
		size = 1
	}
	return size
}

// embeddingEnqueueWait reads how long a writer may wait for queue space.
//
// The default is deliberately not zero. A document written without its vector
// is invisible to every kind of search MDDB offers, and nothing about the
// write says so — the failure is silent in the one place it can least afford
// to be. Waiting makes a large import slower and complete; MDDB_EMBEDDING_
// QUEUE_WAIT=0 restores the previous behaviour for an operator who would
// rather have the latency and watch the counter.
func embeddingEnqueueWait() time.Duration {
	raw := strings.TrimSpace(envconf.String("MDDB_EMBEDDING_QUEUE_WAIT", "5s"))
	if raw == "" {
		return 5 * time.Second
	}
	d, err := time.ParseDuration(raw)
	if err != nil || d < 0 {
		slog.Warn("MDDB_EMBEDDING_QUEUE_WAIT is not a duration; using the default",
			"value", raw, "default", "5s")
		return 5 * time.Second
	}
	return d
}

// embeddingStoreRetryWait reads how long a store-refused embedding job
// parks before its next attempt (MEM-3515). The default paces retries to
// two a minute per job — fast enough to drain a seconds-long admission
// blip, slow enough that a saturated writer is not answered with a fresh
// provider call per job per second. MDDB_EMBEDDING_STORE_RETRY_WAIT=0
// restores the old immediate-requeue behaviour.
func embeddingStoreRetryWait() time.Duration {
	raw := strings.TrimSpace(envconf.String("MDDB_EMBEDDING_STORE_RETRY_WAIT", "30s"))
	if raw == "" {
		return 30 * time.Second
	}
	d, err := time.ParseDuration(raw)
	if err != nil || d < 0 {
		slog.Warn("MDDB_EMBEDDING_STORE_RETRY_WAIT is not a duration; using the default",
			"value", raw, "default", "30s")
		return 30 * time.Second
	}
	return d
}

// Pending is the worker's in-flight job tracker (GO-042).
func (w *EmbeddingWorker) Pending() *pending.Tracker { return w.pending }

// collectionSkipListed reports whether collection matches a skip list: a
// comma-separated list of collection names, a trailing '*' matching by
// prefix.
func collectionSkipListed(list, collection string) bool {
	for _, name := range strings.Split(list, ",") {
		name = strings.TrimSpace(name)
		if name == "" {
			continue
		}
		if strings.HasSuffix(name, "*") {
			if strings.HasPrefix(collection,
				strings.TrimSuffix(name, "*")) {
				return true
			}
		} else if name == collection {
			return true
		}
	}
	return false
}

// embeddingSkipped reports whether a collection is configured to skip
// embedding entirely (MDDB_EMBEDDING_SKIP_COLLECTIONS): a comma-separated
// list of collection names, a trailing '*' matching by prefix. Telemetry
// collections such as job-runs write far more documents than semantic
// search over them is worth — during the 2026-12-18 provider outage their
// failed embeds dominated the retry queue for hours. Skipped documents
// keep full-text search; they simply get no vectors unless reindexed.
func embeddingSkipped(collection string) bool {
	return collectionSkipListed(
		envconf.String("MDDB_EMBEDDING_SKIP_COLLECTIONS", ""), collection)
}

// vectorIndexSkipped reports whether a collection is excluded from the
// vector index entirely: the startup load, per-write indexing, reindex and
// the embedding counts of /v1/vector-stats. A collection skipped for
// embedding is always vector-skipped — it can never receive new vectors,
// so an index over its stored set would be a frozen snapshot that still
// costs every boot (job-runs: ~330k legacy vectors, minutes of bbolt scan
// on each restart, nothing vector-searches it). MDDB_VECTOR_SKIP_COLLECTIONS
// adds collections on top of that set, with the same comma-separated,
// '*' = prefix syntax.
func vectorIndexSkipped(collection string) bool {
	return collectionSkipListed(
		envconf.String("MDDB_EMBEDDING_SKIP_COLLECTIONS", ""), collection) ||
		collectionSkipListed(
			envconf.String("MDDB_VECTOR_SKIP_COLLECTIONS", ""), collection)
}

// maxEmbeddingJobAttempts is how many failed processings a job survives
// before it is dropped. The default is generous — at the breaker's max
// 10-minute cooldown it covers roughly an eight-hour provider outage —
// while still bounded so a permanently rejected document dies instead of
// recirculating forever and holding the breaker open.
func maxEmbeddingJobAttempts() int {
	n := envconf.Int("MDDB_EMBEDDING_JOB_MAX_ATTEMPTS", 50)
	if n < 1 {
		n = 1
	}
	return n
}

// processJob embeds one document. It reports jobFailed when the document was
// left without the vectors it should have and the provider was at fault, and
// jobStoreFailed when the vectors were computed but the store refused them —
// the two retry differently (MEM-3515). Nothing to do — unchanged content, no
// chunks, a deleted document — is jobDone. jobParked means the collection has
// spent its embedding budget and no provider call was made.
// embeddingRetryDelay is the backoff unit between embedding attempts: the
// worker waits one unit after the first failure, two after the second. A
// variable only so tests of the failure path need not wait six seconds.
var embeddingRetryDelay = time.Second

// errEmbeddingJobFailed is what a failed job's ingest.embed span reports; the
// cause is already in the log.
var errEmbeddingJobFailed = errors.New("document left without its embedding")

func (w *EmbeddingWorker) processJob(job EmbeddingJob) jobOutcome {
	if out := w.processChunks(job); out != jobDone {
		return out
	}
	if out := w.processSummary(job); out != jobDone { // RAG-009, summary_embed.go
		return out
	}
	return w.processImage(job) // RAG-010, image_embed.go
}

// putChunks stores the computed chunk embeddings, retrying briefly when the
// write-admission gate refused the transaction (MEM-3515). Admission
// saturation is usually a seconds-long blip; a short in-worker retry saves
// the job a park cycle — and, more importantly, saves the provider a full
// re-embed of every chunk, which is what turned the 2026-12-28 wedge into a
// self-reinforcing loop. Only WriteAdmissionError retries: any other store
// error goes straight to the park path.
func (w *EmbeddingWorker) putChunks(collection, docID string, chunks []vec.ChunkEmbedding, contentHash string) error {
	var err error
	for attempt := 0; attempt < 3; attempt++ {
		err = w.vectorStore.PutChunks(collection, docID, chunks, w.provider.Model(), contentHash)
		if err == nil || asWriteAdmissionError(err) == nil {
			return err
		}
		if attempt < 2 {
			time.Sleep(time.Duration(attempt+1) * embeddingRetryDelay)
		}
	}
	return err
}

// embedBreaker is a provider-outage circuit breaker for the whole
// embedding queue. Each failed Embed call counts; past the threshold the
// circuit opens for an exponential cooldown (base, doubling to max).
// Workers sleep out the cooldown instead of every queued document burning
// retries×timeout against a dead upstream — the 2026-11-08
// bge-lessons-shadow storm was 7.5h of exactly that. On expiry the next
// attempt is a half-open trial: any failure re-opens at doubled backoff,
// a success fully resets.
type embedBreaker struct {
	consecutive atomic.Int64
	until       atomic.Int64 // unixnano deadline while the circuit is open
	backoff     atomic.Int64 // current cooldown (ns); >0 means tripped
	threshold   int64
	base        time.Duration
	max         time.Duration
}

func newEmbedBreaker() *embedBreaker {
	b := &embedBreaker{
		threshold: envconf.Int64("MDDB_EMBEDDING_BREAKER_THRESHOLD", 8),
		base:      embedBreakerDuration("MDDB_EMBEDDING_BREAKER_BASE", 30*time.Second),
		max:       embedBreakerDuration("MDDB_EMBEDDING_BREAKER_MAX", 10*time.Minute),
	}
	if b.base < time.Second {
		b.base = time.Second
	}
	if b.max < b.base {
		b.max = b.base
	}
	return b
}

func embedBreakerDuration(key string, def time.Duration) time.Duration {
	raw := strings.TrimSpace(envconf.String(key, def.String()))
	d, err := time.ParseDuration(raw)
	if err != nil || d <= 0 {
		slog.Warn(key+" is not a positive duration; using the default",
			"value", raw, "default", def)
		return def
	}
	return d
}

// deadline is when an open circuit next allows a trial; zero when closed.
func (b *embedBreaker) deadline() time.Time {
	return time.Unix(0, b.until.Load())
}

// open reports whether the circuit is tripped right now: backoff is set and
// its cooldown deadline is still in the future. Once the deadline passes the
// circuit is half-open — workers get a trial — so open() is false again and
// writers may wait for queue room.
func (b *embedBreaker) open() bool {
	if b == nil || b.backoff.Load() == 0 {
		return false
	}
	return time.Now().Before(b.deadline())
}

// fail records one failed Embed call. The first trip needs `threshold`
// consecutive failures; once tripped, any failure re-opens immediately
// with doubled backoff until a success resets.
func (b *embedBreaker) fail() {
	if b == nil || b.threshold <= 0 {
		return // breaker disabled
	}
	n := b.consecutive.Add(1)
	tripped := b.backoff.Load() > 0
	if !tripped && n < b.threshold {
		return
	}
	bo := time.Duration(b.backoff.Load())
	if bo < b.base {
		bo = b.base
	} else {
		bo *= 2
	}
	if bo > b.max {
		bo = b.max
	}
	b.backoff.Store(int64(bo))
	b.until.Store(time.Now().Add(bo).UnixNano())
	b.consecutive.Store(0)
	slog.Warn("embedding provider circuit open — pausing embed attempts",
		"backoff", bo, "consecutiveFailures", n)
}

// succeed closes the circuit: counters and backoff reset.
func (b *embedBreaker) succeed() {
	if b == nil {
		return
	}
	b.consecutive.Store(0)
	b.backoff.Store(0)
}

// waitBreaker sleeps until the circuit deadline, returning false when the
// worker is stopping so the caller abandons the job instead of sleeping.
func (w *EmbeddingWorker) waitBreaker(until time.Time) bool {
	d := time.Until(until)
	if d <= 0 {
		return true
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-w.stopCh:
		return false
	}
}

// processChunks embeds the document's chunks: processJob without the summary.
//
// A document whose content is now empty has no chunks: the vectors of the
// content it had are removed, or semantic and hybrid search would go on
// finding it by text it no longer contains (GO-048).
func (w *EmbeddingWorker) processChunks(job EmbeddingJob) jobOutcome {
	if job.ContentMD == "" {
		w.vectorStore.CleanStaleChunks(job.Collection, job.DocID, 0, w.indexer)
		return jobDone
	}
	contentHash := vec.ContentHash(job.ContentMD)

	// Check if content already has a matching embedding
	existing, err := w.vectorStore.Get(job.Collection, job.DocID)
	if err == nil && existing != nil && existing.ContentHash == contentHash {
		return jobDone // embedding is up-to-date
	}

	// Split into chunks if enabled
	var chunks []string
	if w.chunkEnabled {
		size := job.ChunkSize
		if size <= 0 {
			size = w.chunkSize
		}
		chunks = chunkTextsMode(job.ContentMD, size, job.ChunkMode)
	} else {
		chunks = []string{job.ContentMD}
	}

	if len(chunks) == 0 {
		return jobDone
	}

	// RAG-003: reuse the vectors of chunks whose text did not change.
	//
	// The document-level check above only helps when nothing changed at all.
	// Editing one paragraph of a fifty-chunk document changed the document
	// hash and re-embedded all fifty — at full provider cost — even though
	// forty-nine were identical. Keyed by chunk hash, so a chunk that merely
	// shifted position is still recognised.
	reusable := w.vectorStore.ChunkVectorsByHash(job.Collection, job.DocID)

	// Generate embedding for each chunk
	var chunkEmbeddings []vec.ChunkEmbedding
	var reusedCount int
	admitted := false
	for i, chunk := range chunks {
		chunkHash := vec.ContentHash(chunk)
		if cached, ok := reusable[chunkHash]; ok {
			chunkEmbeddings = append(chunkEmbeddings, vec.ChunkEmbedding{
				ChunkIndex: i,
				Vector:     cached,
				ChunkHash:  chunkHash,
			})
			reusedCount++
			continue
		}

		// Circuit breaker: while the provider is systematically down the
		// circuit is open — sleep it out instead of burning retries×30s
		// timeouts on every queued document (2026-11-08 embed storm).
		if until := w.breaker.deadline(); until.After(time.Now()) {
			if !w.waitBreaker(until) {
				return jobParked // worker stopping; the job stays pending
			}
		}

		// GO-043: the budget is asked once, before the document's first
		// provider call; a document that starts is finished.
		if !admitted && w.budget != nil {
			if w.budget.check(job.Collection) != nil {
				return jobParked
			}
			admitted = true
		}

		var vector []float32
		var embedErr error
		for attempt := 0; attempt < 3; attempt++ {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			vector, embedErr = w.provider.Embed(ctx, chunk, embedding.RoleDocument)
			cancel()
			if w.budget != nil {
				w.budget.spend(job.Collection, chunk)
			}
			if embedErr == nil {
				w.breaker.succeed()
				break
			}
			slog.Warn("embedding attempt failed", "attempt", attempt+1, "collection", job.Collection, "docID", job.DocID, "i", i, "err", embedErr)
			w.breaker.fail()
			if w.breaker.deadline().After(time.Now()) {
				break // circuit just opened — stop burning attempts on this chunk
			}
			time.Sleep(time.Duration(attempt+1) * embeddingRetryDelay)
		}

		if embedErr != nil {
			slog.Error("embedding failed after all attempts", "collection", job.Collection, "docID", job.DocID, "i", i, "err", embedErr)
			if w.metrics != nil {
				w.metrics.IncOp("embedding", "error")
			}
			return jobFailed
		}

		chunkEmbeddings = append(chunkEmbeddings, vec.ChunkEmbedding{
			ChunkIndex: i,
			Vector:     vector,
			ChunkHash:  chunkHash,
		})
	}

	if reusedCount > 0 {
		slog.Debug("reused unchanged chunk embeddings",
			"collection", job.Collection, "docID", job.DocID,
			"reused", reusedCount, "embedded", len(chunks)-reusedCount)
	}

	// A document deleted while its embedding was in flight — alone, or with
	// its collection — must not get vectors back afterwards: they would count
	// as embedded and rank in searches with nothing behind them (#331).
	if checker, ok := w.indexer.(documentChecker); ok && !checker.DocumentExists(job.Collection, job.DocID) {
		slog.Debug("document deleted while it was being embedded; vectors discarded",
			"collection", job.Collection, "docID", job.DocID)
		return jobDone
	}

	// Store all chunks in BoltDB
	noteEmbeddingProvenance(w.vectorStore, job.Collection, w.provider)
	if err := w.putChunks(job.Collection, job.DocID, chunkEmbeddings, contentHash); err != nil {
		slog.Error("failed to store embedding", "collection", job.Collection, "docID", job.DocID, "err", err)
		return jobStoreFailed
	}

	// Update the in-memory indexes — all of them, through the indexer. Which
	// ones a collection gets (disk-only collections keep only the quantized
	// index in RAM) is the indexer's decision, made once for every writer.
	for _, ce := range chunkEmbeddings {
		chunkKey := fmt.Sprintf("%s#%d", job.DocID, ce.ChunkIndex)
		if err := w.indexer.IndexChunk(job.Collection, chunkKey, ce.Vector); err != nil {
			// The provider now refuses to hand back an unusable vector, so
			// this is a vector that no longer matches its collection — most
			// often an embedding model changed under a collection that was
			// not reindexed (#252). The chunk is stored and unsearchable.
			slog.Warn("embedded chunk refused by the vector index; it will not be searchable until reindexed",
				"collection", job.Collection, "chunk", chunkKey, "err", err)
			if w.metrics != nil {
				w.metrics.IncOp("embedding", "index_refused")
			}
		}
	}

	// Clean stale chunks (if the document shrank) from every index, not only
	// flat: the others went on returning passages the document no longer had.
	w.vectorStore.CleanStaleChunks(job.Collection, job.DocID, len(chunkEmbeddings), w.indexer)

	if w.metrics != nil {
		w.metrics.IncOp("embedding", "completed")
	}
	return jobDone
}
