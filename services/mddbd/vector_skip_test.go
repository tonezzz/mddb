package main

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	json "mddb/internal/jsonx"
	vec "mddb/internal/vector"
)

// The vector-index skip list (card mddb-fork-vector-skip-embed-skip-
// collections): collections excluded from embedding are also excluded from
// the vector index — load, per-write indexing, reindex and stats — so a
// large embed-skipped collection like job-runs stops costing every boot.

func TestVectorIndexSkipped(t *testing.T) {
	t.Setenv("MDDB_EMBEDDING_SKIP_COLLECTIONS", "job-runs, telemetry-*")
	t.Setenv("MDDB_VECTOR_SKIP_COLLECTIONS", "bulk-*")
	for _, c := range []string{"job-runs", "telemetry-host", "bulk-archive"} {
		if !vectorIndexSkipped(c) {
			t.Errorf("vectorIndexSkipped(%q) = false, want true", c)
		}
	}
	for _, c := range []string{"ada-cms-pages", "job-runs-extra", "bulk"} {
		if vectorIndexSkipped(c) {
			t.Errorf("vectorIndexSkipped(%q) = true, want false", c)
		}
	}
}

func TestVectorIndexSkippedVectorListAlone(t *testing.T) {
	t.Setenv("MDDB_EMBEDDING_SKIP_COLLECTIONS", "")
	t.Setenv("MDDB_VECTOR_SKIP_COLLECTIONS", "job-runs")
	if !vectorIndexSkipped("job-runs") {
		t.Error("MDDB_VECTOR_SKIP_COLLECTIONS alone must skip")
	}
	if vectorIndexSkipped("ada-cms-pages") {
		t.Error("unlisted collection must not skip")
	}
}

func TestVectorIndexSkippedEmpty(t *testing.T) {
	t.Setenv("MDDB_EMBEDDING_SKIP_COLLECTIONS", "")
	t.Setenv("MDDB_VECTOR_SKIP_COLLECTIONS", "")
	if vectorIndexSkipped("job-runs") {
		t.Error("empty skip lists must skip nothing")
	}
}

// putTestVector stores one whole-document vector for collection/docID.
func putTestVector(t *testing.T, s *Server, collection, docID string) {
	t.Helper()
	if err := s.VectorStore.Put(collection, docID, []float32{0.1, 0.2, 0.3}, "m", "h"); err != nil {
		t.Fatalf("put vector %s/%s: %v", collection, docID, err)
	}
}

// A skip-listed collection is absent from the loaded index set: no vectors
// reach any searcher, the load state never counts it, and it reports ready
// immediately — the same as a collection with no vectors.
func TestLoadVectorIndexSkipsListedCollections(t *testing.T) {
	s, cleanup := newHandlerTestServer(t)
	defer cleanup()
	s.VectorIndex = vec.NewVectorIndex()
	s.VectorSearchers = newVectorSearchers(s.VectorIndex, s.QuantizedVecIndex, 10)
	t.Setenv("MDDB_EMBEDDING_SKIP_COLLECTIONS", "job-runs")

	for i := 0; i < 5; i++ {
		putTestVector(t, s, "job-runs", fmt.Sprintf("j%d", i))
	}
	for i := 0; i < 3; i++ {
		putTestVector(t, s, "docs", fmt.Sprintf("d%d", i))
	}

	s.loadVectorIndex()

	l := s.vectorLoad.Load()
	if l == nil {
		t.Fatal("no load state after loadVectorIndex")
	}
	if _, ok := l.counts["job-runs"]; ok {
		t.Error("job-runs must not be in the load's collection counts")
	}
	if l.counts["docs"] != 3 {
		t.Errorf("docs count = %d, want 3", l.counts["docs"])
	}
	if !l.collectionReady("job-runs") {
		t.Error("a skipped collection must report ready at once, like one with no vectors")
	}
	if got := s.VectorIndex.CollectionSize("job-runs"); got != 0 {
		t.Errorf("flat index holds %d job-runs vectors, want 0", got)
	}
	if got := s.VectorIndex.CollectionSize("docs"); got != 3 {
		t.Errorf("flat index holds %d docs vectors, want 3", got)
	}
}

// The write path: a chunk for a skip-listed collection is stored but never
// indexed — indexChunkWhere is the choke point the embedding worker,
// replication and reindex all pass through.
func TestIndexChunkSkipsListedCollection(t *testing.T) {
	s, cleanup := newHandlerTestServer(t)
	defer cleanup()
	s.VectorIndex = vec.NewVectorIndex()
	s.VectorSearchers = newVectorSearchers(s.VectorIndex, s.QuantizedVecIndex, 10)
	t.Setenv("MDDB_VECTOR_SKIP_COLLECTIONS", "job-runs")

	v := []float32{0.1, 0.2, 0.3}
	if err := (serverIndexes{s}).IndexChunk("job-runs", "j1#0", v); err != nil {
		t.Fatalf("indexChunk on skipped collection: %v", err)
	}
	if got := s.VectorIndex.CollectionSize("job-runs"); got != 0 {
		t.Errorf("skipped collection indexed %d chunks, want 0", got)
	}
	if err := (serverIndexes{s}).IndexChunk("docs", "d1#0", v); err != nil {
		t.Fatalf("indexChunk on normal collection: %v", err)
	}
	if got := s.VectorIndex.CollectionSize("docs"); got != 1 {
		t.Errorf("normal collection indexed %d chunks, want 1", got)
	}
}

// /v1/vector-stats reports a skipped collection's stored vectors as zero —
// they exist in the store but no index serves them.
func TestVectorStatsReportsSkippedCollectionUnembedded(t *testing.T) {
	s, cleanup := newHandlerTestServer(t)
	defer cleanup()
	s.Embedding = &mockEmbedding{dims: 3, model: "test-model"}
	s.VectorIndex.SetReady()
	t.Setenv("MDDB_EMBEDDING_SKIP_COLLECTIONS", "job-runs")

	addTestDoc(t, s, "job-runs", "j1", "en", "# run one", nil)
	addTestDoc(t, s, "docs", "d1", "en", "# doc one", nil)
	putTestVector(t, s, "job-runs", "j1")
	putTestVector(t, s, "docs", "d1")

	rec := httptest.NewRecorder()
	s.handleVectorStats(rec, httptest.NewRequest(http.MethodGet, "/v1/vector-stats", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	var resp map[string]interface{}
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode: %v", err)
	}
	collections, _ := resp["collections"].(map[string]interface{})
	jr, ok := collections["job-runs"].(map[string]interface{})
	if !ok {
		t.Fatalf("job-runs missing from collections: %v", collections)
	}
	if n, _ := jr["embedded_documents"].(float64); n != 0 {
		t.Errorf("job-runs embedded_documents = %v, want 0", n)
	}
	if n, _ := jr["total_chunks"].(float64); n != 0 {
		t.Errorf("job-runs total_chunks = %v, want 0", n)
	}
	if n, _ := jr["total_documents"].(float64); n != 1 {
		t.Errorf("job-runs total_documents = %v, want 1 (docs still exist)", n)
	}
	docs, ok := collections["docs"].(map[string]interface{})
	if !ok {
		t.Fatalf("docs missing from collections: %v", collections)
	}
	if n, _ := docs["embedded_documents"].(float64); n != 1 {
		t.Errorf("docs embedded_documents = %v, want 1", n)
	}
}

// Reindexing a skip-listed collection is refused: its vectors would be
// stored but never indexed, so the embed spend buys nothing.
func TestReindexRefusesSkippedCollection(t *testing.T) {
	s, cleanup := newHandlerTestServer(t)
	defer cleanup()
	s.Embedding = &mockEmbedding{dims: 3, model: "test-model"}
	s.VectorIndex.SetReady()
	t.Setenv("MDDB_EMBEDDING_SKIP_COLLECTIONS", "job-runs")
	addTestDoc(t, s, "job-runs", "j1", "en", "# run one", nil)

	if _, err := s.reindexVectors(context.Background(), "job-runs", true, nil); err == nil ||
		!strings.Contains(err.Error(), "skip list") {
		t.Fatalf("reindexVectors on skipped collection: %v", err)
	}

	rec := doRequest(t, s.handleVectorReindex, VectorReindexRequestHTTP{Collection: "job-runs", Force: true})
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("handleVectorReindex on skipped collection: %d, want 400; %s", rec.Code, rec.Body.String())
	}
}
