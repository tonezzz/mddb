package main

import (
	"log/slog"
	"os"
	"sort"
	"strings"

	"mddb/internal/embedding"
	"mddb/internal/storage"
	"mddb/internal/vector"

	bolt "go.etcd.io/bbolt"
)

// Putting one chunk's vector into the in-memory indexes (#252).
//
// The same block — every float32 searcher except the quantized one, then the
// quantized index, skipping float32 entirely for disk-only collections — was
// written out at three call sites, and each discarded what the indexes had to
// say. When an index refused a vector the chunk simply was not there, and the
// caller reported the document as embedded. This is the one copy, and it
// returns the refusal so the caller can count it.

// indexChunk adds one chunk vector to every in-memory index the server keeps.
//
// Every index is attempted even after one refuses, so a vector the graph cannot
// hold still reaches the ones that can; the first refusal is what the caller
// gets back, because a chunk missing from the index it was asked for is a
// failed chunk whatever the others did.
func (s *Server) indexChunk(collection, chunkKey string, vec []float32, diskOnly bool) error {
	return s.indexChunkWhere(collection, chunkKey, vec, diskOnly, nil)
}

// indexChunkWhere is indexChunk for the load at startup (SRCH-023): an index
// that was read from the collection's checkpoint already holds the chunk,
// unless pending names it as one the checkpoint did not cover. A nil pending
// adds to every index.
func (s *Server) indexChunkWhere(collection, chunkKey string, vec []float32, diskOnly bool, pending annPending) error {
	// A vector-skipped collection has no in-memory index: the vector stays
	// in the store, but no searcher is asked to hold it. This is the one
	// choke point every writer passes — the embedding worker, replication,
	// reindex and the startup load.
	if vectorIndexSkipped(collection) {
		return nil
	}
	var first error
	keep := func(err error) {
		if err != nil && first == nil {
			first = err
		}
	}

	if !diskOnly {
		for name, searcher := range s.VectorSearchers {
			if name == "quantized" || !pending.needs(name, chunkKey) {
				continue // quantized: populated below, for disk-only collections too
			}
			keep(searcher.Add(collection, chunkKey, vec))
		}
	}
	if s.QuantizedVecIndex != nil && pending.needs("quantized", chunkKey) {
		keep(s.QuantizedVecIndex.Add(collection, chunkKey, vec))
	}
	return first
}

// serverIndexes is every in-memory index the server keeps, seen as one.
//
// The embedding worker used to hold the flat index alone. Every document
// embedded after startup therefore reached flat search and nothing else: HNSW,
// IVF, PQ, OPQ, SQ, SQ4 and BQ answered from a snapshot of the store taken at
// the last startup or reindex, and a query naming one of them returned nothing
// for a document added a minute earlier — served by the index it asked for,
// with no error and no fallback. A restart repaired it, by reloading every
// index from the store, which is why it looked fine to anyone who checked
// after one. Replication and the gRPC reindex had the same blind spot.
//
// Passing this instead of an index gives every writer the same view.
type serverIndexes struct{ s *Server }

// IndexChunk adds a chunk to every index, routing disk-only collections to the
// quantized index alone.
func (x serverIndexes) IndexChunk(collection, chunkKey string, vec []float32) error {
	return x.s.indexChunk(collection, chunkKey, vec, x.s.collectionDiskOnly(collection))
}

// DocumentExists reports whether a document is still stored.
func (x serverIndexes) DocumentExists(collection, docID string) bool {
	exists := false
	_ = x.s.DBViewC(collection, func(tx *bolt.Tx) error {
		if b := tx.Bucket(x.s.BucketNames.Docs); b != nil {
			exists = b.Get(storage.DocKey(collection, docID)) != nil
		}
		return nil
	})
	return exists
}

// Remove drops a chunk from every index. The quantized index is one of the
// searchers, so iterating them covers it.
func (x serverIndexes) Remove(collection, chunkKey string) {
	for _, searcher := range x.s.VectorSearchers {
		searcher.Remove(collection, chunkKey)
	}
}

// startEmbeddingWorker builds, wires and starts the worker for a provider.
//
// Written out three times before — twice at startup and once when the
// embedding configuration changes at runtime — and the third copy had drifted:
// it passed a queue size of 1000 where the others read
// MDDB_EMBEDDING_QUEUE_SIZE, so changing the provider at runtime quietly
// reset the queue an operator had sized (#232).
func (s *Server) startEmbeddingWorker(provider embedding.Provider) {
	s.EmbeddingWorker = NewEmbeddingWorker(provider, s.VectorStore, s.VectorIndex, EmbeddingQueueSize())
	s.EmbeddingWorker.SetIndexer(serverIndexes{s})
	s.EmbeddingWorker.budget = s.quotas().budget                   // GO-043
	s.EmbeddingWorker.SetObserver(s.queueObserver(queueEmbedding)) // GO-054
	// GO-042: tell listeners when a collection's embeddings have caught up,
	// so a client can wait for an event instead of polling the status.
	s.EmbeddingWorker.Pending().OnDrained(s.announceIndexed)
	s.EmbeddingWorker.SetSpillPath(spillPath(s.Path)) // MEM-2768
	s.EmbeddingWorker.Start(2)
}

// newVectorSearchers builds the set of search algorithms a server offers.
//
// One function for production and tests. The test server used to build its
// own map with flat and quantized in it and nothing else, so no test ever ran
// against HNSW, IVF, PQ, OPQ, SQ, SQ4 or BQ — which is how every one of them
// missing each document embedded after startup went unnoticed. A fixture that
// assembles the indexes differently from production tests a server nobody
// runs.
func newVectorSearchers(flat *vector.VectorIndex, quantized *vector.QuantizedVectorIndex, bqRerank int) map[string]vector.VectorSearcher {
	searchers := map[string]vector.VectorSearcher{
		"flat": flat,
		"hnsw": vector.NewHNSWIndex(vector.DefaultHNSWM, vector.DefaultHNSWEfConstruction, vector.DefaultHNSWEfSearch),
		"ivf":  vector.NewIVFIndex(vector.DefaultIVFNProbe, 20),
		"pq":   vector.NewPQIndex(8, 256, 20),
		"opq":  vector.NewOPQIndex(8, 256, 20, 5),
		"sq":   vector.NewSQIndex(),
		// SRCH-003: 4 bits per dimension, two dimensions per byte. Keeps
		// 99.5% of int8's recall at half its storage — measured, not assumed;
		// see TestQuantizerRecallCurve.
		"sq4":       vector.NewSQ4Index(),
		"bq":        vector.NewBQIndex(bqRerank),
		"quantized": quantized,
	}

	// MDDB_VECTOR_ALGORITHMS restricts which searchers are built and kept.
	// Every vector is inserted into every searcher at startup and on write,
	// so indexes nobody queries still cost full build time and RAM. "flat"
	// and "quantized" always survive: flat is the default query path and
	// quantized backs disk-only collections and per-collection quantization.
	if allow := os.Getenv("MDDB_VECTOR_ALGORITHMS"); allow != "" {
		keep := map[string]bool{"flat": true, "quantized": true}
		for _, a := range strings.Split(allow, ",") {
			if a = strings.TrimSpace(a); a != "" {
				keep[a] = true
			}
		}
		var enabled []string
		for name := range searchers {
			if keep[name] {
				enabled = append(enabled, name)
			} else {
				delete(searchers, name)
			}
		}
		sort.Strings(enabled)
		slog.Info("vector algorithms restricted", "enabled", enabled)
	}
	return searchers
}

// searcherNames lists the enabled vector algorithms, sorted. The set varies
// under MDDB_VECTOR_ALGORITHMS, so logs and error messages report what is
// actually loaded rather than the full build list.
func searcherNames(s *Server) []string {
	names := make([]string, 0, len(s.VectorSearchers))
	for name := range s.VectorSearchers {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}
