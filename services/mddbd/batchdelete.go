package main

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"sync"

	"mddb/internal/binlog"
	"mddb/internal/cache"
	"mddb/internal/storage"
	proto "mddb/proto"

	bolt "go.etcd.io/bbolt"
)

// BatchDeleter handles batch delete operations
type BatchDeleter struct {
	server     *Server
	maxWorkers int
}

// NewBatchDeleter creates a new batch deleter
func NewBatchDeleter(server *Server, maxWorkers int) *BatchDeleter {
	if maxWorkers <= 0 {
		maxWorkers = 8
	}
	return &BatchDeleter{
		server:     server,
		maxWorkers: maxWorkers,
	}
}

// DeletedDoc represents a document to delete
type DeletedDoc struct {
	Key     string
	Lang    string
	DocID   string
	Found   bool
	OldMeta map[string][]string
	// OldDoc is the stored document, kept only when delete triggers are
	// enabled — they evaluate against its content (MEM-3288: retaining every
	// document of a large batch would hold the whole batch in memory for a
	// feature that is off by default).
	OldDoc *storage.Doc
	Error  error
	// deleted marks the documents commitDelete's transaction actually
	// removed; afterBatchDelete cleans up only those.
	deleted bool
}

// ProcessBatchDelete processes multiple document deletions in parallel
func (bd *BatchDeleter) ProcessBatchDelete(ctx context.Context, collection string, deleteDocs []*proto.DeleteDocument) (*proto.DeleteBatchResponse, error) {
	if len(deleteDocs) == 0 {
		return &proto.DeleteBatchResponse{}, nil
	}

	// Phase 1: Parallel lookup
	deleted := bd.parallelLookup(ctx, collection, deleteDocs)

	// Phase 2: Single transaction delete
	resp := bd.commitDelete(collection, deleted)

	return resp, nil
}

// parallelLookup looks up documents in parallel
func (bd *BatchDeleter) parallelLookup(ctx context.Context, collection string, deleteDocs []*proto.DeleteDocument) []*DeletedDoc {
	deleted := make([]*DeletedDoc, len(deleteDocs))

	numWorkers := bd.maxWorkers
	if len(deleteDocs) < numWorkers {
		numWorkers = len(deleteDocs)
	}

	jobs := make(chan int, len(deleteDocs))
	var wg sync.WaitGroup

	// Start workers
	for w := 0; w < numWorkers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for idx := range jobs {
				deleted[idx] = bd.lookupDocument(collection, deleteDocs[idx])
			}
		}()
	}

	// Send jobs
	for i := range deleteDocs {
		jobs <- i
	}
	close(jobs)

	wg.Wait()
	return deleted
}

// lookupDocument looks up a document for deletion
func (bd *BatchDeleter) lookupDocument(collection string, deleteDoc *proto.DeleteDocument) *DeletedDoc {
	result := &DeletedDoc{
		Key:  deleteDoc.Key,
		Lang: deleteDoc.Lang,
	}

	// Validate
	if deleteDoc.Key == "" || deleteDoc.Lang == "" {
		result.Error = fmt.Errorf("missing key or lang")
		return result
	}

	// Generate ID
	docID := genID(collection, deleteDoc.Key, deleteDoc.Lang)
	result.DocID = docID

	// Load existing document (to get metadata for cleanup)
	err := bd.server.DBViewC(collection, func(tx *bolt.Tx) error {
		bDocs := tx.Bucket(bd.server.BucketNames.Docs)
		if v := bDocs.Get(storage.DocKey(collection, docID)); v != nil {
			existingDoc, err := loadDoc(v)
			if err != nil {
				return err
			}
			result.Found = true
			result.OldMeta = existingDoc.Meta
			if bd.server.AutomationManager != nil && env("MDDB_TRIGGERS", "false") == "true" {
				result.OldDoc = existingDoc
			}
		}
		return nil
	})

	if err != nil {
		result.Error = err
		return result
	}

	return result
}

// commitDelete commits all deletions in a single transaction
func (bd *BatchDeleter) commitDelete(collection string, deleted []*DeletedDoc) *proto.DeleteBatchResponse {
	resp := &proto.DeleteBatchResponse{}

	var bo binlog.BinlogOps
	// Single transaction for all deletions
	err := bd.server.DBUpdateC(collection, bo.InTx(bd.server.Binlog, func(tx *bolt.Tx) error {
		bDocs := tx.Bucket(bd.server.BucketNames.Docs)
		bIdx := tx.Bucket(bd.server.BucketNames.IdxMeta)
		bRev := tx.Bucket(bd.server.BucketNames.Rev)
		bByK := tx.Bucket(bd.server.BucketNames.ByKey)

		for _, d := range deleted {
			if d.Error != nil {
				resp.Failed++
				resp.Errors = append(resp.Errors, fmt.Sprintf("%s/%s: %v", d.Key, d.Lang, d.Error))
				continue
			}

			if !d.Found {
				resp.NotFound++
				continue
			}

			// Delete document
			docKey := storage.DocKey(collection, d.DocID)
			if err := bDocs.Delete(docKey); err != nil {
				resp.Failed++
				resp.Errors = append(resp.Errors, fmt.Sprintf("%s/%s: delete error: %v", d.Key, d.Lang, err))
				continue
			}
			bo.Delete("docs", docKey)

			// Delete the key-index entry: one per document, whatever spelling
			// the request uses (DOC-017).
			byKeyKey := storage.ByKeyKey(collection, d.Key, d.Lang)
			_ = bByK.Delete(byKeyKey)
			bo.Delete("bykey", byKeyKey)

			// Delete metadata indices
			if d.OldMeta != nil {
				for mk, vals := range d.OldMeta {
					for _, mv := range vals {
						metaKey := append(storage.MetaKeyPrefix(collection, mk, mv), []byte(d.DocID)...)
						_ = bIdx.Delete(metaKey)
						bo.Delete("idxmeta", metaKey)
					}
				}
			}

			// Delete revisions
			revPrefix := storage.RevPrefix(collection, d.DocID)
			c := bRev.Cursor()
			for k, _ := c.Seek(revPrefix); k != nil && bytes.HasPrefix(k, revPrefix); k, _ = c.Next() {
				_ = bRev.Delete(k)
				bo.Delete("rev", k)
			}

			// Invalidate cache
			cacheKey := cache.BuildCacheKey(collection, d.Key, d.Lang)
			bd.server.Cache.Delete(cacheKey)

			d.deleted = true
			resp.Deleted++
		}

		return nil
	}))
	err = bo.Settle(bd.server.Binlog, err)

	if err != nil {
		resp.Failed++
		resp.Errors = append(resp.Errors, fmt.Sprintf("transaction error: %v", err))
	} else {
		// Once per batch rather than per document: the generation counter
		// makes one bump enough for the whole collection (GO-031).
		bd.server.invalidateSearchCache(collection)
		bd.afterBatchDelete(collection, deleted)
	}

	return resp
}

// afterBatchDelete runs the clean-up a committed batch delete owes each
// document — what deleteDocumentIf's dropDocumentVectors and afterDelete do
// per document, with the bolt-backed stores batched: one transaction per
// thousand documents instead of one per document. That per-document commit
// loop was the delete collapse on the ops bank (MEM-3288): every transport
// that took this path — gRPC and MCP already did — orphaned the full-text,
// TTL, geo and vector entries the single-document delete removes.
func (bd *BatchDeleter) afterBatchDelete(collection string, deleted []*DeletedDoc) {
	s := bd.server
	docIDs := make([]string, 0, len(deleted))
	for _, d := range deleted {
		if d.deleted {
			docIDs = append(docIDs, d.DocID)
		}
	}
	if len(docIDs) == 0 {
		return
	}

	// Vectors first, as deleteDocumentIf orders them before afterDelete.
	s.dropBatchVectors(collection, docIDs)

	if s.TTLManager != nil {
		if err := s.TTLManager.RemoveDocs(collection, docIDs); err != nil {
			slog.Warn("batch TTL cleanup failed", "collection", collection, "err", err)
		}
	}
	// Automation triggers before FTS cleanup so docs are still searchable,
	// the order afterDelete keeps.
	if s.AutomationManager != nil && env("MDDB_TRIGGERS", "false") == "true" {
		for _, d := range deleted {
			if !d.deleted || d.OldDoc == nil {
				continue
			}
			doc := *d.OldDoc
			go s.AutomationManager.EvaluateTriggers(collection, doc, "delete")
		}
	}
	for _, d := range deleted {
		if !d.deleted {
			continue
		}
		// Payloads leave the backend after the commit, as in
		// deleteCollection: best effort, logged rather than reported.
		if err := s.deleteDocPayload(collection, d.DocID); err != nil {
			slog.Warn("deleting a document body from the collection's backend failed",
				"collection", collection, "docID", d.DocID, "err", err)
		}
		s.invalidateDocReadCaches(collection, d.Key, d.Lang)
	}
	if s.FTSIndex != nil {
		if err := s.FTSIndex.RemoveDocs(collection, docIDs); err != nil {
			slog.Warn("batch full-text cleanup failed", "collection", collection, "err", err)
		}
	}
	if s.GeoStore != nil {
		if err := s.GeoStore.DeleteDocs(collection, docIDs); err != nil {
			slog.Warn("batch geo cleanup failed", "collection", collection, "err", err)
		}
	}
	for _, d := range deleted {
		if !d.deleted {
			continue
		}
		if s.GeoIndex != nil {
			s.GeoIndex.Remove(collection, d.DocID)
		}
		if s.GeoHashIndex != nil {
			s.GeoHashIndex.Remove(collection, d.DocID)
		}
		if s.WebhookManager != nil {
			s.WebhookManager.Fire("doc.deleted", collection, d.Key, d.Lang, nil)
		}
		if s.SSEHub != nil {
			s.SSEHub.BroadcastWithAuth("doc.deleted", collection, d.Key, d.Lang, s.AuthManager)
		}
	}
}
