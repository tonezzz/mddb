package main

import (
	"bytes"
	"context"
	"net/http"
	"testing"

	bolt "go.etcd.io/bbolt"

	proto "mddb/proto"
)

// MEM-3288: batch deletes used to orphan every derived index entry.
// commitDelete removed the document buckets but never ran afterDelete, so
// gRPC and MCP batch deletes left full-text postings, TTL entries, geo
// points and vectors behind — and the HTTP /v1/delete-batch loop paid a
// bolt commit per document per index. The shared path now batches them.
func TestBatchDeleteRemovesDerivedEntries(t *testing.T) {
	s, cleanup := newHandlerTestServer(t)
	defer cleanup()
	defer s.closeCollectionFiles()

	term := "zxqvraretoken"
	for _, key := range []string{"alpha", "beta", "gamma"} {
		addTestDoc(t, s, "c", key, "en", "the "+term+" document", nil)
	}
	// One document with a TTL entry, deleted in the same batch.
	ttlDoc, _, err := s.addDocument("c", "ttl-doc", "en", nil, "expiring "+term, 3600, true)
	if err != nil {
		t.Fatal(err)
	}

	hits, err := s.FTSIndex.Search("c", term, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) != 4 {
		t.Fatalf("precondition: %d hits for %q, want 4", len(hits), term)
	}

	deletes := []*proto.DeleteDocument{
		{Key: "alpha", Lang: "en"},
		{Key: "beta", Lang: "en"},
		{Key: "gamma", Lang: "en"},
		{Key: "ttl-doc", Lang: "en"},
		{Key: "ghost", Lang: "en"}, // not found — must not be cleaned or counted
	}
	resp, err := NewBatchDeleter(s, 2).ProcessBatchDelete(context.Background(), "c", deletes)
	if err != nil {
		t.Fatal(err)
	}
	if resp.Deleted != 4 || resp.NotFound != 1 || resp.Failed != 0 {
		t.Fatalf("deleted %d notFound %d failed %d (%v), want 4/1/0",
			resp.Deleted, resp.NotFound, resp.Failed, resp.Errors)
	}

	// Full-text postings for the deleted documents are gone.
	hits, err = s.FTSIndex.Search("c", term, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) != 0 {
		t.Errorf("%d FTS hits survived the batch delete: %v", len(hits), hits)
	}

	// The TTL reverse index holds no entry for the deleted document.
	if err := s.DBViewC("c", func(tx *bolt.Tx) error {
		bRev := tx.Bucket([]byte("ttlrev"))
		if bRev == nil {
			return nil
		}
		return bRev.ForEach(func(k, v []byte) error {
			if bytes.HasPrefix(k, []byte("c|"+ttlDoc.ID)) {
				t.Errorf("ttlrev entry %q survived", k)
			}
			return nil
		})
	}); err != nil {
		t.Fatal(err)
	}
}

// The HTTP /v1/delete-batch handler takes the same BatchDeleter path, so its
// deletes clean the derived indexes too — and still answer the documented
// response shape.
func TestDeleteBatchHandlerRemovesFTSEntries(t *testing.T) {
	s, cleanup := newHandlerTestServer(t)
	defer cleanup()
	defer s.closeCollectionFiles()

	term := "zxqvhttptoken"
	for _, key := range []string{"one", "two"} {
		addTestDoc(t, s, "blog", key, "en", "body with "+term, nil)
	}

	rec := doRequest(t, s.handleDeleteBatch, map[string]any{
		"collection": "blog",
		"documents": []map[string]string{
			{"key": "one", "lang": "en"},
			{"key": "two", "lang": "en"},
			{"key": "gone", "lang": "en"},
		},
	})
	if rec.Code != http.StatusOK {
		t.Fatalf("delete-batch: %d %s", rec.Code, rec.Body.String())
	}

	hits, err := s.FTSIndex.Search("blog", term, 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) != 0 {
		t.Errorf("%d FTS hits survived the HTTP batch delete: %v", len(hits), hits)
	}
}
