package main

import (
	"context"
	"fmt"
	"testing"

	proto "mddb/proto"
)

// MEM-3288 evidence: the same 500-document delete through the path
// /v1/delete-batch used to take (a deleteDocumentInternal loop, several bolt
// commits per document) and the BatchDeleter path it now shares with gRPC
// and MCP (one commit for the documents, batched commits for the derived
// indexes). Run:
//
//	go test -bench 'BenchmarkDeleteBatch' -benchmem -run '^$' ./services/mddbd/

const deleteBenchDocs = 500

// benchDeleteSetup builds a server holding deleteBenchDocs indexed
// documents and returns the delete requests for them.
func benchDeleteSetup(b *testing.B) (*Server, []*proto.DeleteDocument, func()) {
	b.Helper()
	s, cleanup := newHandlerTestServer(b)
	defer s.closeCollectionFiles()

	deletes := make([]*proto.DeleteDocument, 0, deleteBenchDocs)
	for i := 0; i < deleteBenchDocs; i++ {
		key := fmt.Sprintf("doc-%05d", i)
		addTestDoc(b, s, "bench", key, "en", "bench body "+key, nil)
		deletes = append(deletes, &proto.DeleteDocument{Key: key, Lang: "en"})
	}
	return s, deletes, cleanup
}

// The old /v1/delete-batch behaviour: deleteDocumentInternal per document.
func BenchmarkDeleteBatchPerDocLoop(b *testing.B) {
	b.ReportAllocs()
	for b.Loop() {
		b.StopTimer()
		s, deletes, cleanup := benchDeleteSetup(b)
		b.StartTimer()

		for _, d := range deletes {
			if err := s.deleteDocumentInternal("bench", d.Key, d.Lang); err != nil {
				b.Fatal(err)
			}
		}

		b.StopTimer()
		cleanup()
		b.StartTimer()
	}
	b.ReportMetric(float64(deleteBenchDocs)/b.Elapsed().Seconds()*float64(b.N), "docs/s")
}

// The new shared path: BatchDeleter.ProcessBatchDelete.
func BenchmarkDeleteBatchBatchDeleter(b *testing.B) {
	b.ReportAllocs()
	for b.Loop() {
		b.StopTimer()
		s, deletes, cleanup := benchDeleteSetup(b)
		b.StartTimer()

		resp, err := NewBatchDeleter(s, 8).ProcessBatchDelete(context.Background(), "bench", deletes)
		if err != nil {
			b.Fatal(err)
		}
		if resp.Deleted != deleteBenchDocs {
			b.Fatalf("deleted %d of %d", resp.Deleted, deleteBenchDocs)
		}

		b.StopTimer()
		cleanup()
		b.StartTimer()
	}
	b.ReportMetric(float64(deleteBenchDocs)/b.Elapsed().Seconds()*float64(b.N), "docs/s")
}
