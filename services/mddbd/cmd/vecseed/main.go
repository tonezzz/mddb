// vecseed populates a fresh bbolt db with synthetic vectors matching the
// production vector payload — same chunk counts, same 768 dims — so the
// index-build benchmark measures structure-building cost, not data volume.
package main

import (
	"fmt"
	"math/rand"
	"os"
	"time"

	bolt "go.etcd.io/bbolt"
	"mddb/internal/vector"
)

// Real distribution from /v1/vector-stats on 2026-10-01.
var collections = map[string]int{
	"ada-ha-bank-devin-tony":    29403,
	"host-logs":                 1899,
	"ada-ha-events-tony":        1857,
	"ada-ha-events-michael":     1490,
	"ada-ha-scenario-reports":   1031,
	"ada-cms-pages":             450,
	"ada-ha-bank-github":        700,
	"chaba-docs":                900,
	"kb-features":               800,
	"yomi-digest":               350,
	"ada-ha-snapshots-tony":     600,
	"ada-ha-bank-tony":          400,
	"misc-tail":                 1081, // ~39,961 total
}

func main() {
	dbPath := os.Args[1]
	const dims = 768
	rng := rand.New(rand.NewSource(42))

	db, err := bolt.Open(dbPath, 0o600, &bolt.Options{Timeout: 30 * time.Second})
	if err != nil {
		panic(err)
	}
	defer db.Close()

	vs := vector.NewVectorStore(db)
	if err := vs.EnsureBucket(); err != nil {
		panic(err)
	}

	total := 0
	for coll, nChunks := range collections {
		const chunksPerDoc = 10
		for i := 0; i < nChunks; i += chunksPerDoc {
			docID := fmt.Sprintf("doc-%d", i/chunksPerDoc)
			n := chunksPerDoc
			if i+n > nChunks {
				n = nChunks - i
			}
			chunks := make([]vector.ChunkEmbedding, n)
			for j := range chunks {
				v := make([]float32, dims)
				for k := range v {
					v[k] = rng.Float32()*2 - 1
				}
				chunks[j] = vector.ChunkEmbedding{ChunkIndex: j, Vector: v, ChunkHash: fmt.Sprintf("h%d", j)}
			}
			if err := vs.PutChunks(coll, docID, chunks, "synthetic", "seed"); err != nil {
				panic(err)
			}
			total += n
		}
		fmt.Printf("%-30s %d chunks\n", coll, nChunks)
	}
	fmt.Printf("total: %d vectors × %d dims\n", total, dims)
}
