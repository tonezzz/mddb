package main

import "testing"

func TestEmbeddingSkipped(t *testing.T) {
	t.Setenv("MDDB_EMBEDDING_SKIP_COLLECTIONS", "job-runs, telemetry-*")
	for _, c := range []string{"job-runs", "telemetry-host", "telemetry-x-y"} {
		if !embeddingSkipped(c) {
			t.Errorf("embeddingSkipped(%q) = false, want true", c)
		}
	}
	for _, c := range []string{"ada-cms-pages", "job-runs-extra", "telemetry"} {
		// "telemetry" alone does not match prefix "telemetry-"; job-runs-extra
		// is not the exact name job-runs.
		if embeddingSkipped(c) {
			t.Errorf("embeddingSkipped(%q) = true, want false", c)
		}
	}
}

func TestEmbeddingSkippedEmpty(t *testing.T) {
	t.Setenv("MDDB_EMBEDDING_SKIP_COLLECTIONS", "")
	if embeddingSkipped("job-runs") {
		t.Error("empty skip list must skip nothing")
	}
}
