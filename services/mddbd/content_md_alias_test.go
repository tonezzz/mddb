package main

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// MEM-1904: the HTTP write surface accepts "content_md" as an alias for the
// canonical "contentMd", and rejects payloads naming neither — the case that
// used to store an empty document with HTTP 200.

func postJSON(t *testing.T, handler http.HandlerFunc, path, body string) *httptest.ResponseRecorder {
	t.Helper()
	rec := httptest.NewRecorder()
	handler(rec, httptest.NewRequest(http.MethodPost, path, bytes.NewReader([]byte(body))))
	return rec
}

func TestHandleAddContentMDSnakeAlias(t *testing.T) {
	s, cleanup := newHandlerTestServer(t)
	defer cleanup()

	rec := postJSON(t, s.handleAdd, "/v1/add",
		`{"collection":"c","key":"k1","lang":"en","content_md":"# snake"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("alias add: %d %s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "# snake") {
		t.Fatalf("alias content not stored: %s", rec.Body.String())
	}
}

func TestHandleAddMissingContentRejected(t *testing.T) {
	s, cleanup := newHandlerTestServer(t)
	defer cleanup()

	rec := postJSON(t, s.handleAdd, "/v1/add",
		`{"collection":"c","key":"k2","lang":"en","meta":{"a":["b"]}}`)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d; body=%s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "contentMd") || !strings.Contains(rec.Body.String(), "content_md") {
		t.Fatalf("error should name both spellings: %s", rec.Body.String())
	}

	// An explicit empty string is an intentional empty doc — still allowed.
	rec = postJSON(t, s.handleAdd, "/v1/add",
		`{"collection":"c","key":"k3","lang":"en","contentMd":""}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("explicit empty content should pass: %d %s", rec.Code, rec.Body.String())
	}
}

func TestHandleAddCanonicalContentWins(t *testing.T) {
	s, cleanup := newHandlerTestServer(t)
	defer cleanup()

	rec := postJSON(t, s.handleAdd, "/v1/add",
		`{"collection":"c","key":"k4","lang":"en","contentMd":"# canonical","content_md":"# snake"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("dual-spelling add: %d %s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "# canonical") || strings.Contains(rec.Body.String(), "# snake") {
		t.Fatalf("canonical contentMd should win: %s", rec.Body.String())
	}
}

func TestHandleUpdateContentMDSnakeAlias(t *testing.T) {
	s, cleanup := newHandlerTestServer(t)
	defer cleanup()

	postJSON(t, s.handleAdd, "/v1/add",
		`{"collection":"c","key":"k5","lang":"en","contentMd":"old"}`)

	rec := httptest.NewRecorder()
	s.handleUpdate(rec, httptest.NewRequest(http.MethodPatch, "/v1/update",
		bytes.NewReader([]byte(`{"collection":"c","key":"k5","lang":"en","content_md":"new"}`))))
	if rec.Code != http.StatusOK {
		t.Fatalf("alias update: %d %s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "new") {
		t.Fatalf("alias content not applied: %s", rec.Body.String())
	}
}

func TestHandleAddBatchContentMDSnakeAlias(t *testing.T) {
	s, cleanup := newHandlerTestServer(t)
	defer cleanup()

	rec := postJSON(t, s.handleAddBatch, "/v1/add-batch",
		`{"collection":"c","documents":[{"key":"b1","lang":"en","content_md":"# batch snake"}]}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("alias batch: %d %s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), `"added":1`) {
		t.Fatalf("batch doc not added: %s", rec.Body.String())
	}

	rec = postJSON(t, s.handleAddBatch, "/v1/add-batch",
		`{"collection":"c","documents":[{"key":"b2","lang":"en","contentMd":"ok"},{"key":"b3","lang":"en"}]}`)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("content-less batch member should 400 the batch, got %d; body=%s", rec.Code, rec.Body.String())
	}
}

func TestHandleIngestContentMDSnakeAlias(t *testing.T) {
	s, cleanup := newHandlerTestServer(t)
	defer cleanup()

	rec := postJSON(t, s.handleIngest, "/v1/ingest",
		`{"collection":"c","documents":[{"key":"i1","lang":"en","content_md":"# ingest snake","url":"https://example.com/x"}]}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("alias ingest: %d %s", rec.Code, rec.Body.String())
	}

	rec = postJSON(t, s.handleIngest, "/v1/ingest",
		`{"collection":"c","documents":[{"key":"i2","lang":"en","url":"https://example.com/y"}]}`)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("content-less ingest doc should 400, got %d; body=%s", rec.Code, rec.Body.String())
	}
}
