package main

import (
	"errors"
	"log/slog"
	json "mddb/internal/jsonx"
	proto "mddb/proto"
	"net/http"
)

// handleDelete deletes a single document from a collection
func (s *Server) handleDelete(w http.ResponseWriter, r *http.Request) {
	var req DeleteRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		bad(w, err)
		return
	}
	if req.Collection == "" || req.Key == "" || req.Lang == "" {
		bad(w, errors.New("missing fields"))
		return
	}

	// Check write permission
	if s.AuthManager != nil {
		if err := s.AuthManager.CheckPermission(r.Context(), req.Collection, PermWrite); err != nil {
			http.Error(w, `{"error":"forbidden"}`, http.StatusForbidden)
			return
		}
	}

	if err := s.deleteDocumentIf(req.Collection, req.Key, req.Lang, req.ExpectedRevision); err != nil {
		writeDeleteError(w, err)
		return
	}

	ok(w, map[string]interface{}{
		"status":     "deleted",
		"collection": req.Collection,
		"key":        req.Key,
		"lang":       req.Lang,
	})
}

// handleDeleteBatch deletes multiple documents in a single request.
func (s *Server) handleDeleteBatch(w http.ResponseWriter, r *http.Request) {
	// A batch's work outlives the write timeout on a large collection or a
	// slow disk, and is not cancelled by it; only the answer was lost (#315).
	liftWriteDeadline(w, r)
	var req struct {
		Collection string `json:"collection"`
		Documents  []struct {
			Key  string `json:"key"`
			Lang string `json:"lang"`
		} `json:"documents"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		bad(w, err)
		return
	}
	if req.Collection == "" {
		bad(w, errors.New("missing collection"))
		return
	}
	if len(req.Documents) == 0 {
		bad(w, errors.New("missing documents"))
		return
	}

	if s.AuthManager != nil {
		if err := s.AuthManager.CheckPermission(r.Context(), req.Collection, PermWrite); err != nil {
			http.Error(w, `{"error":"forbidden"}`, http.StatusForbidden)
			return
		}
	}

	// The same BatchDeleter gRPC and MCP use: parallel lookup plus one
	// transaction for the document deletes, then batched clean-up of the
	// full-text, TTL, geo and vector entries. The per-document loop this
	// replaces paid several bolt commits per document — ~193s for 500 on the
	// ops bank (MEM-3288).
	protoDocs := make([]*proto.DeleteDocument, len(req.Documents))
	for i, d := range req.Documents {
		protoDocs[i] = &proto.DeleteDocument{Key: d.Key, Lang: d.Lang}
	}
	resp, err := NewBatchDeleter(s, 8).ProcessBatchDelete(r.Context(), req.Collection, protoDocs)
	if err != nil {
		bad(w, err)
		return
	}

	ok(w, map[string]interface{}{
		"deleted":  resp.Deleted,
		"notFound": resp.NotFound,
		// Deprecated since 2.19.0: the snake_case spelling of notFound, kept
		// for callers written against it; to be removed in a later minor.
		"not_found": resp.NotFound,
		"failed":    resp.Failed,
		"errors":    resp.Errors,
	})
}

// handleDeleteCollection deletes all documents in a collection
func (s *Server) handleDeleteCollection(w http.ResponseWriter, r *http.Request) {
	var req DeleteCollectionRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		bad(w, err)
		return
	}
	if req.Collection == "" {
		bad(w, errors.New("missing collection"))
		return
	}

	// Check write permission
	if s.AuthManager != nil {
		if err := s.AuthManager.CheckPermission(r.Context(), req.Collection, PermWrite); err != nil {
			http.Error(w, `{"error":"forbidden"}`, http.StatusForbidden)
			return
		}
	}

	deletedCount, err := s.deleteCollection(req.Collection)
	if err != nil {
		bad(w, err)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(map[string]interface{}{
		"status":       "deleted",
		"collection":   req.Collection,
		"deletedCount": deletedCount,
	}); err != nil {
		slog.Error("encoding delete collection response", "err", err)
	}
}
