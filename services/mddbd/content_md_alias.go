package main

import (
	"errors"
	"fmt"

	json "mddb/internal/jsonx"
)

// HTTP write requests historically spell the document body "contentMd"
// (the Go struct tag), while the MCP tools and protobuf API use
// "content_md". Callers mixing the conventions got HTTP 200 with an
// EMPTY document — the unknown key decoded to "" and the write
// succeeded (MEM-1904). Both spellings are now accepted on the HTTP
// write surface, and a payload carrying NEITHER is rejected so a wrong
// key can never silently store nothing.

// contentMDPair extracts the document body from a raw JSON object,
// accepting "contentMd" (canonical) or "content_md" (alias). It reports
// whether either key was present at all; a present-but-empty or null
// value still counts as present (explicit empties remain allowed).
func contentMDPair(raw map[string]json.RawMessage) (value string, present bool, err error) {
	if v, ok := raw["contentMd"]; ok {
		if err := json.Unmarshal(v, &value); err != nil {
			return "", true, fmt.Errorf("contentMd: %w", err)
		}
		return value, true, nil
	}
	if v, ok := raw["content_md"]; ok {
		if err := json.Unmarshal(v, &value); err != nil {
			return "", true, fmt.Errorf("content_md: %w", err)
		}
		return value, true, nil
	}
	return "", false, nil
}

// decodeWithContentAlias unmarshals data into req (a struct carrying a
// ContentMD `json:"contentMd"` field), mapping a lone "content_md" key
// onto it and rejecting payloads with no recognized content field.
func decodeWithContentAlias(data []byte, req any, setContent func(string)) error {
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	content, present, err := contentMDPair(raw)
	if err != nil {
		return err
	}
	if !present {
		return errors.New(`missing content field — send "contentMd" or "content_md"`)
	}
	if err := json.Unmarshal(data, req); err != nil {
		return err
	}
	setContent(content)
	return nil
}

// UnmarshalJSON accepts "content_md" as an alias for "contentMd" and
// rejects bodies that carry no recognized content field.
func (r *AddRequest) UnmarshalJSON(data []byte) error {
	type alias AddRequest
	return decodeWithContentAlias(data, (*alias)(r), func(c string) { r.ContentMD = c })
}

// UnmarshalJSON accepts "content_md" as an alias for "contentMd" and
// rejects batch members that carry no recognized content field — one
// bad document fails the decode (HTTP 400) rather than silently
// storing an empty doc mid-batch.
func (d *AddBatchDocument) UnmarshalJSON(data []byte) error {
	type alias AddBatchDocument
	return decodeWithContentAlias(data, (*alias)(d), func(c string) { d.ContentMD = c })
}

// UnmarshalJSON accepts "content_md" as an alias for "contentMd" and
// rejects ingest documents that carry no recognized content field.
func (d *IngestDocumentHTTP) UnmarshalJSON(data []byte) error {
	type alias IngestDocumentHTTP
	return decodeWithContentAlias(data, (*alias)(d), func(c string) { d.ContentMD = c })
}
