package main

import (
	"fmt"

	json "mddb/internal/jsonx"
)

// MEM-1904: the HTTP write surface spells the document body "contentMd" (the
// Go struct tags) while the MCP tools and protobuf API spell it "content_md".
// A caller mixing conventions got HTTP 200 with an EMPTY document — the
// unknown key decoded to "" and the write succeeded. These helpers accept
// both spellings (canonical "contentMd" wins when both are sent) and give
// callers a 400 naming the expected fields when neither is present, so a
// wrong key can never silently store nothing again.

// contentFieldRaw returns the raw JSON of the document body field under
// either spelling. The canonical "contentMd" wins when a payload sends both.
func contentFieldRaw(raw map[string]json.RawMessage) (json.RawMessage, bool) {
	if v, ok := raw["contentMd"]; ok {
		return v, true
	}
	v, ok := raw["content_md"]
	return v, ok
}

// decodeContentAlias fills dst with the document body, accepting "contentMd"
// or "content_md". It reports whether either field was present; when absent
// dst is left untouched.
func decodeContentAlias(raw map[string]json.RawMessage, dst *string) bool {
	v, ok := contentFieldRaw(raw)
	if !ok {
		return false
	}
	_ = json.Unmarshal(v, dst)
	return true
}

// missingContentErr is the 400 for a write naming no content field at all.
func missingContentErr(what string) error {
	return fmt.Errorf("missing content field: send \"contentMd\" or \"content_md\" (%s)", what)
}

// decodeJSONMap decodes body into a raw field map for presence checks. The
// callers decode the typed request from the same bytes first, so a body that
// is not a JSON object has already been rejected.
func decodeJSONMap(body []byte) (map[string]json.RawMessage, error) {
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(body, &raw); err != nil {
		return nil, err
	}
	return raw, nil
}
