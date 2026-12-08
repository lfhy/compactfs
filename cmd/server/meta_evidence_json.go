package server

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
)

// canonicalJSONObject returns the Authority-required canonical JSON object
// form: decoded with json.Number, one object and no trailing data, then
// re-marshaled so object keys have deterministic lexical ordering. Go struct
// field order is not canonical and must never be used as owner evidence.
func canonicalJSONObject(raw []byte) (json.RawMessage, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) || trimmed[0] != '{' {
		return nil, errors.New("owner evidence must be a nonempty JSON object")
	}
	decoder := json.NewDecoder(bytes.NewReader(trimmed))
	decoder.UseNumber()
	var value map[string]any
	if err := decoder.Decode(&value); err != nil {
		return nil, fmt.Errorf("decode owner evidence: %w", err)
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return nil, errors.New("owner evidence has trailing data")
	}
	canonical, err := json.Marshal(value)
	if err != nil {
		return nil, fmt.Errorf("canonicalize owner evidence: %w", err)
	}
	return canonical, nil
}
