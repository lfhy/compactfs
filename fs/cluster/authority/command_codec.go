package authority

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
)

const (
	// CommandFormat identifies the engine-neutral Authority command envelope.
	// It is deliberately distinct from every Raft and snapshot format.
	CommandFormat = "compactfs-authority-command"
	// CommandVersion is the only command envelope version accepted by this build.
	CommandVersion uint32 = 1
	// MaxCommandPayloadBytes is the largest Authority entry payload permitted by
	// Config. A codec caller must still pass its configured, possibly lower limit.
	MaxCommandPayloadBytes = 64 << 20
)

var (
	// ErrCommandEncoding marks a malformed, ambiguous, or trailing-data command.
	ErrCommandEncoding = errors.New("invalid authority command encoding")
	// ErrCommandFormat marks a command envelope with an unknown format string.
	ErrCommandFormat = errors.New("unsupported authority command format")
	// ErrCommandVersion marks a command envelope with an unknown version.
	ErrCommandVersion = errors.New("unsupported authority command version")
	// ErrCommandTooLarge marks a decoded command payload over the caller's limit.
	ErrCommandTooLarge = errors.New("authority command payload exceeds limit")
)

// CommandEnvelope is the deterministic JSON representation of one Authority
// command. It carries the same Entry used by the application journal, so the
// Entry hash and native-apply semantics do not depend on a consensus engine.
type CommandEnvelope struct {
	Format  string `json:"format"`
	Version uint32 `json:"version"`
	Entry   Entry  `json:"entry"`
}

// EncodeCommand returns the canonical versioned command encoding. Field order,
// escaping, base64 payload encoding, and omitted Entry.Decision are fixed by
// CommandEnvelope and Entry's JSON tags.
func EncodeCommand(entry Entry) ([]byte, error) {
	return json.Marshal(CommandEnvelope{
		Format:  CommandFormat,
		Version: CommandVersion,
		Entry:   entry,
	})
}

// encodeLegacyCommand preserves the pre-codec weighted-Raft payload bytes.
// Weighted writers continue to use this function; only readers accept both
// forms until a deliberate wire migration.
func encodeLegacyCommand(entry Entry) ([]byte, error) {
	return json.Marshal(entry)
}

// DecodeCommand accepts the versioned envelope or the exact legacy raw Entry
// form used by existing weighted journals. maxPayload must be positive and no
// greater than MaxCommandPayloadBytes. The returned Entry still requires the
// caller's usual journal, hash, identity, and watermark validation.
func DecodeCommand(data []byte, maxPayload int) (Entry, error) {
	if maxPayload < 1 || maxPayload > MaxCommandPayloadBytes {
		return Entry{}, fmt.Errorf("%w: invalid payload limit %d", ErrCommandEncoding, maxPayload)
	}
	entry, err := decodeCommandEntry(data)
	if err != nil {
		return Entry{}, err
	}
	if len(entry.Payload) > maxPayload {
		return Entry{}, fmt.Errorf("%w: %d > %d", ErrCommandTooLarge, len(entry.Payload), maxPayload)
	}
	return entry, nil
}

func decodeCommandEntry(data []byte) (Entry, error) {
	fields, err := inspectCommandJSONObject(data)
	if err != nil {
		return Entry{}, err
	}
	envelope := false
	for _, key := range [...]string{"format", "version", "entry"} {
		_, present := fields[key]
		envelope = envelope || present
	}
	if envelope {
		return decodeCommandEnvelope(data, fields)
	}
	return decodeInspectedLegacyCommandEntry(data, fields)
}

func decodeCommandEnvelope(data []byte, fields map[string]struct{}) (Entry, error) {
	const envelopeFields = 3
	for _, key := range [...]string{"format", "version", "entry"} {
		if _, ok := fields[key]; !ok {
			return Entry{}, fmt.Errorf("%w: envelope is missing %q", ErrCommandEncoding, key)
		}
	}
	if len(fields) != envelopeFields {
		return Entry{}, fmt.Errorf("%w: envelope contains unknown fields", ErrCommandEncoding)
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		return Entry{}, fmt.Errorf("%w: decode envelope: %v", ErrCommandEncoding, err)
	}
	var format string
	if err := json.Unmarshal(raw["format"], &format); err != nil {
		return Entry{}, fmt.Errorf("%w: decode format: %v", ErrCommandEncoding, err)
	}
	if format != CommandFormat {
		return Entry{}, fmt.Errorf("%w: %q", ErrCommandFormat, format)
	}
	var version uint32
	if err := json.Unmarshal(raw["version"], &version); err != nil {
		return Entry{}, fmt.Errorf("%w: decode version: %v", ErrCommandEncoding, err)
	}
	if version != CommandVersion {
		return Entry{}, fmt.Errorf("%w: %d", ErrCommandVersion, version)
	}
	entry, err := decodeLegacyCommandEntry(raw["entry"])
	if err != nil {
		return Entry{}, err
	}
	return entry, nil
}

func decodeLegacyCommandEntry(data []byte) (Entry, error) {
	fields, err := inspectCommandJSONObject(data)
	if err != nil {
		return Entry{}, err
	}
	return decodeInspectedLegacyCommandEntry(data, fields)
}

// decodeInspectedLegacyCommandEntry only accepts fields from a successful
// inspectCommandJSONObject of the same data. Keep the inspection in the
// standalone legacy decoder, whose callers have not classified the command.
func decodeInspectedLegacyCommandEntry(data []byte, fields map[string]struct{}) (Entry, error) {
	for key := range fields {
		if !isEntryJSONField(key) {
			return Entry{}, fmt.Errorf("%w: unknown entry field %q", ErrCommandEncoding, key)
		}
	}
	var entry Entry
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&entry); err != nil {
		return Entry{}, fmt.Errorf("%w: decode entry: %v", ErrCommandEncoding, err)
	}
	return entry, nil
}

func isEntryJSONField(key string) bool {
	switch key {
	case "sequence", "epoch", "incarnation", "domain", "payload", "previous", "hash", "decision":
		return true
	default:
		return false
	}
}

// inspectCommandJSONObject verifies exactly one top-level object, rejects
// duplicate keys at every object depth, and rejects trailing JSON or garbage.
// encoding/json otherwise accepts duplicate fields and the former decoder
// accepted trailing values, both of which make the intended command ambiguous.
func inspectCommandJSONObject(data []byte) (map[string]struct{}, error) {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	token, err := decoder.Token()
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrCommandEncoding, err)
	}
	delim, ok := token.(json.Delim)
	if !ok || delim != '{' {
		return nil, fmt.Errorf("%w: command must be a JSON object", ErrCommandEncoding)
	}
	fields := make(map[string]struct{})
	if err := inspectJSONObjectBody(decoder, fields); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrCommandEncoding, err)
	}
	token, err = decoder.Token()
	switch {
	case errors.Is(err, io.EOF):
		return fields, nil
	case err != nil:
		return nil, fmt.Errorf("%w: trailing data: %v", ErrCommandEncoding, err)
	default:
		return nil, fmt.Errorf("%w: trailing JSON value %v", ErrCommandEncoding, token)
	}
}

func inspectJSONObjectBody(decoder *json.Decoder, rootKeys map[string]struct{}) error {
	seen := make(map[string]struct{})
	for decoder.More() {
		token, err := decoder.Token()
		if err != nil {
			return err
		}
		key, ok := token.(string)
		if !ok {
			return errors.New("JSON object key is not a string")
		}
		if _, duplicate := seen[key]; duplicate {
			return fmt.Errorf("duplicate JSON field %q", key)
		}
		seen[key] = struct{}{}
		if rootKeys != nil {
			rootKeys[key] = struct{}{}
		}
		if err := inspectJSONValue(decoder); err != nil {
			return err
		}
	}
	token, err := decoder.Token()
	if err != nil {
		return err
	}
	if delim, ok := token.(json.Delim); !ok || delim != '}' {
		return errors.New("unterminated JSON object")
	}
	return nil
}

func inspectJSONValue(decoder *json.Decoder) error {
	token, err := decoder.Token()
	if err != nil {
		return err
	}
	delim, ok := token.(json.Delim)
	if !ok {
		return nil
	}
	switch delim {
	case '{':
		return inspectJSONObjectBody(decoder, nil)
	case '[':
		for decoder.More() {
			if err := inspectJSONValue(decoder); err != nil {
				return err
			}
		}
		token, err := decoder.Token()
		if err != nil {
			return err
		}
		if end, ok := token.(json.Delim); !ok || end != ']' {
			return errors.New("unterminated JSON array")
		}
		return nil
	default:
		return fmt.Errorf("unexpected JSON delimiter %q", delim)
	}
}
