// Package data implements bounded immutable-object HTTP transfers.
// Authentication is supplied by the cluster control layer; data checksums use
// XXH3-128 and are not cryptographic authentication of the body.
package data

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
)

const (
	Version                     = 1
	ScopedVersion               = 2
	DefaultMaxObjectBytes int64 = 8 << 20
	DefaultConcurrency          = 16
	TransferHeader              = "X-Compactfs-Transfer"
	DescriptorHeader            = "X-Compactfs-Descriptor"
	NodeHeader                  = "X-Compactfs-Node"
	StorageHeader               = "X-Compactfs-Storage"
	maxMetadataBytes            = 16 << 10
)

var (
	ErrInvalid   = errors.New("invalid data request")
	ErrIntegrity = errors.New("data integrity check failed")
	ErrConflict  = errors.New("immutable object conflict")
	ErrBusy      = errors.New("data service capacity exhausted")
)

type Operation string

const (
	Read      Operation = "read"
	Write     Operation = "write"
	Transform Operation = "data:transform"
	Inventory Operation = "data:inventory"
	Stat      Operation = "data:stat"
	Delete    Operation = "data:delete"
)

// Descriptor identifies an exact encoded representation independently of its
// replica node or upload attempt. RawHash remains the existing content ID.
type Descriptor struct {
	Version     int    `json:"version"`
	NamespaceID string `json:"namespace_id,omitempty"`
	ObjectID    string `json:"object_id"`
	RawHash     string `json:"raw_hash"`
	RawSize     int64  `json:"raw_size"`
	Codec       string `json:"codec"`
	WireVersion int    `json:"wire_version"`
	EncodedHash string `json:"encoded_hash"`
	EncodedSize int64  `json:"encoded_size"`
}

// NewRawDescriptor reconstructs the immutable raw representation identity
// from its content identity. Raw objects are content addressed, so a Data
// node can locate the source for an optional local transform without receiving
// or trusting a second source descriptor from the caller.
func NewRawDescriptor(namespaceID, rawHash string, rawSize int64) (Descriptor, error) {
	if rawSize < 0 || ValidateNamespaceID(namespaceID) != nil {
		return Descriptor{}, ErrInvalid
	}
	version := Version
	if namespaceID != "" {
		version = ScopedVersion
	}
	d := Descriptor{Version: version, NamespaceID: namespaceID, RawHash: rawHash, RawSize: rawSize, Codec: "raw", WireVersion: 1, EncodedHash: rawHash, EncodedSize: rawSize}
	d.ObjectID = d.ID()
	return d, d.Validate(0)
}

func NewDescriptor(rawHash string, rawSize int64, codec string, encoded []byte) (Descriptor, error) {
	return NewScopedDescriptor("", rawHash, rawSize, codec, encoded)
}

// NewScopedDescriptor binds identical encoded bytes to a namespace-specific
// immutable object identity. Empty namespace preserves the original v1 ID.
func NewScopedDescriptor(namespaceID, rawHash string, rawSize int64, codec string, encoded []byte) (Descriptor, error) {
	version := Version
	if namespaceID != "" {
		version = ScopedVersion
	}
	d := Descriptor{Version: version, NamespaceID: namespaceID, RawHash: rawHash, RawSize: rawSize, Codec: codec, WireVersion: 1, EncodedHash: chunk.Hash(encoded), EncodedSize: int64(len(encoded))}
	d.ObjectID = d.ID()
	return d, d.Validate(0)
}

// ID excludes ObjectID itself and all transport/upload identities.
func (d Descriptor) ID() string {
	d.ObjectID = ""
	b, _ := json.Marshal(d)
	return chunk.Hash(b)
}

func (d Descriptor) Validate(max int64) error {
	if (d.Version != Version || d.NamespaceID != "") && (d.Version != ScopedVersion || d.NamespaceID == "") || ValidateNamespaceID(d.NamespaceID) != nil || d.WireVersion != 1 || d.RawSize < 0 || d.EncodedSize < 0 {
		return fmt.Errorf("%w: unsupported version or negative size", ErrInvalid)
	}
	if max > 0 && (d.RawSize > max || d.EncodedSize > max) {
		return fmt.Errorf("%w: object exceeds maximum size", ErrInvalid)
	}
	if chunk.ValidateHash(d.RawHash) != nil || chunk.ValidateHash(d.EncodedHash) != nil || chunk.ValidateHash(d.ObjectID) != nil || d.ID() != d.ObjectID {
		return fmt.Errorf("%w: invalid object identity", ErrInvalid)
	}
	canonical, ok := chunk.CanonicalCodec(d.Codec)
	if !ok || canonical != d.Codec || canonical == chunk.CDCCodec {
		return fmt.Errorf("%w: unsupported stored codec", ErrInvalid)
	}
	if canonical == "raw" && (d.RawHash != d.EncodedHash || d.RawSize != d.EncodedSize) {
		return fmt.Errorf("%w: inconsistent raw representation", ErrInvalid)
	}
	return nil
}

// ValidateNamespaceID accepts an opaque bounded identity, never a filesystem
// path. Empty identifies the legacy default namespace.
func ValidateNamespaceID(id string) error {
	if len(id) > 128 {
		return fmt.Errorf("%w: invalid namespace identity", ErrInvalid)
	}
	for _, ch := range id {
		if !(ch >= 'a' && ch <= 'z' || ch >= 'A' && ch <= 'Z' || ch >= '0' && ch <= '9' || ch == '-' || ch == '_') {
			return fmt.Errorf("%w: invalid namespace identity", ErrInvalid)
		}
	}
	return nil
}

type Transfer struct {
	Descriptor         Descriptor `json:"descriptor"`
	NodeID             string     `json:"node_id"`
	StorageIncarnation string     `json:"storage_incarnation"`
	UploadID           string     `json:"upload_id,omitempty"`
	AttemptID          string     `json:"attempt_id,omitempty"`
}

type Receipt struct {
	Transfer
	DurableAt time.Time `json:"durable_at"`
	Signature string    `json:"signature,omitempty"`
}

type Node struct {
	NodeID    string   `json:"node_id"`
	Endpoints []string `json:"endpoints"`
}

func ObjectKey(d Descriptor) string  { return "clusterdata/v1/objects/" + d.ObjectID }
func descriptorKey(id string) string { return "clusterdata/v1/descriptors/" + id + ".json" }

func encodeHeader(v any) (string, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return "", err
	}
	if len(b) > maxMetadataBytes {
		return "", ErrInvalid
	}
	return base64.RawURLEncoding.EncodeToString(b), nil
}

func decodeHeader(s string, out any) error {
	if len(s) > base64.RawURLEncoding.EncodedLen(maxMetadataBytes) {
		return ErrInvalid
	}
	b, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil || len(b) == 0 {
		return ErrInvalid
	}
	if err := json.Unmarshal(b, out); err != nil {
		return fmt.Errorf("%w: metadata: %v", ErrInvalid, err)
	}
	return nil
}

func SetTransfer(r *http.Request, t Transfer) error {
	v, err := encodeHeader(t)
	if err != nil {
		return err
	}
	r.Header.Set(TransferHeader, v)
	return nil
}

type requestTransferContextKey struct{}

type cachedRequestTransfer struct {
	header   string
	transfer Transfer
	err      error
}

// RequestTransfer parses the transfer header once for a request. The server
// parses it before authorization and the response signer may need the same
// exact value later in that request. Cache only the decoded result together
// with the header string it came from; a changed header always reparses.
func RequestTransfer(r *http.Request) (Transfer, error) {
	header := r.Header.Get(TransferHeader)
	if cached, ok := r.Context().Value(requestTransferContextKey{}).(cachedRequestTransfer); ok && cached.header == header {
		return cached.transfer, cached.err
	}
	var t Transfer
	err := decodeHeader(header, &t)
	*r = *r.WithContext(context.WithValue(r.Context(), requestTransferContextKey{}, cachedRequestTransfer{header, t, err}))
	return t, err
}

func endpointURL(endpoint, objectID string) (string, error) {
	u, err := url.Parse(endpoint)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return "", fmt.Errorf("%w: invalid endpoint", ErrInvalid)
	}
	if err := chunk.ValidateHash(objectID); err != nil {
		return "", ErrInvalid
	}
	u.Path = strings.TrimSuffix(u.Path, "/") + "/v1/data/" + objectID
	u.RawPath = ""
	return u.String(), nil
}
