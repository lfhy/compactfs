// Package cluster schedules bounded chunk compression over HTTP, independently
// of storage. Authorization and discovery belong to the caller's control plane.
package cluster

import (
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"

	"github.com/zeebo/xxh3"
)

const (
	Version                    = 1
	EncodeOperation            = "compute:encode"
	EncodePath                 = "/v1/compute/encode"
	JobHeader                  = "X-Compactfs-Compute-Job"
	ResultHeader               = "X-Compactfs-Compute-Result"
	JobProofHeader             = "X-Cpfs-Compute-Job-Proof"
	ResultProofHeader          = "X-Cpfs-Compute-Result-Proof"
	DefaultMaxChunkBytes int64 = 64 << 20
	metadataLimit              = 16 << 10
)

var (
	ErrInvalid   = errors.New("invalid compression request")
	ErrIntegrity = errors.New("compression integrity check failed")
	ErrBusy      = errors.New("compression queue is full")
)

type Job struct {
	NamespaceID        string `json:"namespace_id,omitempty"`
	Version            int    `json:"version"`
	Operation          string `json:"operation"`
	NodeID             string `json:"node_id"`
	StorageIncarnation string `json:"storage_incarnation"`
	RequestID          string `json:"request_id"`
	Algorithm          string `json:"algorithm"`
	RawHash            string `json:"raw_hash"`
	RawSize            int64  `json:"raw_size"`
}
type Result struct {
	Version     int    `json:"version"`
	Job         Job    `json:"job"`
	Codec       string `json:"codec"`
	EncodedHash string `json:"encoded_hash"`
	EncodedSize int64  `json:"encoded_size"`
}

func (j Job) Validate(max int64) error {
	version := Version
	if j.NamespaceID != "" {
		version = 2
	}
	if !validNamespaceID(j.NamespaceID) || j.Version != version || j.Operation != EncodeOperation || j.NodeID == "" || len(j.NodeID) > 128 || j.StorageIncarnation == "" || len(j.StorageIncarnation) > 256 || j.RequestID == "" || len(j.RequestID) > 128 || j.RawSize < 0 || j.RawSize > max || !validHash(j.RawHash) {
		return ErrInvalid
	}
	if name, ok := wireName(j.Algorithm); !ok || name != j.Algorithm {
		return ErrInvalid
	}
	return nil
}

func validNamespaceID(id string) bool {
	if len(id) > 128 {
		return false
	}
	for _, c := range id {
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-' || c == '_') {
			return false
		}
	}
	return true
}
func (r Result) Validate(max int64) error {
	if r.Version != Version || r.Job.Validate(max) != nil || !validHash(r.EncodedHash) || r.EncodedSize < 0 || r.EncodedSize > r.Job.RawSize || (r.Codec != r.Job.Algorithm && r.Codec != "raw") {
		return ErrIntegrity
	}
	if r.Codec == "raw" && (r.EncodedSize != r.Job.RawSize || r.EncodedHash != r.Job.RawHash) {
		return ErrIntegrity
	}
	if r.Codec != "raw" && r.EncodedSize >= r.Job.RawSize {
		return ErrIntegrity
	}
	return nil
}
func wireName(name string) (string, bool) {
	name = strings.TrimPrefix(strings.ToLower(strings.TrimSpace(name)), "fpga-")
	switch name {
	case "raw", "gzip", "lz4", "zstd", "minlz":
		return name, true
	}
	return "", false
}
func Hash(data []byte) string { v := xxh3.Hash128(data).Bytes(); return hex.EncodeToString(v[:]) }
func validHash(s string) bool {
	if len(s) != 32 {
		return false
	}
	for _, c := range s {
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') {
			return false
		}
	}
	return true
}
func setHeader(h http.Header, key string, v any) error {
	b, err := json.Marshal(v)
	if err != nil {
		return err
	}
	if len(b) > metadataLimit {
		return ErrInvalid
	}
	h.Set(key, base64.RawURLEncoding.EncodeToString(b))
	return nil
}
func readHeader(h http.Header, key string, v any) error {
	s := h.Get(key)
	if len(s) == 0 || len(s) > base64.RawURLEncoding.EncodedLen(metadataLimit) {
		return ErrInvalid
	}
	b, err := base64.RawURLEncoding.DecodeString(s)
	if err != nil {
		return ErrInvalid
	}
	if err = json.Unmarshal(b, v); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	return nil
}
func SetJob(r *http.Request, j Job) error { return setHeader(r.Header, JobHeader, j) }
func RequestJob(r *http.Request) (Job, error) {
	var j Job
	err := readHeader(r.Header, JobHeader, &j)
	return j, err
}
func ResponseResult(r *http.Response) (Result, error) {
	var result Result
	err := readHeader(r.Header, ResultHeader, &result)
	return result, err
}

// JobProof is the bounded, domain-separated description the authorization
// layer authenticates in addition to its exact STS object scope.
func JobProof(j Job) []byte {
	b, _ := json.Marshal(struct {
		Purpose string `json:"purpose"`
		Job     Job    `json:"job"`
	}{"compactfs-compute-job-v1", j})
	return b
}

// ResultProof binds a response to the initiating request, the complete result
// description, and transport semantics without MACing bulk bytes.
func ResultProof(requestID string, result Result, h http.Header, status int) []byte {
	b, _ := json.Marshal(struct {
		Purpose   string `json:"purpose"`
		RequestID string `json:"request_id"`
		Result    Result `json:"result"`
		Status    int    `json:"status"`
		Length    string `json:"content_length"`
		Encoding  string `json:"content_encoding"`
	}{"compactfs-compute-result-v1", requestID, result, status, h.Get("Content-Length"), h.Get("Content-Encoding")})
	return b
}
func endpointURL(endpoint string) (string, error) {
	u, err := url.Parse(endpoint)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return "", ErrInvalid
	}
	u.Path = strings.TrimSuffix(u.Path, "/") + EncodePath
	u.RawPath = ""
	return u.String(), nil
}
