package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/cluster"
	clusterauth "github.com/lfhy/compactfs/fs/cluster/auth"
	"github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/utils"
)

const migrationSourceCaptureJSONMaxBytes = 48 << 20
const migrationSourceCaptureImageMaxBytes = 32 << 20

// Source capture returns the sensitive original CPFSAIM1 image. It is always
// published to a new 0600 file; stdout contains only this nonsecret summary.
// The 32 MiB image/output bound does not cap participant capture memory.
type migrationSourceCaptureSummary struct {
	Version              uint32                    `json:"version"`
	AuthorityService     string                    `json:"authority_service"`
	SourceFenceID        string                    `json:"source_fence_id"`
	AuthorityMigrationID string                    `json:"authority_migration_id"`
	SourceDigest         string                    `json:"source_digest"`
	Destination          authority.MigrationEngine `json:"destination"`
	SourceImageSHA256    string                    `json:"source_image_sha256"`
	SourceImageBytes     int                       `json:"source_image_bytes"`
	SHA256               string                    `json:"sha256"`
}

func readMigrationSourceCaptureRequest(ctx context.Context, path, service string) (authority.MigrationSourceCaptureRequest, json.RawMessage, error) {
	var request authority.MigrationSourceCaptureRequest
	if err := ctx.Err(); err != nil {
		return request, nil, err
	}
	path = conf.ExpandUser(path)
	if err := rejectServerPathSymlinks(path); err != nil {
		return request, nil, err
	}
	raw, err := readServerBoundedRegularFile(path, migrationFenceRequestMaxBytes, "source capture request must be a bounded regular non-symlink file")
	if err != nil {
		return request, nil, err
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return request, nil, errors.New("source capture request must contain one JSON object")
	}
	if err := rejectDuplicateMigrationJSONKeys(trimmed); err != nil {
		return request, nil, err
	}
	decoder := json.NewDecoder(bytes.NewReader(trimmed))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&request); err != nil {
		return request, nil, fmt.Errorf("decode source capture request: %w", err)
	}
	if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
		return request, nil, errors.New("source capture request must contain exactly one JSON object")
	}
	request, err = authority.DecodeMigrationSourceCaptureRequest(trimmed)
	if err != nil {
		return request, nil, err
	}
	if request.AuthorityService != service {
		return request, nil, errors.New("source capture request Authority service differs from --service")
	}
	if request.MaxImageBytes <= 0 || request.MaxImageBytes > migrationSourceCaptureImageMaxBytes {
		return request, nil, errors.New("source capture request exceeds the image byte bound")
	}
	if err := ctx.Err(); err != nil {
		return request, nil, err
	}
	encoded, err := authority.MarshalMigrationSourceCaptureRequest(request)
	return request, json.RawMessage(encoded), err
}

// Reject existing output before opening credentials or dialing. Recapture can
// observe a later source cut; the operator must choose a new explicit path.
func validateMigrationSourceCaptureEvidencePath(ctx context.Context, path string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	path = conf.ExpandUser(path)
	if path == "" {
		return errors.New("source capture requires an evidence path")
	}
	if err := rejectServerPathSymlinks(path); err != nil {
		return err
	}
	if _, err := os.Lstat(path); err == nil {
		return errors.New("source capture evidence path already exists")
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	parent, err := os.Stat(filepath.Dir(path))
	if err != nil {
		return err
	}
	if !parent.IsDir() {
		return errors.New("source capture evidence parent must be a directory")
	}
	return ctx.Err()
}

func (c *migrationFenceCommand) runSourceCapture(ctx context.Context, output io.Writer) error {
	if c.captureRequestFile == "" || c.evidenceFile == "" {
		return errors.New("migration-fence capture-source requires --request-file and --evidence-file")
	}
	if c.fenceFile != "" || c.sourceImageFile != "" || c.leaderEvidenceFile != "" || c.migrationID != "" {
		return errors.New("capture-source does not accept fence, image, leader evidence or clear inputs")
	}
	expected, request, err := readMigrationSourceCaptureRequest(ctx, c.captureRequestFile, c.service)
	if err != nil {
		return err
	}
	if err := validateMigrationSourceCaptureEvidencePath(ctx, c.evidenceFile); err != nil {
		return err
	}
	cfg, err := cluster.LoadConfig(conf.ExpandUser(c.config))
	if err != nil {
		return err
	}
	if cfg.Role != "admin" {
		return errors.New("migration source capture requires admin credentials")
	}
	endpoint := c.server
	rpcConfig := cfg.RPCConfig()
	rpcConfig.MaxMessageBytes = 64 << 20
	if c.service == "auth" {
		if endpoint == "" {
			endpoint = c.gatewayOptions.Gateway
		}
		if endpoint == "" {
			return errors.New("auth source capture requires --server or --gw")
		}
		endpoint, err = clusterruntime.AuthControlEndpoint(endpoint)
		rpcConfig.NodeID = clusterauth.NodeID
	} else {
		if endpoint == "" {
			endpoint = cfg.MetaServer
		}
		endpoint, err = clusterruntime.ControlEndpoint(endpoint)
	}
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	rpc, err := cluster.DialRPC(ctx, endpoint, rpcConfig)
	if err != nil {
		return err
	}
	defer rpc.Close()
	var raw json.RawMessage
	if err := rpc.Call(ctx, authority.MethodMigrationCaptureSource, request, &raw); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(raw) == 0 || len(raw) > migrationSourceCaptureJSONMaxBytes {
		return errors.New("source capture response exceeds JSON byte bound")
	}
	capture, err := authority.DecodeMigrationSourceCapture(raw)
	if err != nil {
		return errors.New("invalid migration source capture response")
	}
	if err := validateMigrationSourceCaptureResponse(expected, capture); err != nil {
		return err
	}
	encoded, err := authority.MarshalMigrationSourceCapture(capture)
	if err != nil {
		return errors.New("encode migration source capture evidence")
	}
	if err := writeMigrationSourceCaptureEvidence(ctx, c.evidenceFile, encoded); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	summary := migrationSourceCaptureSummary{Version: capture.Version, AuthorityService: capture.AuthorityService, SourceFenceID: capture.SourceFenceID,
		AuthorityMigrationID: capture.Authority.MigrationID, SourceDigest: capture.Authority.SourceDigest, Destination: capture.Authority.Destination,
		SourceImageSHA256: capture.SourceImageSHA256, SourceImageBytes: len(capture.SourceImage), SHA256: capture.SHA256}
	line, err := json.Marshal(summary)
	if err != nil {
		return err
	}
	line = append(line, '\n')
	n, err := output.Write(line)
	if err != nil {
		return err
	}
	if n != len(line) {
		return io.ErrShortWrite
	}
	return nil
}

func validateMigrationSourceCaptureResponse(expected authority.MigrationSourceCaptureRequest, capture authority.MigrationSourceCapture) error {
	if capture.Version != expected.Version || capture.AuthorityService != expected.AuthorityService || capture.SourceFenceID != expected.SourceFenceID ||
		capture.Authority.Destination != expected.Destination || capture.Authority.CreatedAt != expected.CreatedAt || capture.Membership.CreatedAt != expected.CreatedAt ||
		capture.MaxImageBytes != expected.MaxImageBytes || len(capture.SourceImage) == 0 || int64(len(capture.SourceImage)) > expected.MaxImageBytes || len(capture.SourceImage) > migrationSourceCaptureImageMaxBytes ||
		capture.SourceImageSHA256 != authority.AuthoritySnapshotImageSHA256(capture.SourceImage) {
		return errors.New("migration source capture response differs from the original request")
	}
	return nil
}

func writeMigrationSourceCaptureEvidence(ctx context.Context, path string, encoded []byte) error {
	return publishMigrationSourceCaptureEvidence(ctx, path, encoded, utils.SyncDir)
}

// Only the owned temporary name is removed. Once hard-link publication has
// succeeded, every later error retains the sensitive file at its final path.
func publishMigrationSourceCaptureEvidence(ctx context.Context, path string, encoded []byte, syncDirectory func(string) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(encoded) == 0 || len(encoded) > migrationSourceCaptureJSONMaxBytes {
		return errors.New("source capture evidence exceeds JSON byte bound")
	}
	if err := validateMigrationSourceCaptureEvidencePath(ctx, path); err != nil {
		return err
	}
	path = conf.ExpandUser(path)
	tmp, err := os.CreateTemp(filepath.Dir(path), ".compactfs-source-capture-*")
	if err != nil {
		return err
	}
	tempPath := tmp.Name()
	defer os.Remove(tempPath)
	if err := tmp.Chmod(0600); err != nil {
		_ = tmp.Close()
		return err
	}
	n, writeErr := tmp.Write(encoded)
	if writeErr == nil && n != len(encoded) {
		writeErr = io.ErrShortWrite
	}
	syncErr, closeErr := tmp.Sync(), tmp.Close()
	if err := errors.Join(writeErr, syncErr, closeErr); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := os.Link(tempPath, path); err != nil {
		return err
	}
	removeErr := os.Remove(tempPath)
	return errors.Join(removeErr, syncDirectory(filepath.Dir(path)), ctx.Err())
}
