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

	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/utils"
)

// Metadata and original image have separate local inputs. No filesystem path
// is sent to the product, and an inline source image cannot be combined with a
// different local image. Shared validation runs after the bounded local read.
func readProductInitializationCaptureRequest(ctx context.Context, metadataPath, imagePath, service string) (json.RawMessage, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	metadataPath = conf.ExpandUser(metadataPath)
	if err := rejectServerPathSymlinks(metadataPath); err != nil {
		return nil, err
	}
	raw, err := readServerBoundedRegularFile(metadataPath, migrationFenceRequestMaxBytes, "capture metadata must be a bounded regular non-symlink file")
	if err != nil {
		return nil, err
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil, errors.New("capture metadata must contain one JSON object")
	}
	if err := rejectDuplicateMigrationJSONKeys(trimmed); err != nil {
		return nil, err
	}
	var request authority.ProductInitializationCaptureRequest
	decoder := json.NewDecoder(bytes.NewReader(trimmed))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&request); err != nil {
		return nil, fmt.Errorf("decode capture metadata: %w", err)
	}
	if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
		return nil, errors.New("capture metadata must contain exactly one JSON object")
	}
	if request.AuthorityService != service {
		return nil, errors.New("capture metadata Authority service differs from --service")
	}
	if len(request.SourceImage) != 0 {
		return nil, errors.New("capture metadata source_image must be empty; supply only --image-file")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	imagePath = conf.ExpandUser(imagePath)
	if err := rejectServerPathSymlinks(imagePath); err != nil {
		return nil, err
	}
	request.SourceImage, err = readServerBoundedRegularFile(imagePath, authority.MaxProductInitializationSourceImageBytes, "original capture image must be a bounded regular non-symlink file")
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	encoded, err := authority.MarshalProductInitializationCaptureRequest(request)
	if err != nil {
		return nil, err
	}
	return json.RawMessage(encoded), nil
}

func (c *migrationFenceCommand) runCaptureInitialization(ctx context.Context, rpc *cluster.RPCClient, request json.RawMessage, output io.Writer) error {
	var raw json.RawMessage
	method := authority.MethodMigrationCaptureInit
	if c.action == "capture-init-effects" {
		method = authority.MethodMigrationCaptureInitEffects
	} else if c.action == "capture-init-transition" {
		method = authority.MethodMigrationCaptureInitTransition
	}
	if err := rpc.Call(ctx, method, request, &raw); err != nil {
		// A rejected or unknown effects method must never fall back to the
		// broader historical capture and label its result as classified.
		return err
	}
	var capture authority.ProductInitializationCapture
	var encoded []byte
	if c.action == "capture-init-transition" {
		transition, err := authority.DecodeProductInitializationTransitionCapture(raw)
		if err != nil {
			return fmt.Errorf("validate product initialization transition response: %w", err)
		}
		capture = transition.Product.Capture
		encoded, err = json.Marshal(transition)
		if err != nil {
			return err
		}
	} else if c.action == "capture-init-effects" {
		effects, err := authority.DecodeProductInitializationEffectsCapture(raw)
		if err != nil {
			return fmt.Errorf("validate product initialization effects response: %w", err)
		}
		capture = effects.Capture
		encoded, err = json.Marshal(effects)
		if err != nil {
			return err
		}
	} else {
		var err error
		capture, err = authority.DecodeProductInitializationCapture(raw)
		if err != nil {
			return fmt.Errorf("validate product initialization capture response: %w", err)
		}
		encoded, err = json.Marshal(capture)
		if err != nil {
			return err
		}
	}
	if capture.AuthorityService != c.service {
		return errors.New("capture response Authority service differs from --service")
	}
	// The strict typed DTO contains only hashes/cuts, never the input CPFSAIM1
	// or native Auth records. Reject an unbound response before publishing it.
	expected, err := authority.DecodeProductInitializationCaptureRequest(request)
	if err != nil {
		return err
	}
	if capture.Binding.RolloutMigrationID != expected.RolloutMigrationID || capture.Binding.TargetDigest != expected.TargetDigest ||
		capture.Binding.ReceiptSHA256 != expected.ReceiptSHA256 || capture.Binding.ActivationHoldSHA256 != expected.ActivationHoldSHA256 ||
		capture.Durable.Native.SourceImageSHA256 != expected.SourceImageSHA256 {
		return errors.New("product initialization capture response does not match requested source/target chain")
	}
	if len(encoded) > authority.MaxProductInitializationCaptureJSONBytes {
		return errors.New("product initialization capture output exceeds byte bound")
	}
	if c.evidenceFile != "" {
		if err := writeProductInitializationCaptureEvidence(ctx, c.evidenceFile, encoded); err != nil {
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	n, err := output.Write(encoded)
	if err != nil {
		return err
	}
	if n != len(encoded) {
		return io.ErrShortWrite
	}
	return nil
}

// Publish a newly captured historical observation at a new path only. The
// temporary file remains owned here until the atomic hard-link publication;
// cancellation after publication must still finish directory Sync and cannot
// remove or overwrite an already published observation.
func writeProductInitializationCaptureEvidence(ctx context.Context, path string, encoded []byte) error {
	return publishProductInitializationCaptureEvidence(ctx, path, encoded, utils.SyncDir)
}

// syncDirectory is the final persistence edge; publication must stay retained
// on its failure. The production caller always supplies utils.SyncDir.
func publishProductInitializationCaptureEvidence(ctx context.Context, path string, encoded []byte, syncDirectory func(string) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	path = conf.ExpandUser(path)
	if path == "" || len(encoded) == 0 || len(encoded) > authority.MaxProductInitializationCaptureJSONBytes {
		return errors.New("invalid product initialization evidence path or byte bound")
	}
	if err := rejectServerPathSymlinks(path); err != nil {
		return err
	}
	if _, err := os.Lstat(path); err == nil {
		return errors.New("product initialization evidence path already exists")
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".compactfs-product-initialization-*")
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
	// Remove only our temporary name before the final directory persistence edge.
	// The published hard link remains owned by the operator on every later error.
	removeErr := os.Remove(tempPath)
	return errors.Join(removeErr, syncDirectory(filepath.Dir(path)), ctx.Err())
}
