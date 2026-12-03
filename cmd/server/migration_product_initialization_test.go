package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/utils/raftstore"
)

func TestMigrationCaptureCLIRequiresExplicitLocalInputs(t *testing.T) {
	root := t.TempDir()
	for _, action := range []string{"capture-init", "capture-init-effects"} {
		for _, service := range []string{"meta", "auth"} {
			var command Command
			args := []string{"migration-fence", action, "--config=", "--cluster-config", filepath.Join(root, "admin.json"), "--service", service, "--server", "http://127.0.0.1:1", "--request-file", filepath.Join(root, "request.json"), "--image-file", filepath.Join(root, "source.bin"), "--evidence-file", filepath.Join(root, "capture.json")}
			if err := command.Init(args...); err != nil {
				t.Fatal(err)
			}
			if command.migrationFence == nil || command.migrationFence.action != action || command.migrationFence.service != service {
				t.Fatalf("missing capture CLI: %+v", command.migrationFence)
			}
		}
	}
	for _, args := range [][]string{nil, {"--request-file", "metadata.json"}, {"--image-file", "source.bin"}} {
		var c migrationFenceCommand
		base := []string{"capture-init", "--config=", "--cluster-config", "admin.json", "--server", "http://127.0.0.1:1"}
		if err := c.Init(append(base, args...)...); err == nil {
			t.Fatal("capture missing local input accepted")
		}
	}
}

func TestMigrationCaptureMetadataRefusesAmbiguityBeforeDial(t *testing.T) {
	root := t.TempDir()
	metadata := filepath.Join(root, "request.json")
	missing := filepath.Join(root, "not-opened-source.bin")
	for name, raw := range map[string]string{
		"unknown":       `{"version":1,"authority_service":"meta","unexpected":true}`,
		"duplicate":     `{"version":1,"version":1,"authority_service":"meta"}`,
		"trailing":      `{"version":1,"authority_service":"meta"} {}`,
		"null":          `null`,
		"wrong-service": `{"version":1,"authority_service":"auth"}`,
		"inline-source": `{"version":1,"authority_service":"meta","source_image":"c2VjcmV0"}`,
	} {
		t.Run(name, func(t *testing.T) {
			if err := os.WriteFile(metadata, []byte(raw), 0600); err != nil {
				t.Fatal(err)
			}
			_, err := readProductInitializationCaptureRequest(t.Context(), metadata, missing, "meta")
			if err == nil || errors.Is(err, os.ErrNotExist) {
				t.Fatalf("metadata not rejected before image read: %v", err)
			}
		})
	}
	// A canceled call must not even create/open inputs or outputs.
	call, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := readProductInitializationCaptureRequest(call, missing, missing, "meta"); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled request: %v", err)
	}
}

func TestMigrationCaptureEvidenceNoReplaceCancellationAndSyncFailure(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "capture.json")
	// The capture writer has its own48MiB contract; the legacy fence1MiB bound
	// must not reject a legitimate larger sanitized capture DTO.
	raw := append([]byte(`{"proof":"`), bytes.Repeat([]byte("x"), (1<<20)+1)...)
	raw = append(raw, []byte(`"}`)...)
	if err := writeProductInitializationCaptureEvidence(t.Context(), path, raw); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil || info.Mode().Perm() != 0600 {
		t.Fatalf("evidence permissions: %v %v", info, err)
	}
	if err := writeProductInitializationCaptureEvidence(t.Context(), path, []byte("replacement")); err == nil {
		t.Fatal("replaced existing evidence")
	}
	got, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(got, raw) {
		t.Fatal("existing evidence changed")
	}
	canceled, stop := context.WithCancel(t.Context())
	stop()
	cancelPath := filepath.Join(root, "cancel.json")
	if err := writeProductInitializationCaptureEvidence(canceled, cancelPath, raw); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled publish: %v", err)
	}
	if _, err := os.Lstat(cancelPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("canceled call published evidence")
	}
	syncPath := filepath.Join(root, "sync-failure.json")
	syncFailure := errors.New("injected directory sync failure")
	if err := publishProductInitializationCaptureEvidence(t.Context(), syncPath, raw, func(string) error { return syncFailure }); !errors.Is(err, syncFailure) {
		t.Fatalf("directory Sync failure hidden: %v", err)
	}
	got, err = os.ReadFile(syncPath)
	if err != nil || !bytes.Equal(got, raw) {
		t.Fatal("directory Sync failure removed published evidence")
	}
	// Cancellation after the link never skips the remaining directory Sync.
	after, stopAfter := context.WithCancel(t.Context())
	defer stopAfter()
	afterPath := filepath.Join(root, "after-publish.json")
	syncs := 0
	if err := publishProductInitializationCaptureEvidence(after, afterPath, raw, func(string) error { syncs++; stopAfter(); return nil }); !errors.Is(err, context.Canceled) || syncs != 1 {
		t.Fatalf("post-publication cancellation: syncs=%d error=%v", syncs, err)
	}
	if _, err := os.Stat(afterPath); err != nil {
		t.Fatal("post-publication cancellation removed evidence")
	}
	for _, entry := range mustCaptureReadDir(t, root) {
		if strings.HasPrefix(entry.Name(), ".compactfs-product-initialization-") {
			t.Fatal("owned temporary file leaked")
		}
	}
	if len(raw) > authority.MaxProductInitializationCaptureJSONBytes || !json.Valid(raw) {
		t.Fatal("invalid bounded writer fixture")
	}
}

func mustCaptureReadDir(t *testing.T, path string) []os.DirEntry {
	t.Helper()
	entries, err := os.ReadDir(path)
	if err != nil {
		t.Fatal(err)
	}
	return entries
}

func TestMigrationCaptureLocalImageAndMandatoryBindingsBeforeDial(t *testing.T) {
	root := t.TempDir()
	metadata := filepath.Join(root, "request.json")
	imagePath := filepath.Join(root, "source.bin")
	// This unit checks bounded opaque transport input. Only the real product
	// process test supplies and verifies the full original CPFSAIM1 image.
	image := []byte("opaque local source input")
	if err := os.WriteFile(imagePath, image, 0600); err != nil {
		t.Fatal(err)
	}
	request := authority.ProductInitializationCaptureRequest{Version: authority.ProductInitializationCaptureVersion, AuthorityService: "meta", RolloutMigrationID: strings.Repeat("a", 32), TargetDigest: strings.Repeat("b", 64), ReceiptSHA256: strings.Repeat("c", 64), ActivationHoldSHA256: strings.Repeat("d", 64), SourceImageSHA256: authority.AuthoritySnapshotImageSHA256(image), Limits: raftstore.ObservationLimits{Records: 100, Bytes: 1 << 20}}
	write := func(r authority.ProductInitializationCaptureRequest) {
		t.Helper()
		raw, err := json.Marshal(r)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(metadata, raw, 0600); err != nil {
			t.Fatal(err)
		}
	}
	write(request)
	raw, err := readProductInitializationCaptureRequest(t.Context(), metadata, imagePath, "meta")
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := authority.DecodeProductInitializationCaptureRequest(raw)
	if err != nil || !bytes.Equal(decoded.SourceImage, image) {
		t.Fatalf("local source binding: %v", err)
	}
	for _, kind := range []string{"source-sha", "version", "record-limit", "byte-limit"} {
		t.Run(kind, func(t *testing.T) {
			bad := request
			switch kind {
			case "source-sha":
				bad.SourceImageSHA256 = strings.Repeat("e", 64)
			case "version":
				bad.Version++
			case "record-limit":
				bad.Limits.Records = 0
			case "byte-limit":
				bad.Limits.Bytes = 1
			}
			write(bad)
			if _, err := readProductInitializationCaptureRequest(t.Context(), metadata, imagePath, "meta"); err == nil {
				t.Fatalf("%s accepted before dialing", kind)
			}
		})
	}
	write(request)
	large := filepath.Join(root, "large-source.bin")
	file, err := os.Create(large)
	if err != nil {
		t.Fatal(err)
	}
	if err := file.Truncate(authority.MaxProductInitializationSourceImageBytes + 1); err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	if err := file.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := readProductInitializationCaptureRequest(t.Context(), metadata, large, "meta"); err == nil {
		t.Fatal("oversize local source accepted")
	}
	link := filepath.Join(root, "source-link.bin")
	if err := os.Symlink(imagePath, link); err != nil {
		t.Fatal(err)
	}
	if _, err := readProductInitializationCaptureRequest(t.Context(), metadata, link, "meta"); err == nil {
		t.Fatal("symlink source accepted")
	}
	linkedRoot := filepath.Join(root, "linked-parent")
	if err := os.Symlink(root, linkedRoot); err != nil {
		t.Fatal(err)
	}
	if _, err := readProductInitializationCaptureRequest(t.Context(), metadata, filepath.Join(linkedRoot, "source.bin"), "meta"); err == nil {
		t.Fatal("symlink parent source accepted")
	}
	t.Setenv(migrationRolloutAuthorityServiceEnv, "auth")
	c := migrationFenceCommand{action: "capture-init", service: "meta", captureRequestFile: "must-not-open", sourceImageFile: "must-not-open", config: "must-not-open"}
	if err := c.run(t.Context(), new(bytes.Buffer)); err == nil || !strings.Contains(err.Error(), "must match rollout") {
		t.Fatalf("rollout scope was not checked before inputs/dial: %v", err)
	}
}
