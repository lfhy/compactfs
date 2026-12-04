package clusterruntime

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

// These call-owned faults exercise visible-file recovery without changing
// process-wide hooks or claiming a simulated Sync failure is physical loss.
func TestMigrationInitializationTransitionPublicationDurability(t *testing.T) {
	injected := errors.New("injected publication sync failure")
	raw := []byte(`{"fixed_original_record":true}`)
	for _, stage := range []string{"temporary-file-sync", "visible-file-sync", "directory-sync"} {
		t.Run(stage, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "proof.json")
			files, directories := 0, 0
			ops := migrationInitializationTransitionDurability{
				SyncFile: func(file *os.File) error {
					files++
					if stage == "temporary-file-sync" && files == 1 || stage == "visible-file-sync" && files == 2 {
						return injected
					}
					return file.Sync()
				},
				SyncDirectory: func(file *os.File) error {
					directories++
					if stage == "directory-sync" {
						return injected
					}
					return file.Sync()
				},
			}
			if err := publishMigrationInitializationTransitionFileWithIO(t.Context(), path, raw, 4096, ops); !errors.Is(err, injected) {
				t.Fatalf("publication hid %s: %v", stage, err)
			}
			visible, err := os.ReadFile(path)
			if stage == "temporary-file-sync" {
				if !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("failed temporary Sync published a file: %q %v", visible, err)
				}
			} else if err != nil || !bytes.Equal(visible, raw) {
				t.Fatalf("visible failure lost the original bytes: %q %v", visible, err)
			}
			files, directories = 0, 0
			ops.SyncFile = func(file *os.File) error { files++; return file.Sync() }
			ops.SyncDirectory = func(file *os.File) error { directories++; return file.Sync() }
			if err := publishMigrationInitializationTransitionFileWithIO(t.Context(), path, raw, 4096, ops); err != nil {
				t.Fatal(err)
			}
			wantFiles := 1
			if stage == "temporary-file-sync" {
				wantFiles = 2
			}
			if files != wantFiles || directories != 1 {
				t.Fatalf("retry skipped exact file/parent Sync: files=%d directories=%d", files, directories)
			}
			entries, err := os.ReadDir(filepath.Dir(path))
			if err != nil || len(entries) != 1 || entries[0].Name() != "proof.json" {
				t.Fatalf("temporary publication files leaked: %+v %v", entries, err)
			}
		})
	}
}

func TestMigrationInitializationTransitionPublicationRefusesReplacement(t *testing.T) {
	for _, stage := range []string{"different-bytes", "symlink", "replacement-during-directory-sync", "canceled", "over-limit"} {
		t.Run(stage, func(t *testing.T) {
			root := t.TempDir()
			path := filepath.Join(root, "proof.json")
			raw := []byte(`{"original":true}`)
			if err := os.WriteFile(path, raw, 0600); err != nil {
				t.Fatal(err)
			}
			ctx := t.Context()
			limit := int64(4096)
			if stage == "different-bytes" {
				raw = []byte(`{"replacement":true}`)
			}
			if stage == "symlink" {
				target := filepath.Join(root, "original.json")
				if err := os.Rename(path, target); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(target, path); err != nil {
					t.Fatal(err)
				}
			}
			if stage == "canceled" {
				var cancel context.CancelFunc
				ctx, cancel = context.WithCancel(ctx)
				cancel()
			}
			if stage == "over-limit" {
				limit = int64(len(raw) - 1)
			}
			directories := 0
			ops := migrationInitializationTransitionDurability{
				SyncFile: func(file *os.File) error { return file.Sync() },
				SyncDirectory: func(file *os.File) error {
					directories++
					if stage == "replacement-during-directory-sync" {
						other := filepath.Join(root, "replacement.json")
						if err := os.WriteFile(other, raw, 0600); err != nil {
							return err
						}
						if err := os.Rename(other, path); err != nil {
							return err
						}
					}
					return file.Sync()
				},
			}
			if err := publishMigrationInitializationTransitionFileWithIO(ctx, path, raw, limit, ops); err == nil {
				t.Fatalf("publication accepted %s", stage)
			}
			if stage != "replacement-during-directory-sync" && directories != 0 {
				t.Fatal("known invalid input reached directory Sync")
			}
		})
	}
}

func TestMigrationInitializationTransitionStateCancellation(t *testing.T) {
	for _, stage := range []string{"before-write", "after-write", "write-error-and-cancel"} {
		t.Run(stage, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			injected := errors.New("injected state Sync failure")
			writes := 0
			ops := migrationInitializationTransitionIO{WriteState: func(string, migrationRolloutState) error {
				writes++
				cancel()
				if stage == "write-error-and-cancel" {
					return injected
				}
				return nil
			}}
			if stage == "before-write" {
				cancel()
			}
			err := writeMigrationInitializationTransitionState(ctx, ops, "unused-owned-state-path", migrationRolloutState{})
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("state write hid cancellation: %v", err)
			}
			if stage == "write-error-and-cancel" && !errors.Is(err, injected) {
				t.Fatalf("state write hid Sync failure: %v", err)
			}
			wantWrites := 1
			if stage == "before-write" {
				wantWrites = 0
			}
			if writes != wantWrites {
				t.Fatalf("canceled write calls=%d want=%d", writes, wantWrites)
			}
		})
	}
}
