//go:build linux

package auth

import (
	"bytes"
	"context"
	"encoding/gob"
	"io"
	"io/fs"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	hraft "github.com/hashicorp/raft"
	clusterauth "github.com/lfhy/compactfs/fs/cluster/auth"
	"github.com/lfhy/compactfs/utils/raftstore"
	bolt "go.etcd.io/bbolt"
)

func copyAuthNativeTestDirectory(t *testing.T, source, destination string) {
	t.Helper()
	if err := filepath.WalkDir(source, func(path string, entry fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		relative, err := filepath.Rel(source, path)
		if err != nil {
			return err
		}
		target := filepath.Join(destination, relative)
		if entry.IsDir() {
			return os.MkdirAll(target, 0o700)
		}
		if !entry.Type().IsRegular() {
			return &os.PathError{Op: "copy test input", Path: path, Err: fs.ErrInvalid}
		}
		body, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return os.WriteFile(target, body, 0o600)
	}); err != nil {
		t.Fatal(err)
	}
}

// Both controls retain native sequence 3 above snapshot sequence 2. One
// contradicts the original latest payload hash; the other removes interior
// Raft tail records from all stopped voters while retaining the last record so
// durable-log preflight can prove a missing range. Neither may activate Auth.
func runAuthNativeTailNegatives(t *testing.T, root string, sources []authNativeSnapshotProcessSpec, listeners []*net.TCPListener) {
	t.Helper()
	for _, name := range []string{"conflicting-native-marker", "missing-retained-tail"} {
		t.Run(name, func(t *testing.T) {
			specs := make([]authNativeSnapshotProcessSpec, len(sources))
			kept := make([]uint64, len(sources))
			for i, source := range sources {
				specs[i] = source
				specs[i].Directory = filepath.Join(root, name, source.NodeID)
				specs[i].StatePath = filepath.Join(specs[i].Directory, "auth.db")
				copyAuthNativeTestDirectory(t, source.Directory, specs[i].Directory)
				if name == "missing-retained-tail" {
					store, err := hraft.NewFileSnapshotStore(filepath.Join(specs[i].Directory, "hashicorp", "snapshots"), 2, io.Discard)
					if err != nil {
						t.Fatal(err)
					}
					meta, err := store.List()
					if err != nil || len(meta) == 0 {
						t.Fatal("missing retained test snapshot", err)
					}
					kept[i] = meta[0].Index
					wal, err := raftstore.Open(filepath.Join(specs[i].Directory, "hashicorp", "raft.db"))
					if err != nil {
						t.Fatal(err)
					}
					last, err := wal.LastIndex()
					if err == nil && last > kept[i]+1 {
						// DeleteRange uses the upstream inclusive [min,max]
						// contract. Keep the final record so startup must
						// detect the interior durable-log gap.
						err = wal.DeleteRange(kept[i]+1, last-1)
					}
					closeErr := wal.Close()
					if err != nil || closeErr != nil {
						t.Fatal(err, closeErr)
					}
					t.Logf("member=%s retained Raft snapshot index=%d removed interior tail range=[%d,%d), retained last=%d", source.NodeID, kept[i], kept[i]+1, last, last)
				}
			}
			if name == "conflicting-native-marker" {
				db, err := bolt.Open(specs[0].StatePath, 0o600, nil)
				if err != nil {
					t.Fatal(err)
				}
				err = db.Update(func(tx *bolt.Tx) error {
					bucket := tx.Bucket([]byte("auth-v2-meta"))
					var marker struct {
						Sequence uint64
						Hash     [16]byte
					}
					if err := gob.NewDecoder(bytes.NewReader(bucket.Get([]byte("applied")))).Decode(&marker); err != nil {
						return err
					}
					if marker.Sequence != 3 {
						t.Fatal("negative input did not retain sequence 3")
					}
					marker.Hash[0] ^= 1
					var body bytes.Buffer
					if err := gob.NewEncoder(&body).Encode(marker); err != nil {
						return err
					}
					return bucket.Put([]byte("applied"), body.Bytes())
				})
				closeErr := db.Close()
				if err != nil || closeErr != nil {
					t.Fatal(err, closeErr)
				}
			}
			before := make([]clusterauth.CheckpointInfo, len(specs))
			for i, spec := range specs {
				var err error
				before[i], err = clusterauth.InspectCheckpoint(context.Background(), spec.StatePath, spec.Identity)
				if err != nil || before[i].Sequence != 3 {
					t.Fatalf("negative has no exact ahead native checkpoint: %+v %v", before[i], err)
				}
			}
			processes := make([]*authNativeSnapshotProcess, len(specs))
			for i, spec := range specs {
				processes[i] = startAuthNativeSnapshotProcess(t, root, spec, listeners[i])
				processes[i].allowFailure = name == "missing-retained-tail" || i == 0
			}
			deadline := time.Now().Add(20 * time.Second)
			matched := false
			for time.Now().Before(deadline) && !matched {
				if name == "conflicting-native-marker" {
					r, err := processes[0].request(authNativeSnapshotRequest{Op: "gate"})
					// Startup now checks the original snapshot plus complete
					// committed tail before any replay can reach the old Apply
					// duplicate-hash guard. Bind refusal to that exact native
					// content check, never an arbitrary dead helper or pipe error.
					failure, readErr := os.ReadFile(processes[0].failurePath)
					const cause = "restore authority domain \"auth\": Auth startup native contents differ from snapshot and committed tail"
					matched = err != nil && readErr == nil && strings.HasSuffix(strings.TrimSpace(string(failure)), cause) && !r.Status.Active
					if matched {
						t.Logf("snapshot and complete committed tail refused the changed native marker: %s", failure)
					}
				} else {
					refused := 0
					for i, p := range processes {
						r, err := p.request(authNativeSnapshotRequest{Op: "gate"})
						if err != nil {
							if strings.Contains(err.Error(), "static member configuration mismatch") && strings.Contains(err.Error(), "log not found") {
								refused++
								continue
							}
							t.Fatal("missing-tail control failed outside durable-log preflight:", err)
						}
						if r.Status.Active {
							t.Fatal("Auth activated without the retained native tail")
						}
						if r.HashiCorp.State == "Leader" && r.HashiCorp.Ready && r.HashiCorp.Commit > kept[i] && r.Status.Applied == 2 && r.Sequence == 3 && r.GateError != "" {
							matched = true
							t.Logf("new Raft commit=%d > snapshot=%d, Authority applied=%d/native=%d, Active=false; gate=%s", r.HashiCorp.Commit, kept[i], r.Status.Applied, r.Sequence, r.GateError)
						}
					}
					if refused == len(processes) {
						matched = true
						t.Log("all three missing-tail voters refused before serving at the existing durable Raft log preflight")
					}
				}
				if !matched {
					time.Sleep(20 * time.Millisecond)
				}
			}
			if !matched {
				t.Fatal("tail negative did not reach its intended rejection boundary")
			}
			for _, p := range processes {
				p.stop(t)
			}
			for i, spec := range specs {
				checkpoint, err := clusterauth.InspectCheckpoint(context.Background(), spec.StatePath, spec.Identity)
				if err != nil || checkpoint != before[i] {
					t.Fatalf("negative lost/retained native state ownership: %+v %v", checkpoint, err)
				}
			}
		})
	}
}
