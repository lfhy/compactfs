//go:build ignore

package main

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	bolt "go.etcd.io/bbolt"
)

// These are stopped format fixtures, not running consensus/RF3 clusters. Every
// fixture has all twelve real bbolt databases read by the benchmark verifier.
type journalFixture struct {
	work, cleanup string
	paths         []string
}

func journalJSON(t *testing.T, value any) []byte {
	t.Helper()
	raw, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func journalKey(n uint64) []byte { var b [8]byte; binary.BigEndian.PutUint64(b[:], n); return b[:] }

func journalUpdate(t *testing.T, path string, edit func(*bolt.Tx) error) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		t.Fatal(err)
	}
	db, err := bolt.Open(path, 0600, nil)
	if err != nil {
		t.Fatal(err)
	}
	err = db.Update(edit)
	closeErr := db.Close()
	if err != nil {
		t.Fatal(err)
	}
	if closeErr != nil {
		t.Fatal(closeErr)
	}
}

func journalRecords(t *testing.T) []record {
	t.Helper()
	var entries []record
	var previous string
	for i, domain := range []string{"namespace", "placement", "writer-lease", "namespace", "writer-lease"} {
		e := record{Sequence: uint64(i + 1), Epoch: 1, Incarnation: "test-activation", Domain: domain, Payload: []byte(`{"operation":"fixture"}`), Previous: previous, Decision: "commit"}
		if i == 3 {
			e.Decision = "abort"
		}
		e.Hash = recordHash(e)
		previous = e.Hash
		entries = append(entries, e)
	}
	return entries
}

func newJournalFixture(t *testing.T) journalFixture {
	t.Helper()
	root := t.TempDir()
	if !isolatedPath(root) {
		t.Fatal("set TMPDIR to an isolated disk2/disk4 directory for these explicit helper tests")
	}
	f := journalFixture{work: filepath.Join(root, "work"), cleanup: filepath.Join(root, "cleanup.json")}
	entries := journalRecords(t)
	for i := 1; i <= 3; i++ {
		dir := filepath.Join(f.work, fmt.Sprintf("meta-%d", i))
		a := filepath.Join(dir, "authority", "authority.db")
		journalUpdate(t, a, func(tx *bolt.Tx) error {
			state, err := tx.CreateBucket([]byte("authority-state-v1"))
			if err != nil {
				return err
			}
			log, err := tx.CreateBucket([]byte("authority-entries-v1"))
			if err != nil {
				return err
			}
			s := authorityState{Last: 5, Committed: 5, Applied: 5, HeadHash: entries[4].Hash, DomainApplied: map[string]uint64{"namespace": 1, "placement": 2, "writer-lease": 5}}
			if err = state.Put([]byte("state"), journalJSON(t, s)); err != nil {
				return err
			}
			for _, e := range entries {
				if err = log.Put(journalKey(e.Sequence), journalJSON(t, e)); err != nil {
					return err
				}
			}
			return nil
		})
		// Different local bbolt transaction histories are legal observations. They
		// do not change application records, durable cut, or replica correctness.
		for extra := 0; extra < i; extra++ {
			journalUpdate(t, a, func(*bolt.Tx) error { return nil })
		}
		r := filepath.Join(dir, "authority", "raft", "weighted-raft.db")
		journalUpdate(t, r, func(tx *bolt.Tx) error {
			state, err := tx.CreateBucket([]byte("weighted-raft-state-v1"))
			if err != nil {
				return err
			}
			log, err := tx.CreateBucket([]byte("weighted-raft-log-v1"))
			if err != nil {
				return err
			}
			hard := raftState{VotingReady: true, Version: 1, ClusterID: "test-cluster", NodeID: fmt.Sprintf("meta-%d", i), ConfigHash: "test-config-hash", Term: 3, Commit: 6}
			hard.Checksum = hardHash(hard)
			if err = state.Put([]byte("hard"), journalJSON(t, hard)); err != nil {
				return err
			}
			noop := raftRecord{Index: 1, Term: 2, Kind: "noop"}
			noop.Checksum = raftHash(noop)
			if err = log.Put(journalKey(1), journalJSON(t, noop)); err != nil {
				return err
			}
			for _, e := range entries {
				if e.Decision == "commit" {
					e.Decision = ""
				}
				r := raftRecord{Index: e.Sequence + 1, Term: 2, Kind: "command", Data: journalJSON(t, e)}
				r.Checksum = raftHash(r)
				if err = log.Put(journalKey(r.Index), journalJSON(t, r)); err != nil {
					return err
				}
			}
			return nil
		})
		for _, n := range []struct {
			name, bucket, key string
			sequence          uint64
		}{
			{"namespace.db", "clustermeta_applied_v1", "namespace", 1},
			{"placement.db", "format", "authority-sequence", 2},
		} {
			path := filepath.Join(dir, n.name)
			journalUpdate(t, path, func(tx *bolt.Tx) error {
				b, err := tx.CreateBucket([]byte(n.bucket))
				if err != nil {
					return err
				}
				return b.Put([]byte(n.key), journalKey(n.sequence))
			})
			f.paths = append(f.paths, path)
		}
		f.paths = append(f.paths, a, r)
	}
	f.writeCleanup(t, map[string]any{"owned_processes": 14, "still_running_owned": []any{}})
	return f
}

func (f journalFixture) writeCleanup(t *testing.T, value any) {
	t.Helper()
	if err := os.WriteFile(f.cleanup, journalJSON(t, value), 0600); err != nil {
		t.Fatal(err)
	}
}

func (f journalFixture) identity(t *testing.T) map[string]string {
	t.Helper()
	out := map[string]string{}
	for _, p := range append(append([]string{}, f.paths...), f.cleanup) {
		_, sum, err := fileIdentity(p)
		if err != nil {
			t.Fatal(err)
		}
		out[p] = sum
	}
	return out
}

func (f journalFixture) checkUnchanged(t *testing.T, before map[string]string) {
	t.Helper()
	for path, sum := range before {
		_, after, err := fileIdentity(path)
		if err != nil || after != sum {
			t.Errorf("reader changed input %s: %s -> %s (%v)", path, sum, after, err)
		}
	}
}

func (f journalFixture) verify(t *testing.T) ([]byte, error) {
	t.Helper()
	before := f.identity(t)
	var output bytes.Buffer
	err := run([]string{"-work", f.work, "-cleanup", f.cleanup}, &output)
	f.checkUnchanged(t, before)
	return output.Bytes(), err
}

func TestJournalAcceptsDifferentTransactionObservationsReadOnly(t *testing.T) {
	f := newJournalFixture(t)
	for _, nested := range []bool{false, true} {
		t.Run(fmt.Sprintf("report=%v", nested), func(t *testing.T) {
			cleanup := map[string]any{"owned_processes": 14, "still_running_owned": []any{}}
			if nested {
				f.writeCleanup(t, map[string]any{"work_directory": f.work, "cleanup": cleanup, "cleanup_errors": []any{}})
			} else {
				f.writeCleanup(t, cleanup)
			}
			output, err := f.verify(t)
			if err != nil {
				t.Fatal(err)
			}
			var result struct {
				Scope string `json:"scope"`
				Meta  map[string]struct {
					Authority observation       `json:"authority"`
					Raft      observation       `json:"raft"`
					Namespace nativeObservation `json:"namespace"`
					Placement nativeObservation `json:"placement"`
				} `json:"meta"`
			}
			if err := json.Unmarshal(output, &result); err != nil {
				t.Fatal(err)
			}
			if len(result.Meta) != 3 || !strings.Contains(result.Scope, "observations only") {
				t.Fatalf("unexpected scope/meta: %s", output)
			}
			transactions := map[uint64]bool{}
			for name, m := range result.Meta {
				transactions[m.Authority.TxID] = true
				if !m.Authority.IntegrityValidated || !m.Raft.IntegrityValidated || m.Authority.Entries != 5 || m.Raft.CommittedCommands != 5 || m.Authority.Decisions["abort"] != 1 || m.Namespace.Applied != 1 || m.Placement.Applied != 2 || m.Authority.ApplicationEntriesSHA256 != m.Raft.ApplicationEntriesSHA256 {
					t.Errorf("%s incomplete journal/native result", name)
				}
			}
			if len(transactions) != 3 {
				t.Fatalf("fixture did not exercise three legal Tx IDs: %v", transactions)
			}
		})
	}
}

func journalAuthorityEdit(t *testing.T, f journalFixture, edit func(*authorityState)) {
	t.Helper()
	journalUpdate(t, filepath.Join(f.work, "meta-2/authority/authority.db"), func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte("authority-state-v1"))
		var s authorityState
		if err := json.Unmarshal(b.Get([]byte("state")), &s); err != nil {
			return err
		}
		edit(&s)
		return b.Put([]byte("state"), journalJSON(t, s))
	})
}
func journalRaftEdit(t *testing.T, f journalFixture, index uint64, edit func(*raftRecord)) {
	t.Helper()
	journalUpdate(t, filepath.Join(f.work, "meta-2/authority/raft/weighted-raft.db"), func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte("weighted-raft-log-v1"))
		var r raftRecord
		if err := json.Unmarshal(b.Get(journalKey(index)), &r); err != nil {
			return err
		}
		edit(&r)
		return b.Put(journalKey(index), journalJSON(t, r))
	})
}
func journalHardEdit(t *testing.T, f journalFixture, edit func(*raftState)) {
	t.Helper()
	journalUpdate(t, filepath.Join(f.work, "meta-2/authority/raft/weighted-raft.db"), func(tx *bolt.Tx) error {
		b := tx.Bucket([]byte("weighted-raft-state-v1"))
		var s raftState
		if err := json.Unmarshal(b.Get([]byte("hard")), &s); err != nil {
			return err
		}
		edit(&s)
		return b.Put([]byte("hard"), journalJSON(t, s))
	})
}

func TestJournalRefusesCorruptionWithoutChangingAnyInput(t *testing.T) {
	tests := []struct {
		name, want string
		edit       func(*testing.T, journalFixture)
	}{
		{"authority-hash", "application identity/hash/Previous", func(t *testing.T, f journalFixture) {
			journalUpdate(t, filepath.Join(f.work, "meta-2/authority/authority.db"), func(tx *bolt.Tx) error {
				b := tx.Bucket([]byte("authority-entries-v1"))
				var e record
				if err := json.Unmarshal(b.Get(journalKey(3)), &e); err != nil {
					return err
				}
				e.Hash = "invalid"
				return b.Put(journalKey(3), journalJSON(t, e))
			})
		}},
		{"authority-chain-valid-local-hash", "application identity/hash/Previous", func(t *testing.T, f journalFixture) {
			journalUpdate(t, filepath.Join(f.work, "meta-2/authority/authority.db"), func(tx *bolt.Tx) error {
				b := tx.Bucket([]byte("authority-entries-v1"))
				var e record
				if err := json.Unmarshal(b.Get(journalKey(3)), &e); err != nil {
					return err
				}
				e.Previous = "broken-chain"
				e.Hash = recordHash(e)
				return b.Put(journalKey(3), journalJSON(t, e))
			})
		}},
		{"domain-marker-ahead", "domain watermarks", func(t *testing.T, f journalFixture) {
			journalAuthorityEdit(t, f, func(s *authorityState) { s.DomainApplied["placement"] = 3 })
		}},
		{"domain-marker-missing", "domain watermarks", func(t *testing.T, f journalFixture) {
			journalAuthorityEdit(t, f, func(s *authorityState) { delete(s.DomainApplied, "writer-lease") })
		}},
		{"authority-not-stable", "stable cut", func(t *testing.T, f journalFixture) {
			journalAuthorityEdit(t, f, func(s *authorityState) { s.Applied = 4 })
		}},
		{"authority-pending", "stable cut", func(t *testing.T, f journalFixture) {
			journalAuthorityEdit(t, f, func(s *authorityState) { s.Pending = true })
		}},
		{"raft-entry-checksum", "Raft identity/kind/checksum", func(t *testing.T, f journalFixture) {
			journalRaftEdit(t, f, 2, func(r *raftRecord) { r.Checksum = "invalid" })
		}},
		{"raft-noop-data-correct-checksum", "Raft identity/kind/checksum", func(t *testing.T, f journalFixture) {
			journalRaftEdit(t, f, 1, func(r *raftRecord) { r.Data = []byte("invalid-noop"); r.Checksum = raftHash(*r) })
		}},
		{"raft-term-exceeds-hard", "Raft identity/kind/checksum", func(t *testing.T, f journalFixture) {
			journalRaftEdit(t, f, 6, func(r *raftRecord) { r.Term = 4; r.Checksum = raftHash(*r) })
		}},
		{"raft-term-goes-backward", "Raft identity/kind/checksum", func(t *testing.T, f journalFixture) {
			journalRaftEdit(t, f, 6, func(r *raftRecord) { r.Term = 1; r.Checksum = raftHash(*r) })
		}},
		{"raft-hard-checksum", "Raft hard state", func(t *testing.T, f journalFixture) { journalHardEdit(t, f, func(s *raftState) { s.Term++ }) }},
		{"raft-hard-version-correct-checksum", "Raft hard state", func(t *testing.T, f journalFixture) {
			journalHardEdit(t, f, func(s *raftState) { s.Version = 2; s.Checksum = hardHash(*s) })
		}},
		{"raft-hard-commit-beyond-log", "Raft committed cut", func(t *testing.T, f journalFixture) {
			journalHardEdit(t, f, func(s *raftState) { s.Commit = 7; s.Checksum = hardHash(*s) })
		}},
		{"raft-normalized-digest", "Authority/Raft complete application journal differs", func(t *testing.T, f journalFixture) {
			journalUpdate(t, filepath.Join(f.work, "meta-2/authority/raft/weighted-raft.db"), func(tx *bolt.Tx) error {
				b := tx.Bucket([]byte("weighted-raft-log-v1"))
				var previous string
				for index := uint64(2); index <= 6; index++ {
					var r raftRecord
					var e record
					if err := json.Unmarshal(b.Get(journalKey(index)), &r); err != nil {
						return err
					}
					if err := json.Unmarshal(r.Data, &e); err != nil {
						return err
					}
					if index == 2 {
						e.Payload = []byte(`{"operation":"different"}`)
					}
					e.Previous = previous
					e.Hash = recordHash(e)
					previous = e.Hash
					r.Data = journalJSON(t, e)
					r.Checksum = raftHash(r)
					if err := b.Put(journalKey(index), journalJSON(t, r)); err != nil {
						return err
					}
				}
				return nil
			})
		}},
		{"namespace-native-ahead", "native durable markers", func(t *testing.T, f journalFixture) {
			journalUpdate(t, filepath.Join(f.work, "meta-2/namespace.db"), func(tx *bolt.Tx) error {
				return tx.Bucket([]byte("clustermeta_applied_v1")).Put([]byte("namespace"), journalKey(2))
			})
		}},
		{"placement-native-behind", "native durable markers", func(t *testing.T, f journalFixture) {
			journalUpdate(t, filepath.Join(f.work, "meta-2/placement.db"), func(tx *bolt.Tx) error {
				return tx.Bucket([]byte("format")).Put([]byte("authority-sequence"), journalKey(1))
			})
		}},
		{"native-marker-malformed", "native applied marker", func(t *testing.T, f journalFixture) {
			journalUpdate(t, filepath.Join(f.work, "meta-2/placement.db"), func(tx *bolt.Tx) error {
				return tx.Bucket([]byte("format")).Put([]byte("authority-sequence"), []byte{2})
			})
		}},
		{"native-marker-missing", "native applied marker", func(t *testing.T, f journalFixture) {
			journalUpdate(t, filepath.Join(f.work, "meta-2/placement.db"), func(tx *bolt.Tx) error { return tx.Bucket([]byte("format")).Delete([]byte("authority-sequence")) })
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			f := newJournalFixture(t)
			test.edit(t, f)
			output, err := f.verify(t)
			if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("error=%v, want %q", err, test.want)
			}
			if len(output) != 0 {
				t.Fatal("rejected inspection published a result")
			}
		})
	}
}

func TestJournalRequiresStoppedMatchingCleanup(t *testing.T) {
	for _, test := range []struct {
		name   string
		report func(journalFixture) any
	}{
		{"owned-still-running", func(journalFixture) any {
			return map[string]any{"owned_processes": 14, "still_running_owned": []any{map[string]any{"pid": 123}}}
		}},
		{"missing-residual-array", func(journalFixture) any { return map[string]any{"owned_processes": 14} }},
		{"null-residual-array", func(journalFixture) any { return map[string]any{"owned_processes": 14, "still_running_owned": nil} }},
		{"incomplete-process-count", func(journalFixture) any { return map[string]any{"owned_processes": 7, "still_running_owned": []any{}} }},
		{"wrong-report-work", func(f journalFixture) any {
			return map[string]any{"work_directory": f.work + "-other", "cleanup": map[string]any{"owned_processes": 14, "still_running_owned": []any{}}}
		}},
		{"producer-cleanup-error", func(f journalFixture) any {
			return map[string]any{"work_directory": f.work, "cleanup": map[string]any{"owned_processes": 14, "still_running_owned": []any{}}, "cleanup_errors": []string{"failure"}}
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			f := newJournalFixture(t)
			f.writeCleanup(t, test.report(f))
			output, err := f.verify(t)
			if err == nil || len(output) != 0 {
				t.Fatalf("accepted invalid cleanup: error=%v output=%s", err, output)
			}
		})
	}
	t.Run("live-writer-lock", func(t *testing.T) {
		f := newJournalFixture(t)
		db, err := bolt.Open(filepath.Join(f.work, "meta-1/authority/authority.db"), 0600, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		_, err = f.verify(t)
		if err == nil || !strings.Contains(err.Error(), "live writer rejected") {
			t.Fatalf("live writer error=%v", err)
		}
	})
	t.Run("work-symlink", func(t *testing.T) {
		f := newJournalFixture(t)
		alias := f.work + "-alias"
		if err := os.Symlink(f.work, alias); err != nil {
			t.Fatal(err)
		}
		before := f.identity(t)
		var output bytes.Buffer
		err := run([]string{"-work", alias, "-cleanup", f.cleanup}, &output)
		f.checkUnchanged(t, before)
		if err == nil || !strings.Contains(err.Error(), "noncanonical") {
			t.Fatalf("symlink accepted: %v", err)
		}
	})
}
