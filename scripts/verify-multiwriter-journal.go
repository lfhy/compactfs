//go:build ignore

// verify-multiwriter-journal reads the final stopped databases of a retained
// three-Meta weighted benchmark. Build explicitly with:
//
//	CGO_ENABLED=0 GOWORK=off go build -o <tool> scripts/verify-multiwriter-journal.go
//
// Run with -work <report.work_directory> -cleanup <report-or-cleanup.json>.
// Inputs must already exist under isolated disk2/disk4 directories. The tool
// requires full, uncompacted journals and both native applied markers. It opens
// databases read-only; it neither starts products nor changes their state.
// Producer cleanup and per-database locks do not fence future writers. Tx.ID
// is an observation, never an exact transaction/grouping or performance gate.
package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"hash"
	"io"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/zeebo/xxh3"
	bolt "go.etcd.io/bbolt"
)

// Freeze the original Entry JSON field order and tags. Hash excludes Decision
// and Hash exactly as authority.entryHash; a committed Raft command has an
// empty Decision while its Authority journal record carries "commit".
type record struct {
	Sequence    uint64 `json:"sequence"`
	Epoch       uint64 `json:"epoch"`
	Incarnation string `json:"incarnation"`
	Domain      string `json:"domain"`
	Payload     []byte `json:"payload"`
	Previous    string `json:"previous"`
	Hash        string `json:"hash"`
	Decision    string `json:"decision,omitempty"`
}

type raftRecord struct {
	Index    uint64 `json:"index"`
	Term     uint64 `json:"term"`
	Kind     string `json:"kind"`
	Data     []byte `json:"data,omitempty"`
	Checksum string `json:"checksum"`
}

// Keep the persisted weightedHardState order/tags from utils/raft/types.go.
// The checksum is over this exact JSON with Checksum cleared.
type raftState struct {
	VotingReady bool   `json:"voting_ready"`
	Version     int    `json:"version"`
	ClusterID   string `json:"cluster_id"`
	NodeID      string `json:"node_id"`
	ConfigHash  string `json:"config_hash"`
	Term        uint64 `json:"term"`
	VotedFor    string `json:"voted_for,omitempty"`
	Commit      uint64 `json:"commit"`
	Checksum    string `json:"checksum"`
}

type authorityState struct {
	Last          uint64            `json:"last"`
	Committed     uint64            `json:"committed"`
	Applied       uint64            `json:"applied"`
	HeadHash      string            `json:"head_hash"`
	Pending       bool              `json:"pending"`
	DomainApplied map[string]uint64 `json:"domain_applied,omitempty"`
}

type observation struct {
	Path                      string            `json:"path"`
	Bytes                     int64             `json:"bytes"`
	SHA256                    string            `json:"sha256"`
	TxID                      uint64            `json:"tx_id"`
	Entries                   uint64            `json:"entries"`
	EntriesSHA256             string            `json:"entries_length_framed_sha256"`
	EntryRawSHA256            []string          `json:"entry_raw_sha256"`
	Domains                   map[string]uint64 `json:"domains"`
	Operations                map[string]uint64 `json:"operations"`
	Decisions                 map[string]uint64 `json:"decisions"`
	Kinds                     map[string]uint64 `json:"kinds,omitempty"`
	CommittedEntries          uint64            `json:"committed_entries,omitempty"`
	CommittedCommands         uint64            `json:"committed_commands,omitempty"`
	State                     json.RawMessage   `json:"state"`
	DomainApplied             map[string]uint64 `json:"domain_applied"`
	ApplicationEntriesSHA256  string            `json:"application_entries_length_framed_sha256"`
	ApplicationHeadHash       string            `json:"application_head_hash"`
	IntegrityValidated        bool              `json:"integrity_validated"`
	ScalarReferenceTxID       uint64            `json:"scalar_reference_tx_id,omitempty"`
	ScalarReferenceDifference int64             `json:"scalar_reference_difference"`
}

type nativeObservation struct {
	Path    string `json:"path"`
	Bytes   int64  `json:"bytes"`
	SHA256  string `json:"sha256"`
	TxID    uint64 `json:"tx_id"`
	Domain  string `json:"domain"`
	Applied uint64 `json:"applied"`
}

func fileIdentity(path string) (int64, string, error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, "", err
	}
	h := sha256.New()
	n, readErr := io.Copy(h, f)
	closeErr := f.Close()
	if readErr != nil {
		return 0, "", readErr
	}
	if closeErr != nil {
		return 0, "", closeErr
	}
	return n, hex.EncodeToString(h.Sum(nil)), nil
}

func isolatedPath(path string) bool {
	return strings.HasPrefix(path, "/srv/compactfs-xfs/disk4/") || strings.HasPrefix(path, "/srv/compactfs-xfs/disk2/")
}

func canonicalDirectory(path string) error {
	actual, err := filepath.EvalSymlinks(path)
	info, statErr := os.Lstat(path)
	if err != nil || actual != path || statErr != nil || !info.IsDir() {
		return fmt.Errorf("noncanonical/symlink/non-directory work path %q", path)
	}
	return nil
}

func canonicalFile(path string) error {
	actual, err := filepath.EvalSymlinks(path)
	info, statErr := os.Lstat(path)
	if err != nil || actual != path || statErr != nil || !info.Mode().IsRegular() {
		return fmt.Errorf("noncanonical/symlink/nonregular DB path %q: %v %v", path, err, statErr)
	}
	return nil
}

func unchangedFile(path string, size int64, sum string) error {
	n, s, err := fileIdentity(path)
	if err != nil || n != size || s != sum {
		return fmt.Errorf("DB changed during offline inspection: %v", err)
	}
	return nil
}

func framed(h hash.Hash, seq uint64, raw []byte) {
	var key, size [8]byte
	binary.BigEndian.PutUint64(key[:], seq)
	binary.BigEndian.PutUint64(size[:], uint64(len(raw)))
	_, _ = h.Write(key[:])
	_, _ = h.Write(size[:])
	_, _ = h.Write(raw)
}

func recordHash(e record) string {
	e.Hash, e.Decision = "", ""
	b, _ := json.Marshal(e)
	s := xxh3.Hash128(b).Bytes()
	return hex.EncodeToString(s[:])
}

func raftHash(e raftRecord) string {
	e.Checksum = ""
	b, _ := json.Marshal(e)
	s := xxh3.Hash128(b).Bytes()
	return hex.EncodeToString(s[:])
}

func hardHash(s raftState) string {
	s.Checksum = ""
	b, _ := json.Marshal(s)
	sum := xxh3.Hash128(b).Bytes()
	return hex.EncodeToString(sum[:])
}

func application(o *observation, data []byte, raft bool, priorSeq *uint64, priorHash *string, stream hash.Hash) error {
	var e record
	if err := json.Unmarshal(data, &e); err != nil {
		return err
	}
	canonical, err := json.Marshal(e)
	if err != nil || !bytes.Equal(canonical, data) {
		return fmt.Errorf("application record is not canonical original Entry JSON")
	}
	if e.Sequence != *priorSeq+1 || e.Epoch == 0 || e.Incarnation == "" || e.Domain == "" || e.Previous != *priorHash || e.Hash != recordHash(e) {
		return fmt.Errorf("invalid complete application identity/hash/Previous chain at sequence %d", e.Sequence)
	}
	if raft {
		if e.Decision != "" && e.Decision != "abort" {
			return fmt.Errorf("invalid Raft application Decision")
		}
	} else if e.Decision != "commit" && e.Decision != "abort" {
		return fmt.Errorf("undecided Authority entry in final stopped cut")
	}
	decision := e.Decision
	if decision == "" {
		decision = "commit"
	}
	o.Domains[e.Domain]++
	o.Decisions[decision]++
	var payload struct {
		Operation string `json:"operation"`
	}
	if err := json.Unmarshal(e.Payload, &payload); err != nil {
		return err
	}
	o.Operations[e.Domain+":"+payload.Operation]++
	if decision == "commit" {
		o.DomainApplied[e.Domain] = e.Sequence
		e.Decision = ""
	}
	normalized, err := json.Marshal(e)
	if err != nil {
		return err
	}
	framed(stream, e.Sequence, normalized)
	*priorSeq, *priorHash = e.Sequence, e.Hash
	return nil
}

func inspect(path string, raft bool) (observation, error) {
	o := observation{Path: path, Domains: map[string]uint64{}, Operations: map[string]uint64{}, Decisions: map[string]uint64{}, DomainApplied: map[string]uint64{}}
	if err := canonicalFile(path); err != nil {
		return o, err
	}
	var err error
	o.Bytes, o.SHA256, err = fileIdentity(path)
	if err != nil {
		return o, err
	}
	db, err := bolt.Open(path, 0600, &bolt.Options{ReadOnly: true, Timeout: time.Second})
	if err != nil {
		return o, fmt.Errorf("offline read-only open (live writer rejected): %w", err)
	}
	err = db.View(func(tx *bolt.Tx) error {
		o.TxID = uint64(tx.ID())
		stateName, stateKey, entriesName := "authority-state-v1", "state", "authority-entries-v1"
		if raft {
			stateName, stateKey, entriesName = "weighted-raft-state-v1", "hard", "weighted-raft-log-v1"
			o.Kinds = map[string]uint64{}
		}
		state, entries := tx.Bucket([]byte(stateName)), tx.Bucket([]byte(entriesName))
		if state == nil || entries == nil {
			return fmt.Errorf("required buckets absent")
		}
		o.State = append([]byte(nil), state.Get([]byte(stateKey))...)
		if !json.Valid(o.State) {
			return fmt.Errorf("invalid state record")
		}
		var hard raftState
		if raft {
			if err := json.Unmarshal(o.State, &hard); err != nil {
				return err
			}
			canonical, err := json.Marshal(hard)
			if err != nil || !bytes.Equal(canonical, o.State) || hard.Version != 1 || hard.ClusterID == "" || hard.NodeID == "" || hard.ConfigHash == "" || hard.Checksum != hardHash(hard) || (hard.VotedFor != "" && hard.Term == 0) {
				return fmt.Errorf("invalid canonical Raft hard state identity/version/checksum")
			}
		}
		var previous, previousTerm, appSeq uint64
		var appHead string
		stream, appStream := sha256.New(), sha256.New()
		walkErr := entries.ForEach(func(k, v []byte) error {
			if len(k) != 8 || v == nil {
				return fmt.Errorf("invalid journal key/value")
			}
			index := binary.BigEndian.Uint64(k)
			if index != previous+1 {
				return fmt.Errorf("noncontiguous retained journal at %d; no compaction expected", index)
			}
			previous = index
			framed(stream, index, v)
			sum := sha256.Sum256(v)
			o.EntryRawSHA256 = append(o.EntryRawSHA256, hex.EncodeToString(sum[:]))
			o.Entries++
			if o.Entries > 1000000 {
				return fmt.Errorf("strict retained record cap exceeded")
			}
			if !raft {
				return application(&o, v, false, &appSeq, &appHead, appStream)
			}
			var e raftRecord
			if err := json.Unmarshal(v, &e); err != nil {
				return err
			}
			canonical, err := json.Marshal(e)
			if err != nil || !bytes.Equal(canonical, v) || e.Index != index || e.Term == 0 || e.Term > hard.Term || e.Term < previousTerm || e.Checksum != raftHash(e) || (e.Kind != "command" && e.Kind != "noop") || (e.Kind == "noop" && len(e.Data) != 0) {
				return fmt.Errorf("invalid canonical Raft identity/kind/checksum at %d", index)
			}
			previousTerm = e.Term
			o.Kinds[e.Kind]++
			if index > hard.Commit {
				return nil
			}
			o.CommittedEntries++
			if e.Kind == "command" {
				o.CommittedCommands++
				return application(&o, e.Data, true, &appSeq, &appHead, appStream)
			}
			return nil
		})
		if walkErr != nil {
			return walkErr
		}
		if raft {
			if hard.Commit > o.Entries || o.CommittedEntries != hard.Commit {
				return fmt.Errorf("Raft committed cut differs from retained prefix")
			}
		} else {
			var s authorityState
			if err := json.Unmarshal(o.State, &s); err != nil {
				return err
			}
			if s.Last != appSeq || s.Committed != appSeq || s.Applied != appSeq || s.Pending || s.HeadHash != appHead || !maps.Equal(s.DomainApplied, o.DomainApplied) {
				return fmt.Errorf("Authority final durable stable cut/domain watermarks differ from complete journal")
			}
		}
		o.EntriesSHA256 = hex.EncodeToString(stream.Sum(nil))
		o.ApplicationEntriesSHA256 = hex.EncodeToString(appStream.Sum(nil))
		o.ApplicationHeadHash = appHead
		o.IntegrityValidated = true
		return nil
	})
	closeErr := db.Close()
	if err != nil {
		return o, err
	}
	if closeErr != nil {
		return o, closeErr
	}
	if err := unchangedFile(path, o.Bytes, o.SHA256); err != nil {
		return o, err
	}
	if !raft {
		// Observation only. Existing WAL-only ranges and new checkpoint flushes
		// make this a conditional scalar reference, never an exact invariant,
		// adoption gate, grouping proof or timed-stage transaction attribution.
		o.ScalarReferenceTxID = 2 + 2*(o.Entries-o.Domains["writer-lease"]) + o.Domains["writer-lease"]
		o.ScalarReferenceDifference = int64(o.ScalarReferenceTxID) - int64(o.TxID)
	}
	return o, nil
}

func inspectNative(path, domain, bucket, key string) (nativeObservation, error) {
	o := nativeObservation{Path: path, Domain: domain}
	if err := canonicalFile(path); err != nil {
		return o, err
	}
	var err error
	o.Bytes, o.SHA256, err = fileIdentity(path)
	if err != nil {
		return o, err
	}
	db, err := bolt.Open(path, 0600, &bolt.Options{ReadOnly: true, Timeout: time.Second})
	if err != nil {
		return o, err
	}
	err = db.View(func(tx *bolt.Tx) error {
		o.TxID = uint64(tx.ID())
		b := tx.Bucket([]byte(bucket))
		if b == nil {
			return fmt.Errorf("native applied marker bucket absent")
		}
		v := b.Get([]byte(key))
		if len(v) != 8 {
			return fmt.Errorf("native applied marker absent/malformed")
		}
		o.Applied = binary.BigEndian.Uint64(v)
		return nil
	})
	closeErr := db.Close()
	if err != nil {
		return o, err
	}
	if closeErr != nil {
		return o, closeErr
	}
	return o, unchangedFile(path, o.Bytes, o.SHA256)
}

func run(args []string, output io.Writer) error {
	flags := flag.NewFlagSet("verify-multiwriter-journal", flag.ContinueOnError)
	flags.SetOutput(output)
	root := flags.String("work", "", "existing stopped three-Meta benchmark work directory on disk4/disk2")
	cleanup := flags.String("cleanup", "", "producer report or cleanup JSON (not an independent runtime fence)")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *root == "" || *cleanup == "" || flags.NArg() != 0 {
		return fmt.Errorf("-work and -cleanup are required; positional arguments are unsupported")
	}
	work, err := filepath.Abs(*root)
	if err != nil || !isolatedPath(work) {
		return fmt.Errorf("isolated allowed work root required")
	}
	if err := canonicalDirectory(work); err != nil {
		return err
	}
	cleanupPath, err := filepath.Abs(*cleanup)
	if err != nil || !isolatedPath(cleanupPath) {
		return fmt.Errorf("isolated disk2/disk4 cleanup input required")
	}
	if err := canonicalFile(cleanupPath); err != nil {
		return err
	}
	data, err := os.ReadFile(cleanupPath)
	if err != nil {
		return err
	}
	var envelope map[string]json.RawMessage
	if err := json.Unmarshal(data, &envelope); err != nil {
		return err
	}
	if declared := envelope["work_directory"]; declared != nil {
		var declaredWork string
		if err := json.Unmarshal(declared, &declaredWork); err != nil || declaredWork != work {
			return fmt.Errorf("report work_directory differs from -work")
		}
	}
	if errors := envelope["cleanup_errors"]; errors != nil {
		var failures []json.RawMessage
		if err := json.Unmarshal(errors, &failures); err != nil || len(failures) != 0 {
			return fmt.Errorf("producer report contains cleanup errors")
		}
	}
	cleanupData := data
	if nested := envelope["cleanup"]; nested != nil {
		cleanupData = nested
	}
	var c struct {
		StillRunning   []json.RawMessage `json:"still_running_owned"`
		OwnedProcesses int               `json:"owned_processes"`
	}
	if err := json.Unmarshal(cleanupData, &c); err != nil || c.OwnedProcesses < 8 || c.StillRunning == nil || len(c.StillRunning) != 0 {
		return fmt.Errorf("complete zero-owned-residual cleanup evidence required")
	}
	metas := map[string]any{}
	var replicaJournal string
	for i := 1; i <= 3; i++ {
		name := fmt.Sprintf("meta-%d", i)
		dir := filepath.Join(work, name)
		a, err := inspect(filepath.Join(dir, "authority", "authority.db"), false)
		if err != nil {
			return fmt.Errorf("%s Authority: %w", name, err)
		}
		r, err := inspect(filepath.Join(dir, "authority", "raft", "weighted-raft.db"), true)
		if err != nil {
			return fmt.Errorf("%s Raft: %w", name, err)
		}
		if a.ApplicationEntriesSHA256 != r.ApplicationEntriesSHA256 || a.ApplicationHeadHash != r.ApplicationHeadHash || a.Entries != r.CommittedCommands || !maps.Equal(a.DomainApplied, r.DomainApplied) || !maps.Equal(a.Operations, r.Operations) {
			return fmt.Errorf("%s Authority/Raft complete application journal differs", name)
		}
		if replicaJournal != "" && replicaJournal != a.EntriesSHA256 {
			return fmt.Errorf("three Meta Authority raw journals differ")
		}
		replicaJournal = a.EntriesSHA256
		n, err := inspectNative(filepath.Join(dir, "namespace.db"), "namespace", "clustermeta_applied_v1", "namespace")
		if err != nil {
			return fmt.Errorf("%s namespace: %w", name, err)
		}
		p, err := inspectNative(filepath.Join(dir, "placement.db"), "placement", "format", "authority-sequence")
		if err != nil {
			return fmt.Errorf("%s placement: %w", name, err)
		}
		if n.Applied != a.DomainApplied["namespace"] || p.Applied != a.DomainApplied["placement"] {
			return fmt.Errorf("%s native durable markers differ from Authority final stable cut", name)
		}
		metas[name] = map[string]any{"authority": a, "raft": r, "namespace": n, "placement": p}
	}
	result := map[string]any{"scope": "final stopped three-Meta weighted benchmark; complete uncompacted Authority/Raft chains and native markers validated; cleanup is producer-reported, per-DB read locks do not fence future writers; Tx.ID/scalar difference are observations only, never an adoption gate or actual Apply grouping proof; no RF3 payload, performance, cross-host or power-loss qualification", "work": work, "meta": metas}
	enc := json.NewEncoder(output)
	enc.SetIndent("", "  ")
	return enc.Encode(result)
}
func main() {
	if err := run(os.Args[1:], os.Stdout); err != nil && err != flag.ErrHelp {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
