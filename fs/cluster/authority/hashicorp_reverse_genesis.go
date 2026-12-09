package authority

// This file implements the first offline boundary for returning a stable
// HashiCorp target cut to a fresh weighted Raft group. It is deliberately an
// offline conversion: it requires a stopped target Authority export, validates
// the complete application journal and its head hash, copies the journal into a
// new weighted Authority without changing any entry, and provisions empty
// weighted Raft state. Native domains are NOT copied; callers must open empty
// native databases so the weighted replay rebuilds the target cut from the
// journal. It never starts serving, fences owners, migrates Data objects or
// authorizes a production default switch.

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/lfhy/compactfs/utils"
	"github.com/lfhy/compactfs/utils/raft"
	bolt "go.etcd.io/bbolt"
)

const (
	hashicorpReverseFormat      = "compactfs-authority-hashicorp-reverse"
	hashicorpReverseVersion     = uint32(1)
	hashicorpReverseManifest    = "authority-reverse-genesis.json"
	hashicorpReverseDBTemp      = ".authority-reverse.db"
	hashicorpReverseStagingTag  = ".authority-reverse-staging-"
	hashicorpReverseMaxEntries  = 4_000_000
	hashicorpReverseMaxControl  = 8
	hashicorpReverseMaxDomains  = 64
	hashicorpReverseMaxIdentity = 128
)

var (
	// ErrReverseMigration reports that an offline HashiCorp-to-weighted
	// conversion does not describe one stable, complete target cut.
	ErrReverseMigration = errors.New("authority reverse migration does not describe a stable HashiCorp target cut")
)

// HashiCorpReverseCut is the immutable, non-secret summary of the stopped
// HashiCorp target that a reverse conversion consumes. It contains no
// membership identity, credentials or Data-plane proof.
type HashiCorpReverseCut struct {
	Format            string            `json:"format"`
	FormatVersion     uint32            `json:"format_version"`
	SourceEngine      EngineID          `json:"source_engine"`
	SourceVersion     uint32            `json:"source_engine_version"`
	ClusterID         string            `json:"cluster_id"`
	SourceNodeID      string            `json:"source_node_id"`
	SourceIncarnation string            `json:"source_incarnation"`
	SourceEpoch       uint64            `json:"source_epoch"`
	Last              uint64            `json:"last"`
	Committed         uint64            `json:"committed"`
	Applied           uint64            `json:"applied"`
	HeadHash          string            `json:"head_hash"`
	EntryCount        uint64            `json:"entry_count"`
	JournalSHA256     string            `json:"journal_sha256"`
	DomainApplied     map[string]uint64 `json:"domain_applied"`
	ControlSHA256     map[string]string `json:"control_sha256"`
	StateSHA256       string            `json:"state_sha256"`
}

// HashiCorpWeightedGenesisOptions names the fresh weighted group that will
// replay the target journal. ClusterID is optional and must equal the source
// application cluster when set. RaftClusterID is the new consensus group ID and
// is independent from the application ClusterID.
type HashiCorpWeightedGenesisOptions struct {
	ClusterID       string
	NodeID          string
	PeerNodeID      string
	Incarnation     string
	Epoch           uint64
	RaftClusterID   string
	Members         []raft.Member
	MaxBatchEntries int
	MaxBatchBytes   int
	MaxEntryBytes   int
}

// HashiCorpReverseManifest binds one target cut to one fresh weighted
// genesis. It is published no-replace in the destination Authority directory
// and never implies that serving or post-conversion readback has succeeded.
type HashiCorpReverseManifest struct {
	Format        string                `json:"format"`
	FormatVersion uint32                `json:"format_version"`
	Cut           HashiCorpReverseCut   `json:"cut"`
	Destination   ReverseDestination    `json:"destination"`
	CreatedAt     string                `json:"created_at"`
	Digest        string                `json:"digest"`
	Options       ReverseGenesisOptions `json:"options"`
}

// ReverseDestination identifies the new weighted Authority identity. Native
// domains are intentionally absent: they must start empty and be rebuilt by
// replaying the retained journal.
type ReverseDestination struct {
	ClusterID     string   `json:"cluster_id"`
	NodeID        string   `json:"node_id"`
	PeerNodeID    string   `json:"peer_node_id"`
	Incarnation   string   `json:"incarnation"`
	Epoch         uint64   `json:"epoch"`
	RaftClusterID string   `json:"raft_cluster_id"`
	Members       []string `json:"members,omitempty"`
}

// ReverseGenesisOptions records only the bounded replay parameters that are
// safe to expose. It is not a consensus configuration or a serving grant.
type ReverseGenesisOptions struct {
	MaxBatchEntries int `json:"max_batch_entries,omitempty"`
	MaxBatchBytes   int `json:"max_batch_bytes,omitempty"`
	MaxEntryBytes   int `json:"max_entry_bytes,omitempty"`
}

var reverseControlBuckets = []string{
	string(migrationFenceBucket),
	string(migrationControlBucket),
	"authority-deletion-fence-v1",
	"authority-serving-drain-v1",
	string(fsmBucket),
}

// InspectHashiCorpReverseCut reads a complete Authority database export from a
// stopped HashiCorp target and validates the stable application cut. It is
// read-only and leaves the caller-owned bytes untouched.
func InspectHashiCorpReverseCut(source io.Reader) (HashiCorpReverseCut, error) {
	var zero HashiCorpReverseCut
	if source == nil {
		return zero, fmt.Errorf("%w: source export is required", ErrReverseMigration)
	}
	stage, err := os.MkdirTemp("", ".compactfs-reverse-inspect-")
	if err != nil {
		return zero, err
	}
	defer os.RemoveAll(stage)
	path := filepath.Join(stage, "authority.db")
	if err := copySnapshot(source, path); err != nil {
		return zero, err
	}
	return inspectHashiCorpReverseFile(path)
}

func inspectHashiCorpReverseFile(path string) (HashiCorpReverseCut, error) {
	var zero HashiCorpReverseCut
	info, err := os.Lstat(path)
	if err != nil {
		return zero, err
	}
	if !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 {
		return zero, fmt.Errorf("%w: source authority export is not a regular file", ErrReverseMigration)
	}
	db, err := bolt.Open(path, 0600, &bolt.Options{ReadOnly: true, Timeout: time.Second})
	if err != nil {
		return zero, err
	}
	defer db.Close()

	var status Status
	var entries []Entry
	var domainApplied map[string]uint64
	var control map[string]string
	err = db.View(func(tx *bolt.Tx) error {
		state := tx.Bucket(stateBucket)
		if state == nil {
			return fmt.Errorf("%w: authority state bucket is missing", ErrReverseMigration)
		}
		body := state.Get(stateKey)
		if len(body) == 0 {
			return fmt.Errorf("%w: authority state record is missing", ErrReverseMigration)
		}
		if err := json.Unmarshal(body, &status); err != nil {
			return fmt.Errorf("%w: decode authority state: %v", ErrReverseMigration, err)
		}
		bucket := tx.Bucket(entriesBucket)
		if bucket == nil {
			return fmt.Errorf("%w: authority journal is missing", ErrReverseMigration)
		}
		if bucket.Stats().KeyN > hashicorpReverseMaxEntries {
			return fmt.Errorf("%w: authority journal exceeds %d entries", ErrReverseMigration, hashicorpReverseMaxEntries)
		}
		entries = make([]Entry, 0, bucket.Stats().KeyN)
		if err := bucket.ForEach(func(_, value []byte) error {
			var entry Entry
			if err := json.Unmarshal(value, &entry); err != nil {
				return fmt.Errorf("%w: decode journal entry: %v", ErrReverseMigration, err)
			}
			entries = append(entries, entry)
			return nil
		}); err != nil {
			return err
		}
		domainApplied = cloneDomainApplied(status.DomainApplied)
		if fence := tx.Bucket(migrationFenceBucket); fence != nil && len(fence.Get(migrationFenceKey)) != 0 {
			var decoded MigrationFence
			if err := decodeDurableMigrationFence(fence.Get(migrationFenceKey), &decoded); err != nil {
				return fmt.Errorf("%w: source migration fence: %v", ErrReverseMigration, err)
			}
		}
		if deletionFence, err := loadDeletionFence(tx.Bucket(deletionFenceBucket)); err != nil {
			return fmt.Errorf("%w: source deletion fence: %v", ErrReverseMigration, err)
		} else if deletionFence != nil {
			return fmt.Errorf("%w: source deletion fence is active", ErrReverseMigration)
		}
		if drains, err := loadServingDrains(tx.Bucket(servingDrainBucket)); err != nil {
			return fmt.Errorf("%w: source serving drains: %v", ErrReverseMigration, err)
		} else if len(drains) != 0 {
			return fmt.Errorf("%w: source has %d active serving drains", ErrReverseMigration, len(drains))
		}
		control = make(map[string]string, len(reverseControlBuckets))
		for _, name := range reverseControlBuckets {
			digest, err := bucketDigest(tx.Bucket([]byte(name)))
			if err != nil {
				return err
			}
			control[name] = digest
		}
		return nil
	})
	if err != nil {
		return zero, err
	}
	if err := validateHashiCorpReverseStatus(status, entries, domainApplied); err != nil {
		return zero, err
	}
	journalDigest, err := reverseJournalDigest(entries)
	if err != nil {
		return zero, err
	}
	stateBody, err := json.Marshal(status)
	if err != nil {
		return zero, err
	}
	stateDigest := sha256.Sum256(stateBody)
	return HashiCorpReverseCut{
		Format:            hashicorpReverseFormat,
		FormatVersion:     hashicorpReverseVersion,
		SourceEngine:      EngineHashiCorpRaft,
		SourceVersion:     EngineVersionV1,
		ClusterID:         status.ClusterID,
		SourceNodeID:      status.NodeID,
		SourceIncarnation: status.Incarnation,
		SourceEpoch:       status.Epoch,
		Last:              status.Last,
		Committed:         status.Committed,
		Applied:           status.Applied,
		HeadHash:          status.HeadHash,
		EntryCount:        uint64(len(entries)),
		JournalSHA256:     journalDigest,
		DomainApplied:     domainApplied,
		ControlSHA256:     control,
		StateSHA256:       hex.EncodeToString(stateDigest[:]),
	}, nil
}

func validateHashiCorpReverseStatus(status Status, entries []Entry, domainApplied map[string]uint64) error {
	if status.Consensus != string(EngineHashiCorpRaft) {
		return fmt.Errorf("%w: source engine is %q, want %q", ErrReverseMigration, status.Consensus, EngineHashiCorpRaft)
	}
	if status.Version != 1 {
		return fmt.Errorf("%w: unsupported authority state version %d", ErrReverseMigration, status.Version)
	}
	if status.ClusterID == "" || status.NodeID == "" || status.HeadHash == "" {
		return fmt.Errorf("%w: incomplete authority identity", ErrReverseMigration)
	}
	if status.Pending || status.Last != status.Committed || status.Committed != status.Applied {
		return fmt.Errorf("%w: source cut is not stable: last=%d committed=%d applied=%d pending=%v",
			ErrReverseMigration, status.Last, status.Committed, status.Applied, status.Pending)
	}
	if status.Ready || status.Active {
		return fmt.Errorf("%w: source target is still serving: ready=%v active=%v", ErrReverseMigration, status.Ready, status.Active)
	}
	if status.Last == 0 || uint64(len(entries)) != status.Last {
		return fmt.Errorf("%w: journal entry count %d does not match last %d", ErrReverseMigration, len(entries), status.Last)
	}
	if status.Epoch == 0 || status.Incarnation == "" {
		return fmt.Errorf("%w: source cut has incomplete epoch/incarnation", ErrReverseMigration)
	}
	if len(domainApplied) == 0 || len(domainApplied) > hashicorpReverseMaxDomains {
		return fmt.Errorf("%w: source domain set has %d entries", ErrReverseMigration, len(domainApplied))
	}
	previous := ""
	maxima := make(map[string]uint64, len(domainApplied))
	for index, entry := range entries {
		want := uint64(index + 1)
		if entry.Sequence != want {
			return fmt.Errorf("%w: journal sequence %d at position %d", ErrReverseMigration, entry.Sequence, want)
		}
		if entry.Domain == "" || strings.TrimSpace(entry.Domain) != entry.Domain || len(entry.Domain) > 128 {
			return fmt.Errorf("%w: journal sequence %d has an invalid domain", ErrReverseMigration, entry.Sequence)
		}
		if entry.Previous != previous {
			return fmt.Errorf("%w: journal sequence %d breaks the previous hash link", ErrReverseMigration, entry.Sequence)
		}
		if entry.Hash != entryHash(entry) {
			return fmt.Errorf("%w: journal sequence %d hash mismatch", ErrReverseMigration, entry.Sequence)
		}
		if entry.Decision != "commit" && entry.Decision != "abort" {
			return fmt.Errorf("%w: journal sequence %d is not decided: %q", ErrReverseMigration, entry.Sequence, entry.Decision)
		}
		previous = entry.Hash
		if entry.Decision == "commit" && entry.Sequence > maxima[entry.Domain] {
			maxima[entry.Domain] = entry.Sequence
		}
	}
	if previous != status.HeadHash {
		return fmt.Errorf("%w: journal head %s does not match state head %s", ErrReverseMigration, previous, status.HeadHash)
	}
	keys := make([]string, 0, len(domainApplied))
	for domain := range domainApplied {
		keys = append(keys, domain)
	}
	sort.Strings(keys)
	for _, domain := range keys {
		applied := domainApplied[domain]
		if applied == 0 || applied > status.Applied {
			return fmt.Errorf("%w: domain %q applied watermark %d exceeds cut %d", ErrReverseMigration, domain, applied, status.Applied)
		}
		if maxima[domain] != applied {
			return fmt.Errorf("%w: domain %q max committed sequence %d differs from watermark %d",
				ErrReverseMigration, domain, maxima[domain], applied)
		}
	}
	for domain, applied := range maxima {
		if applied != 0 && domainApplied[domain] == 0 {
			return fmt.Errorf("%w: committed domain %q is absent from watermarks", ErrReverseMigration, domain)
		}
	}
	return nil
}

func bucketDigest(bucket *bolt.Bucket) (string, error) {
	if bucket == nil {
		return "absent", nil
	}
	hash := sha256.New()
	var size [8]byte
	if err := bucket.ForEach(func(key, value []byte) error {
		binary.BigEndian.PutUint64(size[:], uint64(len(key)))
		_, _ = hash.Write(size[:])
		_, _ = hash.Write(key)
		binary.BigEndian.PutUint64(size[:], uint64(len(value)))
		_, _ = hash.Write(size[:])
		_, _ = hash.Write(value)
		return nil
	}); err != nil {
		return "", err
	}
	return hex.EncodeToString(hash.Sum(nil)), nil
}

func reverseJournalDigest(entries []Entry) (string, error) {
	hash := sha256.New()
	var size [8]byte
	for _, entry := range entries {
		body, err := json.Marshal(entry)
		if err != nil {
			return "", err
		}
		binary.BigEndian.PutUint64(size[:], uint64(len(body)))
		_, _ = hash.Write(size[:])
		_, _ = hash.Write(body)
	}
	return hex.EncodeToString(hash.Sum(nil)), nil
}

// PrepareHashiCorpWeightedGenesis publishes one new weighted Authority
// directory from a stopped HashiCorp target export. It never copies native
// domains: the destination contains only the converted journal, the weighted
// engine marker, fresh weighted Raft state and a reverse manifest. The caller
// must open empty native databases and let weighted replay rebuild the cut.
func PrepareHashiCorpWeightedGenesis(source io.Reader, destination string, opts HashiCorpWeightedGenesisOptions) (HashiCorpReverseManifest, error) {
	var zero HashiCorpReverseManifest
	if source == nil {
		return zero, fmt.Errorf("%w: source export is required", ErrReverseMigration)
	}
	body, err := io.ReadAll(io.LimitReader(source, MaxSnapshotBytes+1))
	if err != nil {
		return zero, err
	}
	if int64(len(body)) == 0 || int64(len(body)) > MaxSnapshotBytes {
		return zero, fmt.Errorf("%w: source export size is invalid", ErrReverseMigration)
	}
	cut, err := InspectHashiCorpReverseCut(bytes.NewReader(body))
	if err != nil {
		return zero, err
	}
	return prepareHashiCorpWeightedGenesisCut(bytes.NewReader(body), cut, destination, opts)
}

func prepareHashiCorpWeightedGenesisCut(source io.Reader, cut HashiCorpReverseCut, destination string, opts HashiCorpWeightedGenesisOptions) (HashiCorpReverseManifest, error) {
	var zero HashiCorpReverseManifest
	if destination == "" || !filepath.IsAbs(destination) {
		return zero, fmt.Errorf("%w: destination must be an absolute path", ErrReverseMigration)
	}
	if opts.NodeID == "" || opts.PeerNodeID == "" || opts.Incarnation == "" || opts.Epoch == 0 || opts.RaftClusterID == "" {
		return zero, fmt.Errorf("%w: destination identity and Raft cluster are required", ErrReverseMigration)
	}
	if len(opts.NodeID) > hashicorpReverseMaxIdentity || len(opts.PeerNodeID) > hashicorpReverseMaxIdentity ||
		len(opts.Incarnation) > hashicorpReverseMaxIdentity || len(opts.RaftClusterID) > hashicorpReverseMaxIdentity {
		return zero, fmt.Errorf("%w: destination identity is too long", ErrReverseMigration)
	}
	if opts.NodeID == opts.PeerNodeID {
		return zero, fmt.Errorf("%w: destination node and peer identity must differ", ErrReverseMigration)
	}
	if opts.ClusterID != "" && opts.ClusterID != cut.ClusterID {
		return zero, fmt.Errorf("%w: destination cluster %q differs from source %q", ErrReverseMigration, opts.ClusterID, cut.ClusterID)
	}
	if opts.Epoch <= cut.SourceEpoch || opts.Incarnation == cut.SourceIncarnation {
		return zero, fmt.Errorf("%w: destination requires a new epoch and incarnation", ErrReverseMigration)
	}
	if _, err := os.Lstat(destination); !errors.Is(err, os.ErrNotExist) {
		if err == nil {
			return zero, fmt.Errorf("%w: destination already exists", ErrReverseMigration)
		}
		return zero, err
	}
	parent := filepath.Dir(destination)
	if err := os.MkdirAll(parent, 0700); err != nil {
		return zero, err
	}

	// The staging directory is created exclusively under the final parent and
	// removed on every failure. The published name is created only by rename
	// after every artifact is durable.
	stage, err := os.MkdirTemp(parent, filepath.Base(destination)+hashicorpReverseStagingTag)
	if err != nil {
		return zero, err
	}
	complete := false
	defer func() {
		if !complete {
			_ = os.RemoveAll(stage)
		}
	}()
	if err := rejectHashiCorpStatePathSymlinks(stage); err != nil {
		return zero, err
	}

	sourceBody, err := io.ReadAll(io.LimitReader(source, MaxSnapshotBytes+1))
	if err != nil {
		return zero, err
	}
	if int64(len(sourceBody)) == 0 || int64(len(sourceBody)) > MaxSnapshotBytes {
		return zero, fmt.Errorf("%w: source export size is invalid", ErrReverseMigration)
	}
	converted, err := convertHashiCorpReverseDB(sourceBody, stage, cut, opts)
	if err != nil {
		return zero, err
	}
	if err := os.Rename(converted, filepath.Join(stage, filename)); err != nil {
		return zero, err
	}
	if err := utils.SyncDir(stage); err != nil {
		return zero, err
	}
	if err := writeEngineIdentity(stage, engineIdentityFor(weightedConsensusEngine), nil); err != nil {
		return zero, err
	}

	raftConfig := raft.Config{
		Directory:       filepath.Join(stage, "raft"),
		ClusterID:       opts.RaftClusterID,
		NodeID:          opts.NodeID,
		Members:         append([]raft.Member(nil), opts.Members...),
		MaxBatchEntries: opts.MaxBatchEntries,
		MaxBatchBytes:   opts.MaxBatchBytes,
		MaxEntryBytes:   opts.MaxEntryBytes,
	}
	convertedBody, err := os.ReadFile(filepath.Join(stage, filename))
	if err != nil {
		return zero, err
	}
	if err := InitializeWeightedRaftFromAuthority(raftConfig, bytes.NewReader(convertedBody)); err != nil {
		return zero, fmt.Errorf("%w: weighted genesis: %v", ErrReverseMigration, err)
	}
	members := make([]string, 0, len(opts.Members))
	for _, member := range opts.Members {
		if member.ID == "" {
			return zero, fmt.Errorf("%w: destination member identity is empty", ErrReverseMigration)
		}
		members = append(members, member.ID)
	}
	sort.Strings(members)
	manifest := HashiCorpReverseManifest{
		Format:        hashicorpReverseFormat,
		FormatVersion: hashicorpReverseVersion,
		Cut:           cut,
		Destination: ReverseDestination{
			ClusterID: cut.ClusterID, NodeID: opts.NodeID, PeerNodeID: opts.PeerNodeID,
			Incarnation: opts.Incarnation, Epoch: opts.Epoch, RaftClusterID: opts.RaftClusterID,
			Members: members,
		},
		CreatedAt: time.Now().UTC().Format(time.RFC3339),
		Options: ReverseGenesisOptions{
			MaxBatchEntries: opts.MaxBatchEntries, MaxBatchBytes: opts.MaxBatchBytes, MaxEntryBytes: opts.MaxEntryBytes,
		},
	}
	if err := sealHashiCorpReverseManifest(&manifest); err != nil {
		return zero, err
	}
	body, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return zero, err
	}
	body = append(body, '\n')
	manifestPath := filepath.Join(stage, hashicorpReverseManifest)
	file, err := os.OpenFile(manifestPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return zero, err
	}
	_, writeErr := file.Write(body)
	if writeErr == nil {
		writeErr = file.Sync()
	}
	writeErr = errors.Join(writeErr, file.Close())
	if writeErr != nil {
		return zero, writeErr
	}
	if err := utils.SyncDir(stage); err != nil {
		return zero, err
	}
	if err := os.Rename(stage, destination); err != nil {
		return zero, err
	}
	if err := utils.SyncDir(parent); err != nil {
		return zero, err
	}
	complete = true
	return manifest, nil
}

func convertHashiCorpReverseDB(source []byte, stage string, cut HashiCorpReverseCut, opts HashiCorpWeightedGenesisOptions) (string, error) {
	path := filepath.Join(stage, hashicorpReverseDBTemp)
	if err := os.WriteFile(path, source, 0600); err != nil {
		return "", err
	}
	db, err := bolt.Open(path, 0600, &bolt.Options{Timeout: time.Second})
	if err != nil {
		return "", err
	}
	err = db.Update(func(tx *bolt.Tx) error {
		state := tx.Bucket(stateBucket)
		if state == nil {
			return fmt.Errorf("%w: authority state bucket disappeared", ErrReverseMigration)
		}
		var status Status
		if err := json.Unmarshal(state.Get(stateKey), &status); err != nil {
			return err
		}
		if status.HeadHash != cut.HeadHash || status.Last != cut.Last || status.Applied != cut.Applied {
			return fmt.Errorf("%w: source cut changed during conversion", ErrReverseMigration)
		}
		status.NodeID = opts.NodeID
		status.PeerNodeID = opts.PeerNodeID
		status.Incarnation = opts.Incarnation
		status.Epoch = opts.Epoch
		status.Role = Follower
		status.Ready = false
		status.Active = false
		status.Pending = false
		status.FenceID = ""
		status.Consensus = string(EngineWeightedRaft)
		status.Term = 0
		status.LeaderID = ""
		status.Activation = 0
		status.VotingReady = false
		if err := putState(tx, status); err != nil {
			return err
		}
		for _, name := range reverseControlBuckets {
			if bucket := tx.Bucket([]byte(name)); bucket != nil {
				if err := tx.DeleteBucket([]byte(name)); err != nil {
					return err
				}
			}
		}
		return nil
	})
	if err == nil {
		err = db.Sync()
	}
	err = errors.Join(err, db.Close())
	if err != nil {
		return "", err
	}
	if err := utils.SyncDir(stage); err != nil {
		return "", err
	}
	return path, nil
}

func sealHashiCorpReverseManifest(manifest *HashiCorpReverseManifest) error {
	if manifest == nil {
		return errors.New("reverse manifest is nil")
	}
	manifest.Digest = ""
	body, err := json.Marshal(manifest)
	if err != nil {
		return err
	}
	digest := sha256.Sum256(body)
	manifest.Digest = hex.EncodeToString(digest[:])
	return nil
}

// ValidateHashiCorpReverseManifest re-reads a published manifest and checks
// its canonical digest and cut invariants. It does not prove native replay or
// serving readiness.
func ValidateHashiCorpReverseManifest(path string, manifest HashiCorpReverseManifest) error {
	body, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	var decoded HashiCorpReverseManifest
	if err := json.Unmarshal(body, &decoded); err != nil {
		return err
	}
	fileDigest := decoded.Digest
	if err := sealHashiCorpReverseManifest(&decoded); err != nil {
		return err
	}
	if decoded.Digest != fileDigest {
		return fmt.Errorf("%w: manifest bytes do not match their digest", ErrReverseMigration)
	}
	want := manifest
	if err := sealHashiCorpReverseManifest(&want); err != nil {
		return err
	}
	if decoded.Format != hashicorpReverseFormat || decoded.FormatVersion != hashicorpReverseVersion || decoded.Digest != want.Digest {
		return fmt.Errorf("%w: manifest format or digest differs", ErrReverseMigration)
	}
	if decoded.Cut.Format != hashicorpReverseFormat || decoded.Cut.FormatVersion != hashicorpReverseVersion ||
		decoded.Cut.SourceEngine != EngineHashiCorpRaft || decoded.Cut.SourceVersion != EngineVersionV1 {
		return fmt.Errorf("%w: manifest cut format is unsupported", ErrReverseMigration)
	}
	if decoded.Cut.ClusterID == "" || decoded.Cut.Last != decoded.Cut.Committed || decoded.Cut.Committed != decoded.Cut.Applied ||
		decoded.Cut.HeadHash == "" || decoded.Cut.EntryCount != decoded.Cut.Last || decoded.Cut.Last == 0 {
		return fmt.Errorf("%w: manifest cut is not stable", ErrReverseMigration)
	}
	if decoded.Destination.ClusterID != decoded.Cut.ClusterID || decoded.Destination.NodeID == "" ||
		decoded.Destination.PeerNodeID == "" || decoded.Destination.Incarnation == "" || decoded.Destination.Epoch <= decoded.Cut.SourceEpoch ||
		decoded.Destination.RaftClusterID == "" {
		return fmt.Errorf("%w: manifest destination identity is incomplete", ErrReverseMigration)
	}
	return nil
}
