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
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/lfhy/compactfs/utils"
	"github.com/lfhy/compactfs/utils/raft"
	bolt "go.etcd.io/bbolt"
)

const (
	hashicorpReverseFormat      = "compactfs-authority-hashicorp-reverse"
	hashicorpReverseVersion     = uint32(2)
	hashicorpReverseManifest    = "authority-reverse-genesis.json"
	hashicorpReverseDBTemp      = ".authority-reverse.db"
	hashicorpReverseStagingTag  = ".authority-reverse-staging-"
	hashicorpReverseMaxEntries  = 4_000_000
	hashicorpReverseMaxControl  = 8
	hashicorpReverseMaxDomains  = 64
	hashicorpReverseMaxIdentity = 128
	hashicorpReverseMaxManifest = 4 << 20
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
	SourcePeerNodeID  string            `json:"source_peer_node_id"`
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
	ClusterID     string        `json:"cluster_id"`
	NodeID        string        `json:"node_id"`
	PeerNodeID    string        `json:"peer_node_id"`
	Incarnation   string        `json:"incarnation"`
	Epoch         uint64        `json:"epoch"`
	RaftClusterID string        `json:"raft_cluster_id"`
	Members       []raft.Member `json:"members,omitempty"`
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

func inspectHashiCorpReverseBytes(source []byte) (HashiCorpReverseCut, error) {
	if len(source) == 0 || int64(len(source)) > MaxSnapshotBytes {
		return HashiCorpReverseCut{}, fmt.Errorf("%w: source export size is invalid", ErrReverseMigration)
	}
	return InspectHashiCorpReverseCut(bytes.NewReader(source))
}

// PrepareHashiCorpWeightedGenesisFile is the operator-facing file variant of
// PrepareHashiCorpWeightedGenesis. It opens the source with the same bounded,
// regular-file, non-symlink checks used by the other offline Authority tools,
// reads that descriptor once, and converts the resulting immutable bytes. The
// caller must still have stopped all target processes before invoking it.
func PrepareHashiCorpWeightedGenesisFile(sourcePath, destination string, opts HashiCorpWeightedGenesisOptions) (HashiCorpReverseManifest, error) {
	var zero HashiCorpReverseManifest
	sourcePath, err := filepath.Abs(sourcePath)
	if err != nil {
		return zero, err
	}
	body, err := readHashiCorpRegularFile(sourcePath, MaxSnapshotBytes)
	if err != nil {
		return zero, fmt.Errorf("%w: read source authority export: %v", ErrReverseMigration, err)
	}
	return prepareHashiCorpWeightedGenesisBytes(body, destination, opts)
}

func inspectHashiCorpReverseFile(path string) (HashiCorpReverseCut, error) {
	return inspectReverseAuthorityFile(path, EngineHashiCorpRaft)
}

func inspectReverseAuthorityFile(path string, wantEngine EngineID) (HashiCorpReverseCut, error) {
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
	if err := validateReverseStatus(status, entries, domainApplied, wantEngine); err != nil {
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
		SourceEngine:      wantEngine,
		SourceVersion:     EngineVersionV1,
		ClusterID:         status.ClusterID,
		SourceNodeID:      status.NodeID,
		SourcePeerNodeID:  status.PeerNodeID,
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

func validateReverseStatus(status Status, entries []Entry, domainApplied map[string]uint64, wantEngine EngineID) error {
	if status.Consensus != string(wantEngine) {
		return fmt.Errorf("%w: source engine is %q, want %q", ErrReverseMigration, status.Consensus, wantEngine)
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
	return prepareHashiCorpWeightedGenesisBytes(body, destination, opts)
}

func prepareHashiCorpWeightedGenesisBytes(source []byte, destination string, opts HashiCorpWeightedGenesisOptions) (HashiCorpReverseManifest, error) {
	var zero HashiCorpReverseManifest
	cut, err := inspectHashiCorpReverseBytes(source)
	if err != nil {
		return zero, err
	}
	if destination == "" || !filepath.IsAbs(destination) {
		return zero, fmt.Errorf("%w: destination must be an absolute path", ErrReverseMigration)
	}
	if err := rejectAuthorityMigrationPathSymlinks(destination); err != nil {
		return zero, fmt.Errorf("%w: destination path: %v", ErrReverseMigration, err)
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
	members, err := normalizeReverseMembers(opts.Members)
	if err != nil {
		return zero, err
	}
	if len(members) == 0 {
		members = []raft.Member{{ID: opts.NodeID, Weight: 1, Priority: 100}}
	}
	if len(members) != 0 && !reverseMemberPresent(members, opts.NodeID) {
		return zero, fmt.Errorf("%w: destination node %q is absent from the Raft members", ErrReverseMigration, opts.NodeID)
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

	// The staging directory is deterministic for this exact journal so a blind
	// retry after SIGKILL fails closed instead of accumulating hidden partial
	// conversions. The operator archives residue before retrying. The published
	// name is created only by rename after every artifact is durable.
	stage := destination + hashicorpReverseStagingTag + cut.JournalSHA256[:16]
	if info, stageErr := os.Lstat(stage); stageErr == nil {
		return zero, fmt.Errorf("%w: staging directory already exists (%s)", ErrReverseMigration, info.Mode())
	} else if !errors.Is(stageErr, os.ErrNotExist) {
		return zero, fmt.Errorf("%w: inspect staging directory: %v", ErrReverseMigration, stageErr)
	}
	if err := os.Mkdir(stage, 0700); err != nil {
		return zero, fmt.Errorf("%w: create staging directory: %v", ErrReverseMigration, err)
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

	converted, err := convertHashiCorpReverseDB(source, stage, cut, opts)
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
		Members:         append([]raft.Member(nil), members...),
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
	manifest := HashiCorpReverseManifest{
		Format:        hashicorpReverseFormat,
		FormatVersion: hashicorpReverseVersion,
		Cut:           cut,
		Destination: ReverseDestination{
			ClusterID: cut.ClusterID, NodeID: opts.NodeID, PeerNodeID: opts.PeerNodeID,
			Incarnation: opts.Incarnation, Epoch: opts.Epoch, RaftClusterID: opts.RaftClusterID,
			Members: append([]raft.Member(nil), members...),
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

func normalizeReverseMembers(members []raft.Member) ([]raft.Member, error) {
	normalized := append([]raft.Member(nil), members...)
	sort.Slice(normalized, func(i, j int) bool { return normalized[i].ID < normalized[j].ID })
	var totalWeight uint64
	for index, member := range normalized {
		if member.ID == "" || strings.TrimSpace(member.ID) != member.ID || len(member.ID) > hashicorpReverseMaxIdentity {
			return nil, fmt.Errorf("%w: destination member identity is invalid", ErrReverseMigration)
		}
		if index != 0 && normalized[index-1].ID == member.ID {
			return nil, fmt.Errorf("%w: duplicate destination member %q", ErrReverseMigration, member.ID)
		}
		if ^uint64(0)-totalWeight < member.Weight {
			return nil, fmt.Errorf("%w: destination member weight overflows", ErrReverseMigration)
		}
		totalWeight += member.Weight
	}
	if len(normalized) != 0 && totalWeight == 0 {
		return nil, fmt.Errorf("%w: destination Raft group has no voting weight", ErrReverseMigration)
	}
	return normalized, nil
}

func reverseMemberPresent(members []raft.Member, id string) bool {
	index := sort.Search(len(members), func(index int) bool { return members[index].ID >= id })
	return index < len(members) && members[index].ID == id
}

// ValidateHashiCorpReverseManifest re-reads a published manifest and checks
// its canonical digest and cut invariants. It does not prove native replay or
// serving readiness.
func ValidateHashiCorpReverseManifest(path string, manifest HashiCorpReverseManifest) error {
	decoded, err := readHashiCorpReverseManifest(path)
	if err != nil {
		return err
	}
	want := manifest
	if err := sealHashiCorpReverseManifest(&want); err != nil {
		return err
	}
	if err := validateHashiCorpReverseManifest(&want); err != nil {
		return err
	}
	if decoded.Digest != want.Digest {
		return fmt.Errorf("%w: manifest format or digest differs", ErrReverseMigration)
	}
	return nil
}

func readHashiCorpReverseManifest(path string) (HashiCorpReverseManifest, error) {
	var zero HashiCorpReverseManifest
	body, err := readHashiCorpRegularFile(path, hashicorpReverseMaxManifest)
	if err != nil {
		return zero, err
	}
	decoder := json.NewDecoder(bytes.NewReader(body))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&zero); err != nil {
		return zero, fmt.Errorf("%w: decode manifest: %v", ErrReverseMigration, err)
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return zero, fmt.Errorf("%w: manifest has trailing data", ErrReverseMigration)
	}
	fileDigest := zero.Digest
	if err := sealHashiCorpReverseManifest(&zero); err != nil {
		return zero, err
	}
	if zero.Digest != fileDigest {
		return zero, fmt.Errorf("%w: manifest bytes do not match their digest", ErrReverseMigration)
	}
	if err := validateHashiCorpReverseManifest(&zero); err != nil {
		return zero, err
	}
	return zero, nil
}

func validateHashiCorpReverseManifest(manifest *HashiCorpReverseManifest) error {
	if manifest == nil {
		return errors.New("reverse manifest is nil")
	}
	if manifest.Format != hashicorpReverseFormat || manifest.FormatVersion != hashicorpReverseVersion ||
		!reverseHex(manifest.Digest, 32) {
		return fmt.Errorf("%w: manifest format or digest is unsupported", ErrReverseMigration)
	}
	cut := manifest.Cut
	if cut.Format != hashicorpReverseFormat || cut.FormatVersion != hashicorpReverseVersion ||
		cut.SourceEngine != EngineHashiCorpRaft || cut.SourceVersion != EngineVersionV1 {
		return fmt.Errorf("%w: manifest cut format is unsupported", ErrReverseMigration)
	}
	if cut.ClusterID == "" || len(cut.ClusterID) > hashicorpReverseMaxIdentity ||
		cut.SourceNodeID == "" || cut.SourcePeerNodeID == "" || cut.SourceNodeID == cut.SourcePeerNodeID ||
		len(cut.SourceNodeID) > hashicorpReverseMaxIdentity || len(cut.SourcePeerNodeID) > hashicorpReverseMaxIdentity ||
		cut.SourceIncarnation == "" || len(cut.SourceIncarnation) > hashicorpReverseMaxIdentity ||
		cut.SourceEpoch == 0 {
		return fmt.Errorf("%w: manifest source identity is incomplete", ErrReverseMigration)
	}
	if cut.Last == 0 || cut.Last != cut.Committed || cut.Committed != cut.Applied ||
		cut.EntryCount != cut.Last || !reverseHex(cut.HeadHash, 16) || !reverseHex(cut.JournalSHA256, 32) ||
		!reverseHex(cut.StateSHA256, 32) {
		return fmt.Errorf("%w: manifest cut is not stable", ErrReverseMigration)
	}
	if len(cut.DomainApplied) == 0 || len(cut.DomainApplied) > hashicorpReverseMaxDomains {
		return fmt.Errorf("%w: manifest domain watermarks are invalid", ErrReverseMigration)
	}
	for domain, applied := range cut.DomainApplied {
		if domain == "" || len(domain) > hashicorpReverseMaxIdentity || applied == 0 || applied > cut.Applied {
			return fmt.Errorf("%w: manifest domain watermark is invalid", ErrReverseMigration)
		}
	}
	if len(cut.ControlSHA256) != len(reverseControlBuckets) {
		return fmt.Errorf("%w: manifest control digest set is incomplete", ErrReverseMigration)
	}
	for _, name := range reverseControlBuckets {
		digest, present := cut.ControlSHA256[name]
		if !present || (digest != "absent" && !reverseHex(digest, 32)) {
			return fmt.Errorf("%w: manifest control digest %q is invalid", ErrReverseMigration, name)
		}
	}
	destination := manifest.Destination
	if destination.ClusterID != cut.ClusterID || destination.NodeID == "" || destination.PeerNodeID == "" ||
		destination.NodeID == destination.PeerNodeID || destination.Incarnation == "" || destination.Incarnation == cut.SourceIncarnation ||
		destination.Epoch <= cut.SourceEpoch || destination.RaftClusterID == "" ||
		len(destination.NodeID) > hashicorpReverseMaxIdentity || len(destination.PeerNodeID) > hashicorpReverseMaxIdentity ||
		len(destination.Incarnation) > hashicorpReverseMaxIdentity || len(destination.RaftClusterID) > hashicorpReverseMaxIdentity {
		return fmt.Errorf("%w: manifest destination identity is incomplete", ErrReverseMigration)
	}
	members, err := normalizeReverseMembers(destination.Members)
	if err != nil {
		return err
	}
	if len(members) == 0 || !slices.Equal(members, destination.Members) || !reverseMemberPresent(members, destination.NodeID) {
		return fmt.Errorf("%w: manifest destination members are invalid", ErrReverseMigration)
	}
	if manifest.Options.MaxBatchEntries < 0 || manifest.Options.MaxBatchBytes < 0 || manifest.Options.MaxEntryBytes < 0 {
		return fmt.Errorf("%w: manifest batch limits are negative", ErrReverseMigration)
	}
	if _, err := time.Parse(time.RFC3339, manifest.CreatedAt); err != nil {
		return fmt.Errorf("%w: manifest creation time is invalid", ErrReverseMigration)
	}
	return nil
}

func reverseHex(value string, bytes int) bool {
	if len(value) != bytes*2 {
		return false
	}
	decoded, err := hex.DecodeString(value)
	return err == nil && hex.EncodeToString(decoded) == value
}

// ValidatePreparedHashiCorpReverseGenesis re-reads a stopped, prepared
// destination without starting it. It binds the weighted engine marker,
// converted journal/cut, domain watermarks and durable weighted Raft identity
// to the published manifest. It deliberately does not replay native domains or
// prove that native files match the cut.
func ValidatePreparedHashiCorpReverseGenesis(directory string) (HashiCorpReverseManifest, error) {
	directory, err := filepath.Abs(directory)
	if err != nil {
		return HashiCorpReverseManifest{}, err
	}
	if err := rejectAuthorityMigrationPathSymlinks(directory); err != nil {
		return HashiCorpReverseManifest{}, fmt.Errorf("%w: destination path: %v", ErrReverseMigration, err)
	}
	release, err := lockAuthorityEngineDirectory(directory)
	if err != nil {
		return HashiCorpReverseManifest{}, fmt.Errorf("%w: %v", ErrReverseMigration, err)
	}
	defer release()
	return validatePreparedHashiCorpReverseGenesisLocked(directory)
}

func validatePreparedHashiCorpReverseGenesisLocked(directory string) (HashiCorpReverseManifest, error) {
	var zero HashiCorpReverseManifest
	manifest, err := readHashiCorpReverseManifest(filepath.Join(directory, hashicorpReverseManifest))
	if err != nil {
		return zero, err
	}
	identity, exists, err := readEngineIdentity(directory)
	if err != nil {
		return zero, err
	}
	if !exists {
		return zero, fmt.Errorf("%w: destination engine marker is missing", ErrReverseMigration)
	}
	source, err := identity.consensusEngine()
	if err != nil {
		return zero, err
	}
	if source != weightedConsensusEngine {
		return zero, fmt.Errorf("%w: destination engine marker is %s/v%d", ErrReverseMigration, source.ID, source.Version)
	}
	prepared, err := inspectReverseAuthorityFile(filepath.Join(directory, filename), EngineWeightedRaft)
	if err != nil {
		return zero, err
	}
	cut := manifest.Cut
	if prepared.ClusterID != cut.ClusterID || prepared.SourceNodeID != manifest.Destination.NodeID ||
		prepared.SourcePeerNodeID != manifest.Destination.PeerNodeID || prepared.SourceIncarnation != manifest.Destination.Incarnation ||
		prepared.SourceEpoch != manifest.Destination.Epoch || prepared.Last != cut.Last ||
		prepared.Committed != cut.Committed || prepared.Applied != cut.Applied || prepared.HeadHash != cut.HeadHash ||
		prepared.EntryCount != cut.EntryCount || prepared.JournalSHA256 != cut.JournalSHA256 ||
		!slices.Equal(domainAppliedKeys(prepared.DomainApplied), domainAppliedKeys(cut.DomainApplied)) {
		return zero, fmt.Errorf("%w: prepared destination cut differs from manifest", ErrReverseMigration)
	}
	for domain, applied := range cut.DomainApplied {
		if prepared.DomainApplied[domain] != applied {
			return zero, fmt.Errorf("%w: prepared domain %q watermark differs", ErrReverseMigration, domain)
		}
	}
	for _, name := range reverseControlBuckets {
		if prepared.ControlSHA256[name] != "absent" {
			return zero, fmt.Errorf("%w: prepared destination retained control bucket %q", ErrReverseMigration, name)
		}
	}
	durable, err := raft.InspectDurableConfig(filepath.Join(directory, "raft"))
	if err != nil {
		return zero, fmt.Errorf("%w: inspect destination Raft: %v", ErrReverseMigration, err)
	}
	if durable.ClusterID != manifest.Destination.RaftClusterID || durable.NodeID != manifest.Destination.NodeID ||
		durable.Commit != cut.Last {
		return zero, fmt.Errorf("%w: destination Raft identity or commit differs", ErrReverseMigration)
	}
	if err := raft.ValidateConfigHash(manifest.Destination.RaftClusterID, manifest.Destination.Members, durable.ConfigHash); err != nil {
		return zero, fmt.Errorf("%w: destination Raft members differ: %v", ErrReverseMigration, err)
	}
	return manifest, nil
}

func domainAppliedKeys(values map[string]uint64) []string {
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

// QuarantineHashiCorpReverseGenesis moves one validated, stopped reverse
// destination to a new quarantine path in the same filesystem. It never
// deletes or rewrites either directory and fails closed when the quarantine
// path already exists.
func QuarantineHashiCorpReverseGenesis(destinationDirectory, quarantineDirectory string) (HashiCorpReverseManifest, error) {
	var zero HashiCorpReverseManifest
	destinationDirectory, err := filepath.Abs(destinationDirectory)
	if err != nil {
		return zero, err
	}
	quarantineDirectory, err = filepath.Abs(quarantineDirectory)
	if err != nil {
		return zero, err
	}
	if err := validateAuthorityMigrationPaths("destination", destinationDirectory, "quarantine", quarantineDirectory); err != nil {
		return zero, fmt.Errorf("%w: %v", ErrReverseMigration, err)
	}
	release, err := lockAuthorityEngineDirectory(destinationDirectory)
	if err != nil {
		return zero, fmt.Errorf("%w: %v", ErrReverseMigration, err)
	}
	defer release()
	manifest, err := validatePreparedHashiCorpReverseGenesisLocked(destinationDirectory)
	if err != nil {
		return zero, err
	}
	if info, statErr := os.Lstat(quarantineDirectory); statErr == nil {
		return zero, fmt.Errorf("%w: quarantine directory already exists (%s)", ErrReverseMigration, info.Mode())
	} else if !errors.Is(statErr, os.ErrNotExist) {
		return zero, fmt.Errorf("%w: inspect quarantine directory: %v", ErrReverseMigration, statErr)
	}
	parent := filepath.Dir(quarantineDirectory)
	if err := os.MkdirAll(parent, 0700); err != nil {
		return zero, err
	}
	if err := os.Rename(destinationDirectory, quarantineDirectory); err != nil {
		return zero, fmt.Errorf("%w: quarantine reverse destination: %v", ErrReverseMigration, err)
	}
	if err := utils.SyncDir(parent); err != nil {
		return zero, fmt.Errorf("%w: sync quarantine parent: %v", ErrReverseMigration, err)
	}
	return manifest, nil
}

// ValidateQuarantinedHashiCorpReverseGenesis verifies a destination after the
// single quarantine rename. It does not restore or delete the artifact.
func ValidateQuarantinedHashiCorpReverseGenesis(quarantineDirectory string) (HashiCorpReverseManifest, error) {
	quarantineDirectory, err := filepath.Abs(quarantineDirectory)
	if err != nil {
		return HashiCorpReverseManifest{}, err
	}
	if err := rejectAuthorityMigrationPathSymlinks(quarantineDirectory); err != nil {
		return HashiCorpReverseManifest{}, fmt.Errorf("%w: quarantine path: %v", ErrReverseMigration, err)
	}
	release, err := lockAuthorityEngineDirectory(quarantineDirectory)
	if err != nil {
		return HashiCorpReverseManifest{}, fmt.Errorf("%w: %v", ErrReverseMigration, err)
	}
	defer release()
	return validatePreparedHashiCorpReverseGenesisLocked(quarantineDirectory)
}
