//go:build linux

package replica

// This file is test infrastructure for an externally-owned dm-flakey device.
// It changes no production behavior and skips unless the block-fault runner
// explicitly provides CPFS_AUTHORITY_BLOCK_FAULT_MOUNT. The runner, not this
// test, owns the mount, loop, dm table, process crash and cold device reset.

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
	clustermeta "github.com/lfhy/compactfs/fs/cluster/authority"
	fsformat "github.com/lfhy/compactfs/fs/format"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/utils/raft"
)

const (
	authorityBlockFaultFormat       = "compactfs-authority-block-fault-test-v1"
	authorityBlockFaultEventLimit   = 1 << 20
	authorityBlockFaultDefaultDelay = 2 * time.Minute
	authorityBlockFaultMaxDelay     = 5 * time.Minute
	authorityBlockProbeTimeout      = 30 * time.Second
)

var (
	authorityBlockFaultTokenRE = regexp.MustCompile(`^[0-9a-f]{32}$`)
	authorityBlockFaultEventRE = regexp.MustCompile(`^[a-z][a-z0-9-]*$`)
	authorityBlockHashRE       = regexp.MustCompile(`^[0-9a-f]{32}$`)
)

type authorityBlockFaultConfig struct {
	mount     string
	root      string
	coord     string
	token     string
	mapper    string
	caseName  string
	scenario  string
	phase     string
	timeout   time.Duration
	baseline  string
	operation string
	cold      string
	armed     string
	restored  string
	complete  string
}

type authorityBlockFaultEvent struct {
	Format   string `json:"format"`
	Event    string `json:"event"`
	Token    string `json:"token"`
	Case     string `json:"case"`
	Scenario string `json:"scenario"`
}

type authorityBlockLookup struct {
	Present bool   `json:"present"`
	Inode   uint64 `json:"inode,omitempty"`
	Kind    uint8  `json:"kind,omitempty"`
	Nlink   uint32 `json:"nlink,omitempty"`
	Error   string `json:"error,omitempty"`
}

type authorityBlockDomainSummary struct {
	Version int    `json:"version"`
	Domain  string `json:"domain"`
	Applied uint64 `json:"applied"`
	Bytes   int64  `json:"bytes"`
	SHA256  string `json:"sha256"`
}

type authorityBlockSnapshotSummary struct {
	Source            string                        `json:"source,omitempty"`
	Generation        uint64                        `json:"generation"`
	LastIncludedIndex uint64                        `json:"last_included_index"`
	LastIncludedTerm  uint64                        `json:"last_included_term"`
	Commit            uint64                        `json:"commit"`
	Applied           uint64                        `json:"applied"`
	PayloadBytes      int64                         `json:"payload_bytes"`
	PayloadSHA256     string                        `json:"payload_sha256"`
	AuthorityApplied  uint64                        `json:"authority_applied"`
	AuthorityHeadHash string                        `json:"authority_head_hash,omitempty"`
	JournalEntries    int                           `json:"journal_entries"`
	JournalBytes      int64                         `json:"journal_bytes"`
	JournalSHA256     string                        `json:"journal_sha256"`
	JournalFirst      uint64                        `json:"journal_first_sequence"`
	JournalLast       uint64                        `json:"journal_last_sequence"`
	JournalLastHash   string                        `json:"journal_last_hash"`
	DomainSetSHA256   string                        `json:"domain_set_sha256"`
	Domains           []authorityBlockDomainSummary `json:"domains"`
}

// authorityBlockNamespaceDigest summarizes the complete semantic namespace,
// not only a few sampled names. Opaque names and bytes are base64-encoded so
// JSON cannot replace invalid UTF-8 or omit xattrs; slices are sorted before
// hashing so a process restart cannot change the digest.
type authorityBlockNamespaceDigest struct {
	Bytes     int64                         `json:"bytes"`
	SHA256    string                        `json:"sha256"`
	Version   int                           `json:"version"`
	NextInode uint64                        `json:"next_inode"`
	Entries   authorityBlockDigestComponent `json:"entries"`
	Dentries  authorityBlockDigestComponent `json:"dentries"`
	Chunks    authorityBlockDigestComponent `json:"chunks"`
	Xattrs    authorityBlockDigestComponent `json:"xattrs"`
}

type authorityBlockDigestComponent struct {
	Bytes  int64  `json:"bytes"`
	SHA256 string `json:"sha256"`
}

type authorityBlockDigestChunkOwner struct {
	Inode uint64                    `json:"inode"`
	Index int                       `json:"index"`
	Chunk authorityBlockDigestChunk `json:"chunk"`
}

type authorityBlockDigestXattrOwner struct {
	Inode uint64                    `json:"inode"`
	Xattr authorityBlockDigestXattr `json:"xattr"`
}

type authorityBlockDigestChunk struct {
	Hash         string `json:"hash"`
	RawSize      int64  `json:"raw_size"`
	StoredSize   int64  `json:"stored_size"`
	Codec        string `json:"codec"`
	ContentType  string `json:"content_type"`
	DataVolumeID string `json:"data_volume_id"`
	EncodedHash  string `json:"encoded_hash"`
	Manifest     string `json:"manifest_base64"`
}

type authorityBlockDigestXattr struct {
	Name  string `json:"name_base64"`
	Value string `json:"value_base64"`
}

type authorityBlockDigestEntry struct {
	Inode         uint64                      `json:"inode"`
	Parent        uint64                      `json:"parent"`
	Name          string                      `json:"name_base64"`
	SymlinkTarget string                      `json:"symlink_target_base64"`
	Kind          uint8                       `json:"kind"`
	Rdev          uint32                      `json:"rdev"`
	Nlink         uint32                      `json:"nlink"`
	Mode          uint32                      `json:"mode"`
	UID           uint32                      `json:"uid"`
	GID           uint32                      `json:"gid"`
	Size          int64                       `json:"size"`
	ModTime       int64                       `json:"mod_time_unix_nano"`
	AccessTime    int64                       `json:"access_time_unix_nano"`
	ChangeTime    int64                       `json:"change_time_unix_nano"`
	Chunks        []authorityBlockDigestChunk `json:"chunks"`
	Xattrs        []authorityBlockDigestXattr `json:"xattrs"`
}

type authorityBlockDigestDentry struct {
	Parent uint64 `json:"parent"`
	Name   string `json:"name_base64"`
	Inode  uint64 `json:"inode"`
}

type authorityBlockDigestOrphan struct {
	Inode uint64 `json:"inode"`
	Path  string `json:"path_base64"`
}

type authorityBlockCanonicalNamespace struct {
	VolumeID  string                       `json:"volume_id"`
	Version   int                          `json:"version"`
	NextInode uint64                       `json:"next_inode"`
	Entries   []authorityBlockDigestEntry  `json:"entries"`
	Dentries  []authorityBlockDigestDentry `json:"dentries"`
	Orphans   []authorityBlockDigestOrphan `json:"orphans"`
}

type authorityBlockBaselineEvent struct {
	authorityBlockFaultEvent
	AuthorityStatus clustermeta.Status              `json:"authority_status"`
	RaftStatus      raft.Status                     `json:"raft_status"`
	NamespaceMarker uint64                          `json:"namespace_marker"`
	Names           []string                        `json:"names"`
	Lookups         map[string]authorityBlockLookup `json:"lookups"`
	Snapshot        *authorityBlockSnapshotSummary  `json:"snapshot,omitempty"`
	NamespaceDigest *authorityBlockNamespaceDigest  `json:"namespace_digest,omitempty"`
}

type authorityBlockActionResultEvent struct {
	authorityBlockFaultEvent
	Phase                   string                          `json:"phase"`
	ActionStartedUTC        string                          `json:"action_started_utc"`
	ActionFinishedUTC       string                          `json:"action_finished_utc"`
	ActionMilliseconds      float64                         `json:"action_milliseconds"`
	ActionSuccess           bool                            `json:"action_success"`
	ActionError             string                          `json:"action_error,omitempty"`
	ActionEIO               bool                            `json:"action_eio"`
	ObservationErrors       []string                        `json:"observation_errors,omitempty"`
	AuthorityStatus         clustermeta.Status              `json:"authority_status"`
	RaftStatus              raft.Status                     `json:"raft_status"`
	NamespaceMarker         uint64                          `json:"namespace_marker"`
	Lookups                 map[string]authorityBlockLookup `json:"lookups,omitempty"`
	NamespaceDigest         *authorityBlockNamespaceDigest  `json:"namespace_digest,omitempty"`
	NamespaceDigestError    string                          `json:"namespace_digest_error,omitempty"`
	SnapshotCreateSucceeded bool                            `json:"snapshot_create_succeeded,omitempty"`
	ReceiptValid            bool                            `json:"receipt_valid"`
	SnapshotReceipt         *authorityBlockSnapshotSummary  `json:"snapshot_receipt,omitempty"`
	SnapshotInspectError    string                          `json:"snapshot_inspect_error,omitempty"`
	SnapshotInspectEIO      bool                            `json:"snapshot_inspect_eio"`
}

type authorityBlockFaultCompleteEvent struct {
	authorityBlockFaultEvent
	PostFaultMutationError string             `json:"post_fault_mutation_error,omitempty"`
	PostFaultMutationEIO   bool               `json:"post_fault_mutation_eio"`
	PostFaultMarker        uint64             `json:"post_fault_marker"`
	PostFaultMarkerError   string             `json:"post_fault_marker_error,omitempty"`
	FailClosed             bool               `json:"fail_closed"`
	HealthFailClosed       bool               `json:"health_fail_closed"`
	AuthorityStatus        clustermeta.Status `json:"authority_status"`
	RaftStatus             raft.Status        `json:"raft_status"`
	CloseErrors            []string           `json:"close_errors"`
}

type authorityBlockColdEvent struct {
	authorityBlockFaultEvent
	Status                string                          `json:"status"`
	Stage                 string                          `json:"stage"`
	Refusal               string                          `json:"refusal,omitempty"`
	ReceiptSuccess        bool                            `json:"receipt_success"`
	ReceiptSnapshot       *authorityBlockSnapshotSummary  `json:"receipt_snapshot,omitempty"`
	SelectedSnapshot      *authorityBlockSnapshotSummary  `json:"selected_snapshot,omitempty"`
	SnapshotSource        string                          `json:"snapshot_source"`
	AuthorityStatus       clustermeta.Status              `json:"authority_status"`
	RaftStatus            raft.Status                     `json:"raft_status"`
	NamespaceMarker       uint64                          `json:"namespace_marker"`
	Names                 []string                        `json:"names"`
	Lookups               map[string]authorityBlockLookup `json:"lookups"`
	NamespaceDigest       *authorityBlockNamespaceDigest  `json:"namespace_digest,omitempty"`
	NamespaceDigestError  string                          `json:"namespace_digest_error,omitempty"`
	SnapshotValid         bool                            `json:"snapshot_valid"`
	SnapshotValidateError string                          `json:"snapshot_validate_error,omitempty"`
	Consistency           map[string]bool                 `json:"consistency"`
	CloseErrors           []string                        `json:"close_errors"`
	InstalledPath         string                          `json:"installed_path,omitempty"`
	InstallInfo           *meta.NamespaceInstallInfo      `json:"install_info,omitempty"`
}

type authorityBlockArmedEvent struct {
	Format string `json:"format"`
	Event  string `json:"event"`
	Token  string `json:"token"`
}

func TestAuthorityBlockFaultInjection(t *testing.T) {
	cfg := authorityBlockFaultConfigFromEnvironment(t)
	switch cfg.phase {
	case "inject":
		authorityBlockRunInject(t, cfg)
	case "verify-cold":
		authorityBlockRunCold(t, cfg)
	default:
		t.Fatalf("unsupported authority block fault phase %q", cfg.phase)
	}
}

func authorityBlockDigestFixture() meta.Snapshot {
	stamp := time.Date(2026, 11, 23, 1, 2, 3, 456789, time.UTC)
	snapshot := meta.NewSnapshot()
	root := snapshot.Entries[1]
	root.ModTime, root.AccessTime, root.ChangeTime = stamp, stamp, stamp
	snapshot.Entries[1] = root
	snapshot.Entries[2] = meta.Entry{
		Inode: 2, Parent: 1, Name: "file", Kind: meta.KindFile,
		Nlink: 1, Mode: 0o600, UID: 10, GID: 20, Size: 4096,
		ModTime: stamp, AccessTime: stamp, ChangeTime: stamp,
		Chunks: []chunk.Ref{{Hash: strings.Repeat("a", 32), RawSize: 4096, StoredSize: 4096, Codec: "raw"}},
		Xattrs: map[string][]byte{"user.test": {0, 1, 2, 255}},
	}
	snapshot.Entries[3] = meta.Entry{
		Inode: 3, Name: "orphan", Kind: meta.KindFile, Mode: 0o600, Size: 0,
		ModTime: stamp, AccessTime: stamp, ChangeTime: stamp,
	}
	snapshot.Dentries = []meta.Dentry{
		{Parent: 1, Name: "file", Inode: 2},
		{Parent: 1, Name: "alias", Inode: 2},
	}
	snapshot.Orphans = map[uint64]string{3: "/orphan-history"}
	snapshot.NextInode = 4
	return snapshot
}

func TestAuthorityBlockNamespaceDigestCoversCompleteState(t *testing.T) {
	base, err := authorityBlockSummarizeSnapshotNamespace(authorityBlockDigestFixture(), "volume")
	if err != nil {
		t.Fatal(err)
	}
	again, err := authorityBlockSummarizeSnapshotNamespace(authorityBlockDigestFixture(), "volume")
	if err != nil {
		t.Fatal(err)
	}
	if base != again || base.SHA256 == "" || base.Bytes == 0 {
		t.Fatalf("digest is not stable: %+v / %+v", base, again)
	}
	mutations := map[string]func(*meta.Snapshot){
		"entry size": func(snapshot *meta.Snapshot) { entry := snapshot.Entries[2]; entry.Size++; snapshot.Entries[2] = entry },
		"entry mode": func(snapshot *meta.Snapshot) {
			entry := snapshot.Entries[2]
			entry.Mode = 0o640
			snapshot.Entries[2] = entry
		},
		"entry time": func(snapshot *meta.Snapshot) {
			entry := snapshot.Entries[2]
			entry.ChangeTime = entry.ChangeTime.Add(time.Nanosecond)
			snapshot.Entries[2] = entry
		},
		"chunk": func(snapshot *meta.Snapshot) {
			entry := snapshot.Entries[2]
			entry.Chunks[0].StoredSize++
			snapshot.Entries[2] = entry
		},
		"xattr": func(snapshot *meta.Snapshot) {
			entry := snapshot.Entries[2]
			entry.Xattrs["user.test"] = []byte{9}
			snapshot.Entries[2] = entry
		},
		"dentry":         func(snapshot *meta.Snapshot) { snapshot.Dentries[1].Name = "other-alias" },
		"orphan path":    func(snapshot *meta.Snapshot) { snapshot.Orphans[3] = "/other" },
		"next inode":     func(snapshot *meta.Snapshot) { snapshot.NextInode++ },
		"namespace root": func(snapshot *meta.Snapshot) { entry := snapshot.Entries[1]; entry.UID++; snapshot.Entries[1] = entry },
	}
	for name, mutate := range mutations {
		t.Run(name, func(t *testing.T) {
			snapshot := authorityBlockDigestFixture()
			mutate(&snapshot)
			changed, err := authorityBlockSummarizeSnapshotNamespace(snapshot, "volume")
			if err != nil {
				t.Fatal(err)
			}
			if changed.SHA256 == base.SHA256 {
				t.Fatalf("mutation did not change namespace digest: %+v", changed)
			}
		})
	}
}

func TestAuthorityBlockNamespaceDigestMatchesPythonSchema(t *testing.T) {
	digest, err := authorityBlockSummarizeSnapshotNamespace(authorityBlockDigestFixture(), "volume")
	if err != nil {
		t.Fatal(err)
	}
	body, err := json.Marshal(digest)
	if err != nil {
		t.Fatal(err)
	}
	var value map[string]json.RawMessage
	if err = json.Unmarshal(body, &value); err != nil {
		t.Fatal(err)
	}
	required := []string{"bytes", "sha256", "entries", "dentries", "chunks", "xattrs", "next_inode", "version"}
	if len(value) != len(required) {
		t.Fatalf("namespace digest JSON has %d keys, want exactly %d: %s", len(value), len(required), body)
	}
	for _, name := range required {
		if _, ok := value[name]; !ok {
			t.Fatalf("namespace digest JSON omits %q: %s", name, body)
		}
	}
	for _, name := range []string{"entries", "dentries", "chunks", "xattrs"} {
		var component map[string]json.RawMessage
		if err = json.Unmarshal(value[name], &component); err != nil {
			t.Fatalf("decode %s component: %v", name, err)
		}
		if len(component) != 2 {
			t.Fatalf("%s component keys=%d, want exactly bytes and sha256", name, len(component))
		}
		if _, ok := component["bytes"]; !ok {
			t.Fatalf("%s component omits bytes", name)
		}
		if _, ok := component["sha256"]; !ok {
			t.Fatalf("%s component omits sha256", name)
		}
	}
	if digest.Version < 1 || digest.NextInode < 2 || digest.Bytes <= 0 {
		t.Fatalf("namespace digest has invalid scalar identity: %+v", digest)
	}
	if !authorityBlockValidSHA256(digest.SHA256) {
		t.Fatalf("namespace digest sha256 is invalid: %q", digest.SHA256)
	}
	for name, component := range map[string]authorityBlockDigestComponent{
		"entries": digest.Entries, "dentries": digest.Dentries, "chunks": digest.Chunks, "xattrs": digest.Xattrs,
	} {
		if component.Bytes <= 0 || !authorityBlockValidSHA256(component.SHA256) {
			t.Fatalf("%s component is incomplete: %+v", name, component)
		}
	}
}

func authorityBlockValidSHA256(value string) bool {
	decoded, err := hex.DecodeString(value)
	return err == nil && len(decoded) == sha256.Size
}

func authorityBlockSnapshotReceiptFixture() (raft.Snapshot, clustermeta.LocalSnapshotInfo) {
	firstHash := strings.Repeat("1", 32)
	secondHash := strings.Repeat("2", 32)
	thirdHash := strings.Repeat("3", 32)
	journal := []clustermeta.Entry{
		{Sequence: 1, Epoch: 7, Incarnation: "generation", Domain: "audit", Hash: firstHash, Decision: "commit"},
		{Sequence: 2, Epoch: 7, Incarnation: "generation", Domain: "namespace", Hash: secondHash, Previous: firstHash, Decision: "commit"},
		{Sequence: 3, Epoch: 7, Incarnation: "generation", Domain: "namespace", Hash: thirdHash, Previous: secondHash, Decision: "commit"},
	}
	snapshot := raft.Snapshot{
		Generation: 2, LastIncludedIndex: 9, LastIncludedTerm: 4,
		Commit: 12, Applied: 9, Payload: []byte("opaque-authority-snapshot"),
	}
	info := clustermeta.LocalSnapshotInfo{
		Generation: 2, LastIncludedIndex: 9, LastIncludedTerm: 4, Commit: 12, Applied: 9,
		Authority: clustermeta.Status{
			Applied: 3, HeadHash: thirdHash,
			DomainApplied: map[string]uint64{"audit": 1, "namespace": 3},
		},
		Journal: journal,
		Domains: []clustermeta.SnapshotDomain{
			{Version: 1, Domain: "audit", Applied: 1, Payload: []byte("audit-state")},
			{Version: 1, Domain: "namespace", Applied: 3, Payload: []byte("namespace-state")},
		},
	}
	return snapshot, info
}

func TestAuthorityBlockSnapshotReceiptCoversJournalAndDomains(t *testing.T) {
	snapshot, info := authorityBlockSnapshotReceiptFixture()
	if err := authorityBlockValidateSnapshotReceipt(snapshot, info); err != nil {
		t.Fatalf("valid receipt rejected: %v", err)
	}
	summary, err := authorityBlockSummarizeSnapshot(snapshot, &info)
	if err != nil {
		t.Fatal(err)
	}
	journalBody, err := authorityBlockCanonicalJournal(info.Journal)
	if err != nil {
		t.Fatal(err)
	}
	journalDigest := sha256.Sum256(journalBody)
	payloadDigest := sha256.Sum256(snapshot.Payload)
	if summary.JournalEntries != len(info.Journal) || summary.JournalBytes != int64(len(journalBody)) ||
		summary.JournalSHA256 != hex.EncodeToString(journalDigest[:]) ||
		summary.JournalFirst != 1 || summary.JournalLast != 3 || summary.JournalLastHash != info.Journal[2].Hash {
		t.Fatalf("journal receipt identity is incomplete: %+v", summary)
	}
	if summary.PayloadBytes != int64(len(snapshot.Payload)) || summary.PayloadSHA256 != hex.EncodeToString(payloadDigest[:]) ||
		summary.AuthorityApplied != info.Authority.Applied || summary.AuthorityHeadHash != info.Authority.HeadHash {
		t.Fatalf("authority receipt identity is incomplete: %+v", summary)
	}
	if len(summary.Domains) != 2 || summary.Domains[0].Domain != "audit" || summary.Domains[1].Domain != "namespace" {
		t.Fatalf("domain receipt is incomplete or unsorted: %+v", summary.Domains)
	}
	domainBody, err := json.Marshal(summary.Domains)
	if err != nil {
		t.Fatal(err)
	}
	domainDigest := sha256.Sum256(domainBody)
	if summary.DomainSetSHA256 != hex.EncodeToString(domainDigest[:]) {
		t.Fatalf("domain set digest=%q want=%x", summary.DomainSetSHA256, domainDigest)
	}
}

func TestAuthorityBlockSnapshotReceiptMatchesPythonSchema(t *testing.T) {
	snapshot, info := authorityBlockSnapshotReceiptFixture()
	summary, err := authorityBlockSummarizeSnapshot(snapshot, &info)
	if err != nil {
		t.Fatal(err)
	}
	body, err := json.Marshal(summary)
	if err != nil {
		t.Fatal(err)
	}
	var value map[string]json.RawMessage
	if err = json.Unmarshal(body, &value); err != nil {
		t.Fatal(err)
	}
	required := []string{
		"generation", "last_included_index", "last_included_term", "commit", "applied",
		"payload_bytes", "payload_sha256", "authority_applied", "authority_head_hash",
		"journal_entries", "journal_bytes", "journal_sha256", "journal_first_sequence",
		"journal_last_sequence", "journal_last_hash", "domain_set_sha256", "domains",
	}
	for _, name := range required {
		if _, ok := value[name]; !ok {
			t.Fatalf("snapshot receipt JSON omits %q: %s", name, body)
		}
	}
	var domains []map[string]json.RawMessage
	if err = json.Unmarshal(value["domains"], &domains); err != nil {
		t.Fatal(err)
	}
	if len(domains) == 0 {
		t.Fatal("snapshot receipt JSON omits authority domains")
	}
	for index, domain := range domains {
		if len(domain) != 5 {
			t.Fatalf("domain %d keys=%d, want exactly five", index, len(domain))
		}
		for _, name := range []string{"version", "domain", "applied", "bytes", "sha256"} {
			if _, ok := domain[name]; !ok {
				t.Fatalf("domain %d omits %q", index, name)
			}
		}
	}
}

func TestAuthorityBlockSnapshotReceiptMatchesLiveAuthority(t *testing.T) {
	node := newNamespaceSnapshotTestNode(t)
	ctx := node.ctx
	if _, err := node.namespace.Create(ctx, 1, "live-receipt", meta.KindFile, 0o600, 1, 1); err != nil {
		t.Fatal(err)
	}
	marker, err := waitNamespaceSnapshotNodeReady(ctx, node.authority)
	if err != nil {
		t.Fatal(err)
	}
	snapshot, err := node.authority.CreateLocalSnapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	info, err := node.authority.InspectLocalSnapshot(ctx, snapshot)
	if err != nil {
		t.Fatal(err)
	}
	if err = authorityBlockValidateSnapshotReceipt(snapshot, info); err != nil {
		t.Fatal(err)
	}
	summary, err := authorityBlockSummarizeSnapshot(snapshot, &info)
	if err != nil {
		t.Fatal(err)
	}
	if summary.AuthorityApplied != marker.Applied || summary.JournalLast != marker.Applied ||
		summary.JournalFirst != 1 || summary.JournalEntries != int(marker.Applied) ||
		summary.JournalBytes <= 0 || !authorityBlockValidSHA256(summary.JournalSHA256) {
		t.Fatalf("live journal receipt does not bind the Authority prefix: marker=%+v receipt=%+v", marker, summary)
	}
	if summary.PayloadBytes != int64(len(snapshot.Payload)) || !authorityBlockValidSHA256(summary.PayloadSHA256) ||
		summary.JournalLastHash != info.Authority.HeadHash || !authorityBlockValidSHA256(summary.DomainSetSHA256) {
		t.Fatalf("live authority receipt identity is incomplete: %+v", summary)
	}
	namespaceDomain, found := authorityBlockFindDomain(summary.Domains, "namespace")
	if !found || namespaceDomain.Applied != marker.Applied || namespaceDomain.Bytes <= 0 ||
		!authorityBlockValidSHA256(namespaceDomain.SHA256) {
		t.Fatalf("live namespace domain receipt is incomplete: %+v", summary.Domains)
	}
}

func authorityBlockFindDomain(domains []authorityBlockDomainSummary, name string) (authorityBlockDomainSummary, bool) {
	for _, domain := range domains {
		if domain.Domain == name {
			return domain, true
		}
	}
	return authorityBlockDomainSummary{}, false
}

func TestAuthorityBlockValidateSnapshotReceiptRejectsIncompleteIdentity(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*raft.Snapshot, *clustermeta.LocalSnapshotInfo)
	}{
		{name: "cut", mutate: func(_ *raft.Snapshot, info *clustermeta.LocalSnapshotInfo) { info.Commit++ }},
		{name: "payload", mutate: func(snapshot *raft.Snapshot, _ *clustermeta.LocalSnapshotInfo) { snapshot.Payload = nil }},
		{name: "head hash", mutate: func(_ *raft.Snapshot, info *clustermeta.LocalSnapshotInfo) { info.Authority.HeadHash = "" }},
		{name: "journal gap", mutate: func(_ *raft.Snapshot, info *clustermeta.LocalSnapshotInfo) { info.Journal[1].Sequence = 3 }},
		{name: "journal tail", mutate: func(_ *raft.Snapshot, info *clustermeta.LocalSnapshotInfo) {
			info.Journal[2].Hash = strings.Repeat("f", 32)
		}},
		{name: "journal extent", mutate: func(_ *raft.Snapshot, info *clustermeta.LocalSnapshotInfo) { info.Authority.Applied++ }},
		{name: "domains unsorted", mutate: func(_ *raft.Snapshot, info *clustermeta.LocalSnapshotInfo) {
			info.Domains[0], info.Domains[1] = info.Domains[1], info.Domains[0]
		}},
		{name: "namespace domain", mutate: func(_ *raft.Snapshot, info *clustermeta.LocalSnapshotInfo) {
			info.Domains = info.Domains[:1]
			info.Authority.DomainApplied = map[string]uint64{"audit": 1}
		}},
		{name: "domain watermark", mutate: func(_ *raft.Snapshot, info *clustermeta.LocalSnapshotInfo) {
			info.Domains[1].Applied = 2
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			snapshot, info := authorityBlockSnapshotReceiptFixture()
			test.mutate(&snapshot, &info)
			if err := authorityBlockValidateSnapshotReceipt(snapshot, info); err == nil {
				t.Fatal("invalid snapshot receipt was accepted")
			}
		})
	}
}

func TestAuthorityBlockCloseErrorsMarshalAsEmptyList(t *testing.T) {
	errorsFound := authorityBlockCloseNode(nil)
	if errorsFound == nil {
		t.Fatal("successful close returned a nil slice that JSON encodes as null")
	}
	body, err := json.Marshal(struct {
		CloseErrors []string `json:"close_errors"`
	}{CloseErrors: errorsFound})
	if err != nil {
		t.Fatal(err)
	}
	if string(body) != `{"close_errors":[]}` {
		t.Fatalf("empty close errors encoded as %s", body)
	}
}

func authorityBlockFaultConfigFromEnvironment(t *testing.T) authorityBlockFaultConfig {
	t.Helper()
	mount := os.Getenv("CPFS_AUTHORITY_BLOCK_FAULT_MOUNT")
	if mount == "" {
		t.Skip("set CPFS_AUTHORITY_BLOCK_FAULT_MOUNT through scripts/verify-authority-block-fsync.py")
	}
	if os.Geteuid() != 0 {
		t.Fatalf("authority block-fault test requires root-owned devices")
	}
	cfg := authorityBlockFaultConfig{
		mount:    mount,
		root:     os.Getenv("CPFS_AUTHORITY_BLOCK_FAULT_ROOT"),
		coord:    os.Getenv("CPFS_AUTHORITY_BLOCK_FAULT_COORD"),
		token:    os.Getenv("CPFS_AUTHORITY_BLOCK_FAULT_TOKEN"),
		mapper:   os.Getenv("CPFS_AUTHORITY_BLOCK_FAULT_MAPPER"),
		caseName: os.Getenv("CPFS_AUTHORITY_BLOCK_FAULT_CASE"),
		scenario: os.Getenv("CPFS_AUTHORITY_BLOCK_FAULT_SCENARIO"),
		phase:    os.Getenv("CPFS_AUTHORITY_BLOCK_FAULT_PHASE"),
		timeout:  authorityBlockFaultDefaultDelay,
	}
	if !authorityBlockFaultTokenRE.MatchString(cfg.token) {
		t.Fatalf("CPFS_AUTHORITY_BLOCK_FAULT_TOKEN must be 32 lowercase hex characters")
	}
	for name, value := range map[string]string{
		"CPFS_AUTHORITY_BLOCK_FAULT_ROOT":   cfg.root,
		"CPFS_AUTHORITY_BLOCK_FAULT_COORD":  cfg.coord,
		"CPFS_AUTHORITY_BLOCK_FAULT_MAPPER": cfg.mapper,
	} {
		if value == "" {
			t.Fatalf("%s is required when the block-fault test is enabled", name)
		}
	}
	if raw := os.Getenv("CPFS_AUTHORITY_BLOCK_FAULT_TIMEOUT"); raw != "" {
		timeout, err := time.ParseDuration(raw)
		if err != nil {
			t.Fatalf("parse CPFS_AUTHORITY_BLOCK_FAULT_TIMEOUT: %v", err)
		}
		if timeout < 10*time.Second || timeout > authorityBlockFaultMaxDelay {
			t.Fatalf("CPFS_AUTHORITY_BLOCK_FAULT_TIMEOUT must be between 10s and 5m")
		}
		cfg.timeout = timeout
	}
	if cfg.caseName != "namespace" && cfg.caseName != "snapshot" {
		t.Fatalf("CPFS_AUTHORITY_BLOCK_FAULT_CASE must be namespace or snapshot")
	}
	if cfg.scenario != "fsync-error" && cfg.scenario != "drop-writes-crash-reset" {
		t.Fatalf("CPFS_AUTHORITY_BLOCK_FAULT_SCENARIO is unsupported")
	}
	if cfg.phase != "inject" && cfg.phase != "verify-cold" {
		t.Fatalf("CPFS_AUTHORITY_BLOCK_FAULT_PHASE must be inject or verify-cold")
	}
	if err := authorityBlockValidateDirectory(cfg.mount, "mount"); err != nil {
		t.Fatal(err)
	}
	if err := authorityBlockValidateDirectory(cfg.root, "test root"); err != nil {
		t.Fatal(err)
	}
	if err := authorityBlockValidateDirectory(cfg.coord, "coordination directory"); err != nil {
		t.Fatal(err)
	}
	if !authorityBlockPathWithin(cfg.root, cfg.mount) || filepath.Clean(cfg.root) == filepath.Clean(cfg.mount) {
		t.Fatalf("test root must be below the faulted mount")
	}
	if authorityBlockPathWithin(cfg.coord, cfg.mount) {
		t.Fatalf("coordination directory must remain outside the faulted mount")
	}
	expectedMapper := filepath.Join("/dev/mapper", "cpfs-authority-blockfault-"+cfg.token)
	if filepath.Clean(cfg.mapper) != expectedMapper {
		t.Fatalf("mapper must be the unique owned target %s", expectedMapper)
	}
	prefix := cfg.token + "."
	cfg.baseline = filepath.Join(cfg.coord, prefix+"baseline-ready")
	cfg.operation = filepath.Join(cfg.coord, prefix+"operation-result")
	cfg.armed = filepath.Join(cfg.coord, prefix+"armed")
	cfg.restored = filepath.Join(cfg.coord, prefix+"restored")
	cfg.complete = filepath.Join(cfg.coord, prefix+"inject-complete")
	cfg.cold = filepath.Join(cfg.coord, prefix+"cold-verify-ok")
	return cfg
}

func authorityBlockValidateDirectory(path, label string) error {
	if !filepath.IsAbs(path) {
		return fmt.Errorf("%s must be absolute: %q", label, path)
	}
	info, err := os.Lstat(path)
	if err != nil {
		return fmt.Errorf("%s: %w", label, err)
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return fmt.Errorf("%s must be a real directory: %q", label, path)
	}
	if info.Sys().(*syscall.Stat_t).Uid != uint32(os.Geteuid()) {
		return fmt.Errorf("%s owner does not match the test process", label)
	}
	return nil
}

func authorityBlockPathWithin(path, parent string) bool {
	path = filepath.Clean(path)
	parent = filepath.Clean(parent)
	relative, err := filepath.Rel(parent, path)
	if err != nil {
		return false
	}
	return relative != ".." && !strings.HasPrefix(relative, ".."+string(filepath.Separator))
}

func authorityBlockEventEnvelope(cfg authorityBlockFaultConfig, event string) authorityBlockFaultEvent {
	return authorityBlockFaultEvent{
		Format: authorityBlockFaultFormat, Event: event, Token: cfg.token,
		Case: cfg.caseName, Scenario: cfg.scenario,
	}
}

func authorityBlockPublish(cfg authorityBlockFaultConfig, event string, value any) error {
	if !authorityBlockFaultEventRE.MatchString(event) {
		return fmt.Errorf("invalid event name %q", event)
	}
	body, err := json.Marshal(value)
	if err != nil {
		return err
	}
	body = append(body, '\n')
	if len(body) > authorityBlockFaultEventLimit {
		return fmt.Errorf("event %s exceeds size limit", event)
	}
	var nonce [16]byte
	if _, err = rand.Read(nonce[:]); err != nil {
		return err
	}
	temporary := filepath.Join(cfg.coord, fmt.Sprintf(".%s.%s.%d.%s.tmp", cfg.token, event, os.Getpid(), hex.EncodeToString(nonce[:])))
	fd, err := os.OpenFile(temporary, os.O_WRONLY|os.O_CREATE|os.O_EXCL|syscall.O_CLOEXEC|syscall.O_NOFOLLOW, 0o600)
	if err != nil {
		return err
	}
	closed := false
	defer func() {
		if !closed {
			_ = fd.Close()
		}
		_ = os.Remove(temporary)
	}()
	for len(body) > 0 {
		written, writeErr := fd.Write(body)
		if writeErr != nil {
			return writeErr
		}
		if written <= 0 {
			return io.ErrShortWrite
		}
		body = body[written:]
	}
	if err = fd.Sync(); err != nil {
		return err
	}
	if err = fd.Close(); err != nil {
		return err
	}
	closed = true
	target := filepath.Join(cfg.coord, cfg.token+"."+event)
	if err = os.Link(temporary, target); err != nil {
		return err
	}
	directory, err := os.OpenFile(cfg.coord, os.O_RDONLY|syscall.O_CLOEXEC|syscall.O_DIRECTORY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return err
	}
	syncErr := directory.Sync()
	closeErr := directory.Close()
	return errors.Join(syncErr, closeErr)
}

func authorityBlockReadFile(path string) ([]byte, error) {
	fd, err := os.OpenFile(path, os.O_RDONLY|syscall.O_CLOEXEC|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return nil, err
	}
	defer fd.Close()
	info, err := fd.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("coordination event is not a regular file: %s", path)
	}
	if info.Size() < 0 || info.Size() > authorityBlockFaultEventLimit {
		return nil, fmt.Errorf("coordination event has invalid size: %s", path)
	}
	body, err := io.ReadAll(io.LimitReader(fd, authorityBlockFaultEventLimit+1))
	if err != nil {
		return nil, err
	}
	if len(body) > authorityBlockFaultEventLimit {
		return nil, fmt.Errorf("coordination event exceeds size limit: %s", path)
	}
	return body, nil
}

func authorityBlockWait(ctx context.Context, cfg authorityBlockFaultConfig, event string) ([]byte, error) {
	deadline := time.Now().Add(cfg.timeout)
	path := filepath.Join(cfg.coord, cfg.token+"."+event)
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		body, err := authorityBlockReadFile(path)
		if err == nil {
			return body, nil
		}
		if !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return nil, fmt.Errorf("timed out waiting for coordination event %s", event)
		}
		delay := 20 * time.Millisecond
		if remaining < delay {
			delay = remaining
		}
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
		timer.Reset(delay)
		select {
		case <-ctx.Done():
			return nil, fmt.Errorf("waiting for coordination event %s: %w", event, ctx.Err())
		case <-timer.C:
		}
	}
}

func authorityBlockWaitForRestore(ctx context.Context, cfg authorityBlockFaultConfig) error {
	body, err := authorityBlockWait(ctx, cfg, "restored")
	if err != nil {
		return err
	}
	var restored authorityBlockArmedEvent
	if err = json.Unmarshal(body, &restored); err != nil {
		return fmt.Errorf("decode restored event: %w", err)
	}
	if restored.Format != "compactfs-authority-block-fault-runner-v1" ||
		restored.Event != "restored" || restored.Token != cfg.token {
		return fmt.Errorf("restored event identity mismatch")
	}
	return nil
}

func authorityBlockWaitForArmed(ctx context.Context, cfg authorityBlockFaultConfig) error {
	body, err := authorityBlockWait(ctx, cfg, "armed")
	if err != nil {
		return err
	}
	var armed authorityBlockArmedEvent
	if err = json.Unmarshal(body, &armed); err != nil {
		return fmt.Errorf("decode armed event: %w", err)
	}
	if armed.Format != "compactfs-authority-block-fault-runner-v1" ||
		armed.Event != "armed" || armed.Token != cfg.token {
		return fmt.Errorf("armed event identity mismatch")
	}
	return nil
}

func authorityBlockRunInject(t *testing.T, cfg authorityBlockFaultConfig) {
	t.Helper()
	entries, err := os.ReadDir(cfg.root)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("fault injection requires an empty test root, found %d entries", len(entries))
	}
	lifetimeCtx, lifetimeCancel := context.WithCancel(context.Background())
	defer lifetimeCancel()
	startupCtx, startupCancel := context.WithTimeout(lifetimeCtx, cfg.timeout)
	node, err := openNamespaceSnapshotTestNodeWithRaftContext(startupCtx, lifetimeCtx, cfg.root, true)
	startupCancel()
	if err != nil {
		t.Fatal(err)
	}
	node.cancel = lifetimeCancel
	defer func() { _ = authorityBlockCloseNode(node) }()

	baselineCtx, baselineCancel := context.WithTimeout(lifetimeCtx, cfg.timeout)
	baseline, err := authorityBlockCaptureBaseline(baselineCtx, cfg, node)
	baselineCancel()
	if err != nil {
		t.Fatal(err)
	}
	if err = authorityBlockPublish(cfg, "baseline-ready", baseline); err != nil {
		t.Fatal(err)
	}
	if err = authorityBlockWaitForArmed(lifetimeCtx, cfg); err != nil {
		t.Fatal(err)
	}

	started := time.Now()
	actionCtx, actionCancel := context.WithTimeout(lifetimeCtx, cfg.timeout)
	result := authorityBlockActionResultEvent{
		authorityBlockFaultEvent: authorityBlockFaultEvent{
			Format: authorityBlockFaultFormat, Event: "operation-result", Token: cfg.token,
			Case: cfg.caseName, Scenario: cfg.scenario,
		},
		Phase: "fault",
	}
	var actionErr, inspectErr, receiptErr error
	switch cfg.caseName {
	case "namespace":
		var entry meta.Entry
		entry, actionErr = node.namespace.RenameEntry(actionCtx, 1, "before", 1, "after")
		if actionErr == nil {
			result.Lookups = authorityBlockObserveNames(node.namespace, []string{"before", "after"})
			result.Lookups["renamed"] = authorityBlockLookupFromEntry(entry)
			result.ReceiptValid = true
		}
	case "snapshot":
		var snapshot raft.Snapshot
		snapshot, actionErr = node.authority.CreateLocalSnapshot(actionCtx)
		result.SnapshotCreateSucceeded = actionErr == nil
		if actionErr == nil {
			var info clustermeta.LocalSnapshotInfo
			info, inspectErr = node.authority.InspectLocalSnapshot(actionCtx, snapshot)
			if inspectErr != nil {
				result.SnapshotInspectError = inspectErr.Error()
				result.SnapshotInspectEIO = errors.Is(inspectErr, syscall.EIO)
			} else if receiptErr = authorityBlockValidateSnapshotReceipt(snapshot, info); receiptErr == nil {
				var summary authorityBlockSnapshotSummary
				if summary, receiptErr = authorityBlockSummarizeSnapshot(snapshot, &info); receiptErr == nil {
					result.SnapshotReceipt = &summary
					result.ReceiptValid = true
				} else {
					result.SnapshotInspectError = receiptErr.Error()
				}
			} else {
				result.SnapshotInspectError = receiptErr.Error()
			}
		}
	}
	actionCancel()
	result.ActionMilliseconds = float64(time.Since(started)) / float64(time.Millisecond)
	result.ActionStartedUTC = started.UTC().Format(time.RFC3339Nano)
	result.ActionFinishedUTC = time.Now().UTC().Format(time.RFC3339Nano)
	result.ActionSuccess = actionErr == nil && inspectErr == nil && receiptErr == nil
	if result.ActionSuccess {
		if cfg.caseName == "namespace" {
			result.ReceiptValid = true
		}
	} else {
		result.ActionError = errors.Join(actionErr, inspectErr, receiptErr).Error()
	}
	result.ActionEIO = errors.Is(actionErr, syscall.EIO) || errors.Is(inspectErr, syscall.EIO) ||
		errors.Is(receiptErr, syscall.EIO)
	result.AuthorityStatus = node.authority.Status()
	result.RaftStatus = node.authority.RaftStatus()
	observationCtx, observationCancel := context.WithTimeout(lifetimeCtx, cfg.timeout)
	result.NamespaceMarker, err = meta.ReadReplicatedSequence(observationCtx, node.engine, "namespace")
	observationCancel()
	if err != nil {
		result.NamespaceMarker = 0
		result.ObservationErrors = append(result.ObservationErrors, "read namespace marker: "+err.Error())
	}
	if result.Lookups == nil {
		result.Lookups = authorityBlockObserveNames(node.namespace, []string{"before", "after"})
	}
	if digest, digestErr := authorityBlockSummarizeNamespace(node.namespace); digestErr != nil {
		result.NamespaceDigestError = digestErr.Error()
		result.ObservationErrors = append(result.ObservationErrors, "summarize namespace: "+digestErr.Error())
	} else {
		result.NamespaceDigest = &digest
	}
	if err = authorityBlockPublish(cfg, "operation-result", result); err != nil {
		t.Fatal(err)
	}

	if cfg.scenario == "drop-writes-crash-reset" {
		// The external runner verifies PID/starttime/PGID and SIGKILLs this
		// exact process after the result receipt. A bounded fallback prevents
		// a runner failure from leaving this owned process alive.
		crashCtx, crashCancel := context.WithTimeout(lifetimeCtx, cfg.timeout)
		<-crashCtx.Done()
		crashCancel()
		_ = authorityBlockCloseNode(node)
		t.Fatalf("coordinator did not SIGKILL the drop-writes process")
	}
	if err = authorityBlockWaitForRestore(lifetimeCtx, cfg); err != nil {
		t.Fatal(err)
	}

	probeResult := authorityBlockFaultCompleteEvent{
		authorityBlockFaultEvent: authorityBlockFaultEvent{
			Format: authorityBlockFaultFormat, Event: "inject-complete", Token: cfg.token,
			Case: cfg.caseName, Scenario: cfg.scenario,
		},
		CloseErrors: []string{},
	}
	probeTimeout := authorityBlockProbeTimeout
	if cfg.timeout < probeTimeout {
		probeTimeout = cfg.timeout
	}
	probeCtx, stop := context.WithTimeout(lifetimeCtx, probeTimeout)
	var probeErr, probeMarkerErr error
	switch cfg.caseName {
	case "namespace":
		_, probeErr = node.namespace.Create(probeCtx, 1, "post-fault", meta.KindFile, 0o600, 1, 1)
	case "snapshot":
		_, probeErr = node.authority.CreateLocalSnapshot(probeCtx)
	}
	if probeErr != nil {
		probeResult.PostFaultMutationError = probeErr.Error()
	}
	probeResult.PostFaultMutationEIO = errors.Is(probeErr, syscall.EIO)
	probeResult.PostFaultMarker, probeMarkerErr = meta.ReadReplicatedSequence(probeCtx, node.engine, "namespace")
	stop()
	if probeMarkerErr != nil {
		probeResult.PostFaultMarkerError = probeMarkerErr.Error()
	}
	probeResult.AuthorityStatus = node.authority.Status()
	probeResult.RaftStatus = node.authority.RaftStatus()
	probeResult.HealthFailClosed = !probeResult.AuthorityStatus.Ready ||
		!probeResult.AuthorityStatus.Active ||
		!probeResult.RaftStatus.Ready || probeResult.RaftStatus.Error != ""
	probeContextFailure := errors.Is(probeErr, context.Canceled) ||
		errors.Is(probeErr, context.DeadlineExceeded)
	probeResult.FailClosed = probeErr != nil && !probeContextFailure &&
		probeMarkerErr == nil && probeResult.PostFaultMarker == result.NamespaceMarker &&
		probeResult.HealthFailClosed
	probeResult.CloseErrors = authorityBlockCloseNode(node)
	if err = authorityBlockPublish(cfg, "inject-complete", probeResult); err != nil {
		t.Fatal(err)
	}
}

func authorityBlockCaptureBaseline(ctx context.Context, cfg authorityBlockFaultConfig, node *namespaceSnapshotTestNode) (authorityBlockBaselineEvent, error) {
	event := authorityBlockBaselineEvent{
		authorityBlockFaultEvent: authorityBlockEventEnvelope(cfg, "baseline-ready"),
		Names:                    authorityBlockBaselineNames(cfg.caseName),
	}
	switch cfg.caseName {
	case "namespace":
		if _, err := node.namespace.Create(ctx, 1, "before", meta.KindFile, 0o600, 1, 1); err != nil {
			return event, err
		}
	case "snapshot":
		for _, name := range []string{"snapshot-base-a", "snapshot-base-b"} {
			if _, err := node.namespace.Create(ctx, 1, name, meta.KindFile, 0o600, 1, 1); err != nil {
				return event, err
			}
		}
		status, err := waitNamespaceSnapshotNodeReady(ctx, node.authority)
		if err != nil {
			return event, err
		}
		snapshot, err := node.authority.CreateLocalSnapshot(ctx)
		if err != nil {
			return event, err
		}
		info, err := node.authority.InspectLocalSnapshot(ctx, snapshot)
		if err != nil {
			return event, err
		}
		if err = authorityBlockValidateSnapshotReceipt(snapshot, info); err != nil {
			return event, err
		}
		summary, err := authorityBlockSummarizeSnapshot(snapshot, &info)
		if err != nil {
			return event, err
		}
		summary.Source = "baseline"
		event.Snapshot = &summary
		if _, err = node.namespace.Create(ctx, 1, "snapshot-tail", meta.KindFile, 0o600, 1, 1); err != nil {
			return event, fmt.Errorf("commit snapshot tail after baseline cut %d: %w", status.Applied, err)
		}
	}
	status, err := waitNamespaceSnapshotNodeReady(ctx, node.authority)
	if err != nil {
		return event, err
	}
	event.AuthorityStatus = status
	event.RaftStatus = node.authority.RaftStatus()
	event.NamespaceMarker, err = meta.ReadReplicatedSequence(ctx, node.engine, "namespace")
	if err != nil {
		return event, err
	}
	event.Lookups = authorityBlockObserveNames(node.namespace, event.Names)
	digest, err := authorityBlockSummarizeNamespace(node.namespace)
	if err != nil {
		return event, fmt.Errorf("summarize baseline namespace: %w", err)
	}
	event.NamespaceDigest = &digest
	return event, nil
}

func authorityBlockBaselineNames(caseName string) []string {
	if caseName == "namespace" {
		return []string{"before", "after"}
	}
	return []string{"snapshot-base-a", "snapshot-base-b", "snapshot-tail"}
}
func authorityBlockObserveNames(namespace *meta.Namespace, names []string) map[string]authorityBlockLookup {
	result := make(map[string]authorityBlockLookup, len(names))
	for _, name := range names {
		entry, err := namespace.Lookup(1, name)
		switch {
		case err == nil:
			result[name] = authorityBlockLookupFromEntry(entry)
		case errors.Is(err, meta.ErrNotFound):
			result[name] = authorityBlockLookup{Present: false}
		default:
			result[name] = authorityBlockLookup{Error: err.Error()}
		}
	}
	return result
}

func authorityBlockLookupFromEntry(entry meta.Entry) authorityBlockLookup {
	return authorityBlockLookup{Present: true, Inode: entry.Inode, Kind: uint8(entry.Kind), Nlink: entry.Nlink}
}

func authorityBlockSummarizeNamespace(namespace *meta.Namespace) (authorityBlockNamespaceDigest, error) {
	if namespace == nil {
		return authorityBlockNamespaceDigest{}, errors.New("namespace is nil")
	}
	return authorityBlockSummarizeSnapshotNamespace(namespace.Snapshot(), namespace.VolumeID())
}

func authorityBlockSummarizeSnapshotNamespace(snapshot meta.Snapshot, volumeID string) (authorityBlockNamespaceDigest, error) {
	if err := snapshot.Validate(); err != nil {
		return authorityBlockNamespaceDigest{}, fmt.Errorf("validate namespace snapshot: %w", err)
	}
	canonical := authorityBlockCanonicalNamespace{
		VolumeID: volumeID, Version: snapshot.Version, NextInode: snapshot.NextInode,
		Entries:  make([]authorityBlockDigestEntry, 0, len(snapshot.Entries)),
		Dentries: make([]authorityBlockDigestDentry, 0, len(snapshot.Dentries)),
		Orphans:  make([]authorityBlockDigestOrphan, 0, len(snapshot.Orphans)),
	}
	chunkOwners := make([]authorityBlockDigestChunkOwner, 0)
	xattrOwners := make([]authorityBlockDigestXattrOwner, 0)
	inodes := make([]uint64, 0, len(snapshot.Entries))
	for inode := range snapshot.Entries {
		inodes = append(inodes, inode)
	}
	sort.Slice(inodes, func(i, j int) bool { return inodes[i] < inodes[j] })
	for _, inode := range inodes {
		entry := snapshot.Entries[inode]
		digestEntry := authorityBlockDigestEntry{
			Inode: entry.Inode, Parent: entry.Parent, Name: base64.StdEncoding.EncodeToString([]byte(entry.Name)),
			SymlinkTarget: base64.StdEncoding.EncodeToString([]byte(entry.SymlinkTarget)),
			Kind:          uint8(entry.Kind), Rdev: entry.Rdev, Nlink: entry.Nlink, Mode: entry.Mode,
			UID: entry.UID, GID: entry.GID, Size: entry.Size,
			ModTime: entry.ModTime.UnixNano(), AccessTime: entry.AccessTime.UnixNano(),
			ChangeTime: entry.ChangeTime.UnixNano(),
			Chunks:     make([]authorityBlockDigestChunk, 0, len(entry.Chunks)),
			Xattrs:     make([]authorityBlockDigestXattr, 0, len(entry.Xattrs)),
		}
		for index, ref := range entry.Chunks {
			chunkDigest := authorityBlockDigestChunk{
				Hash: ref.Hash, RawSize: ref.RawSize, StoredSize: ref.StoredSize, Codec: ref.Codec,
				ContentType: ref.ContentType, DataVolumeID: ref.DataVolumeID, EncodedHash: ref.EncodedHash,
				Manifest: base64.StdEncoding.EncodeToString([]byte(ref.Manifest)),
			}
			digestEntry.Chunks = append(digestEntry.Chunks, chunkDigest)
			chunkOwners = append(chunkOwners, authorityBlockDigestChunkOwner{
				Inode: inode, Index: index, Chunk: chunkDigest,
			})
		}
		xattrNames := make([]string, 0, len(entry.Xattrs))
		for name := range entry.Xattrs {
			xattrNames = append(xattrNames, name)
		}
		sort.Strings(xattrNames)
		for _, name := range xattrNames {
			xattrDigest := authorityBlockDigestXattr{
				Name:  base64.StdEncoding.EncodeToString([]byte(name)),
				Value: base64.StdEncoding.EncodeToString(entry.Xattrs[name]),
			}
			digestEntry.Xattrs = append(digestEntry.Xattrs, xattrDigest)
			xattrOwners = append(xattrOwners, authorityBlockDigestXattrOwner{
				Inode: inode, Xattr: xattrDigest,
			})
		}
		canonical.Entries = append(canonical.Entries, digestEntry)
	}
	for _, dentry := range snapshot.Dentries {
		canonical.Dentries = append(canonical.Dentries, authorityBlockDigestDentry{
			Parent: dentry.Parent, Name: base64.StdEncoding.EncodeToString([]byte(dentry.Name)), Inode: dentry.Inode,
		})
	}
	sort.Slice(canonical.Dentries, func(i, j int) bool {
		a, b := canonical.Dentries[i], canonical.Dentries[j]
		if a.Parent != b.Parent {
			return a.Parent < b.Parent
		}
		if a.Name != b.Name {
			return a.Name < b.Name
		}
		return a.Inode < b.Inode
	})
	orphanInodes := make([]uint64, 0, len(snapshot.Orphans))
	for inode := range snapshot.Orphans {
		orphanInodes = append(orphanInodes, inode)
	}
	sort.Slice(orphanInodes, func(i, j int) bool { return orphanInodes[i] < orphanInodes[j] })
	for _, inode := range orphanInodes {
		canonical.Orphans = append(canonical.Orphans, authorityBlockDigestOrphan{
			Inode: inode, Path: base64.StdEncoding.EncodeToString([]byte(snapshot.Orphans[inode])),
		})
	}
	entriesDigest, err := authorityBlockDigestJSON(canonical.Entries)
	if err != nil {
		return authorityBlockNamespaceDigest{}, err
	}
	dentriesDigest, err := authorityBlockDigestJSON(canonical.Dentries)
	if err != nil {
		return authorityBlockNamespaceDigest{}, err
	}
	chunksDigest, err := authorityBlockDigestJSON(chunkOwners)
	if err != nil {
		return authorityBlockNamespaceDigest{}, err
	}
	xattrsDigest, err := authorityBlockDigestJSON(xattrOwners)
	if err != nil {
		return authorityBlockNamespaceDigest{}, err
	}
	top, err := authorityBlockDigestJSON(canonical)
	if err != nil {
		return authorityBlockNamespaceDigest{}, err
	}
	return authorityBlockNamespaceDigest{
		Bytes: top.Bytes, SHA256: top.SHA256, Version: canonical.Version, NextInode: canonical.NextInode,
		Entries: entriesDigest, Dentries: dentriesDigest, Chunks: chunksDigest, Xattrs: xattrsDigest,
	}, nil
}

func authorityBlockDigestJSON(value any) (authorityBlockDigestComponent, error) {
	body, err := json.Marshal(value)
	if err != nil {
		return authorityBlockDigestComponent{}, err
	}
	digest := sha256.Sum256(body)
	return authorityBlockDigestComponent{Bytes: int64(len(body)), SHA256: hex.EncodeToString(digest[:])}, nil
}

// authorityBlockCanonicalJournal reconstructs the length-framed Journal stream
// used inside CPFSAUS1. InspectLocalSnapshot returns decoded entries, but the
// receipt must bind the exact bytes represented by those entries rather than a
// lossy or process-dependent aggregate.
func authorityBlockCanonicalJournal(entries []clustermeta.Entry) ([]byte, error) {
	if len(entries) == 0 {
		return nil, errors.New("authority snapshot journal is empty")
	}
	body := bytes.Buffer{}
	for index, entry := range entries {
		if entry.Sequence != uint64(index+1) {
			return nil, fmt.Errorf("authority snapshot journal entry %d has sequence %d", index, entry.Sequence)
		}
		record, err := json.Marshal(entry)
		if err != nil {
			return nil, fmt.Errorf("encode authority snapshot journal entry %d: %w", index, err)
		}
		if len(record) == 0 || uint64(len(record)) > uint64(^uint32(0)) {
			return nil, fmt.Errorf("authority snapshot journal entry %d has invalid size %d", index, len(record))
		}
		var frame [4]byte
		binary.BigEndian.PutUint32(frame[:], uint32(len(record)))
		_, _ = body.Write(frame[:])
		_, _ = body.Write(record)
	}
	return body.Bytes(), nil
}

func authorityBlockSummarizeSnapshot(snapshot raft.Snapshot, info *clustermeta.LocalSnapshotInfo) (authorityBlockSnapshotSummary, error) {
	if info == nil {
		return authorityBlockSnapshotSummary{}, errors.New("snapshot receipt inspection is nil")
	}
	if len(snapshot.Payload) == 0 {
		return authorityBlockSnapshotSummary{}, errors.New("snapshot payload is empty")
	}
	journalBody, err := authorityBlockCanonicalJournal(info.Journal)
	if err != nil {
		return authorityBlockSnapshotSummary{}, err
	}
	digest := sha256.Sum256(snapshot.Payload)
	journalDigest := sha256.Sum256(journalBody)
	summary := authorityBlockSnapshotSummary{
		Source: "operation", Generation: snapshot.Generation,
		LastIncludedIndex: snapshot.LastIncludedIndex, LastIncludedTerm: snapshot.LastIncludedTerm,
		Commit: snapshot.Commit, Applied: snapshot.Applied,
		PayloadBytes: int64(len(snapshot.Payload)), PayloadSHA256: hex.EncodeToString(digest[:]),
		AuthorityApplied: info.Authority.Applied, AuthorityHeadHash: info.Authority.HeadHash,
		JournalEntries: len(info.Journal), JournalBytes: int64(len(journalBody)),
		JournalSHA256: hex.EncodeToString(journalDigest[:]),
		JournalFirst:  info.Journal[0].Sequence, JournalLast: info.Journal[len(info.Journal)-1].Sequence,
		JournalLastHash: info.Journal[len(info.Journal)-1].Hash,
		Domains:         make([]authorityBlockDomainSummary, 0, len(info.Domains)),
	}
	for _, domain := range info.Domains {
		domainDigest := sha256.Sum256(domain.Payload)
		summary.Domains = append(summary.Domains, authorityBlockDomainSummary{
			Version: domain.Version, Domain: domain.Domain, Applied: domain.Applied,
			Bytes: int64(len(domain.Payload)), SHA256: hex.EncodeToString(domainDigest[:]),
		})
	}
	if len(summary.Domains) == 0 {
		return authorityBlockSnapshotSummary{}, errors.New("snapshot receipt omits authority domains")
	}
	sort.Slice(summary.Domains, func(i, j int) bool { return summary.Domains[i].Domain < summary.Domains[j].Domain })
	domainBody, err := json.Marshal(summary.Domains)
	if err != nil {
		return authorityBlockSnapshotSummary{}, fmt.Errorf("encode snapshot domain set: %w", err)
	}
	domainDigest := sha256.Sum256(domainBody)
	summary.DomainSetSHA256 = hex.EncodeToString(domainDigest[:])
	return summary, nil
}

func authorityBlockValidateSnapshotReceipt(snapshot raft.Snapshot, info clustermeta.LocalSnapshotInfo) error {
	if snapshot.Generation == 0 || snapshot.LastIncludedIndex == 0 || snapshot.LastIncludedTerm == 0 ||
		snapshot.Applied != snapshot.LastIncludedIndex || snapshot.Commit < snapshot.Applied {
		return fmt.Errorf("snapshot receipt has an invalid Raft cut")
	}
	if info.Generation != snapshot.Generation ||
		info.LastIncludedIndex != snapshot.LastIncludedIndex ||
		info.LastIncludedTerm != snapshot.LastIncludedTerm ||
		info.Commit != snapshot.Commit || info.Applied != snapshot.Applied {
		return fmt.Errorf("local snapshot inspection returned a different cut")
	}
	if len(snapshot.Payload) == 0 || !authorityBlockHashRE.MatchString(info.Authority.HeadHash) {
		return fmt.Errorf("local snapshot inspection returned a different authority prefix")
	}
	if len(info.Journal) == 0 || uint64(len(info.Journal)) != info.Authority.Applied {
		return fmt.Errorf("local snapshot omits authority journal identity")
	}
	previous := ""
	for index, entry := range info.Journal {
		if entry.Sequence != uint64(index+1) || !authorityBlockHashRE.MatchString(entry.Hash) ||
			(index > 0 && entry.Previous != previous) {
			return fmt.Errorf("local snapshot journal entry %d has invalid identity", index+1)
		}
		previous = entry.Hash
	}
	last := info.Journal[len(info.Journal)-1]
	if last.Sequence != info.Authority.Applied || last.Hash != info.Authority.HeadHash {
		return fmt.Errorf("local snapshot journal tail differs from the Authority applied prefix")
	}
	if len(info.Authority.DomainApplied) != len(info.Domains) {
		return fmt.Errorf("local snapshot domain set differs from Authority watermarks")
	}
	seen := make(map[string]struct{}, len(info.Domains))
	previousDomain := ""
	hasNamespace := false
	for _, domain := range info.Domains {
		if domain.Domain == "" || domain.Version == 0 || (previousDomain != "" && domain.Domain <= previousDomain) {
			return fmt.Errorf("local snapshot domains are invalid or unsorted")
		}
		if _, duplicate := seen[domain.Domain]; duplicate {
			return fmt.Errorf("local snapshot repeats domain %q", domain.Domain)
		}
		seen[domain.Domain] = struct{}{}
		previousDomain = domain.Domain
		if domain.Domain == "namespace" {
			hasNamespace = true
		}
		if domain.Applied > info.Authority.Applied || info.Authority.DomainApplied[domain.Domain] != domain.Applied {
			return fmt.Errorf("local snapshot domain %q applied prefix differs from Authority", domain.Domain)
		}
	}
	if !hasNamespace {
		return fmt.Errorf("local snapshot omits namespace domain identity")
	}
	return nil
}

func authorityBlockCloseNode(node *namespaceSnapshotTestNode) []string {
	if node == nil || node.closed {
		return []string{}
	}
	node.closed = true
	errorsFound := make([]string, 0, 2)
	// Stop and join Raft Apply before closing the database that Apply borrows
	// through Engine.
	if err := node.authority.Close(); err != nil {
		errorsFound = append(errorsFound, "authority: "+err.Error())
	}
	if err := node.engine.Close(); err != nil {
		errorsFound = append(errorsFound, "namespace engine: "+err.Error())
	}
	if node.cancel != nil {
		node.cancel()
	}
	return errorsFound
}

func authorityBlockRunCold(t *testing.T, cfg authorityBlockFaultConfig) {
	t.Helper()
	baseline, err := authorityBlockReadBaseline(cfg)
	if err != nil {
		t.Fatal(err)
	}
	operation, err := authorityBlockReadOperation(cfg)
	if err != nil {
		t.Fatal(err)
	}
	lifetimeCtx, lifetimeCancel := context.WithCancel(context.Background())
	defer lifetimeCancel()
	observation := authorityBlockColdEvent{
		authorityBlockFaultEvent: authorityBlockEventEnvelope(cfg, "cold-verify-ok"),
		Status:                   "complete", Stage: "open", Names: append([]string(nil), baseline.Names...),
		Consistency: make(map[string]bool), CloseErrors: []string{},
	}
	startupCtx, startupCancel := context.WithTimeout(lifetimeCtx, cfg.timeout)
	node, selected, source, installInfo, openErr := authorityBlockOpenCold(
		startupCtx, lifetimeCtx, cfg, &observation,
	)
	startupCancel()
	observation.SelectedSnapshot = selected
	observation.SnapshotSource = source
	observation.ReceiptSuccess = operation.ReceiptValid
	observation.ReceiptSnapshot = operation.SnapshotReceipt
	if installInfo != nil {
		observation.InstallInfo = installInfo
	}
	if openErr != nil {
		observation.Status = "refused"
		observation.Refusal = openErr.Error()
		if err = authorityBlockPublish(cfg, "cold-verify-ok", observation); err != nil {
			t.Fatal(err)
		}
		return
	}
	defer func() { _ = authorityBlockCloseNode(node) }()
	refuse := func(stage string, failure error) {
		observation.Status = "refused"
		observation.Stage = stage
		observation.Refusal = failure.Error()
		observation.CloseErrors = authorityBlockCloseNode(node)
		if publishErr := authorityBlockPublish(cfg, "cold-verify-ok", observation); publishErr != nil {
			t.Fatal(publishErr)
		}
	}

	if node.namespace == nil {
		refuse("open-namespace", fmt.Errorf("cold opening returned no namespace view"))
		return
	}
	observationCtx, observationCancel := context.WithTimeout(lifetimeCtx, cfg.timeout)
	observation.NamespaceMarker, err = meta.ReadReplicatedSequence(observationCtx, node.engine, "namespace")
	observationCancel()
	if err != nil {
		refuse("read-namespace-marker", err)
		return
	}
	observation.AuthorityStatus = node.authority.Status()
	observation.RaftStatus = node.authority.RaftStatus()
	observation.Lookups = authorityBlockObserveNames(node.namespace, baseline.Names)
	if digest, digestErr := authorityBlockSummarizeNamespace(node.namespace); digestErr != nil {
		observation.NamespaceDigestError = digestErr.Error()
	} else {
		observation.NamespaceDigest = &digest
	}
	snapshot := node.namespace.Snapshot()
	if err = snapshot.Validate(); err != nil {
		observation.SnapshotValidateError = err.Error()
	} else {
		observation.SnapshotValid = true
	}
	namespaceWatermark, ok := observation.AuthorityStatus.DomainApplied["namespace"]
	observation.Consistency["authority_prefix_stable"] =
		observation.AuthorityStatus.Last == observation.AuthorityStatus.Committed &&
			observation.AuthorityStatus.Applied == observation.AuthorityStatus.Committed &&
			!observation.AuthorityStatus.Pending
	observation.Consistency["authority_active_ready"] = observation.AuthorityStatus.Active && observation.AuthorityStatus.Ready
	observation.Consistency["namespace_watermark_matches_marker"] = ok && namespaceWatermark == observation.NamespaceMarker
	observation.Consistency["raft_prefix_stable"] =
		observation.RaftStatus.Commit == observation.RaftStatus.Applied &&
			observation.RaftStatus.SnapshotIndex <= observation.RaftStatus.Applied &&
			observation.RaftStatus.Last >= observation.RaftStatus.Commit
	observation.Consistency["raft_ready"] = observation.RaftStatus.Ready && observation.RaftStatus.VotingReady &&
		observation.RaftStatus.Error == ""
	observation.Consistency["snapshot_valid"] = observation.SnapshotValid
	observation.Consistency["authority_term_matches_raft"] =
		observation.AuthorityStatus.Term == observation.RaftStatus.Term
	observation.Consistency["authority_leader_matches_raft"] =
		observation.AuthorityStatus.LeaderID == observation.RaftStatus.LeaderID
	observation.CloseErrors = authorityBlockCloseNode(node)
	if err = authorityBlockPublish(cfg, "cold-verify-ok", observation); err != nil {
		t.Fatal(err)
	}
}

func authorityBlockReadBaseline(cfg authorityBlockFaultConfig) (authorityBlockBaselineEvent, error) {
	var event authorityBlockBaselineEvent
	body, err := authorityBlockReadFile(cfg.baseline)
	if err != nil {
		return event, err
	}
	if err = json.Unmarshal(body, &event); err != nil {
		return event, err
	}
	if event.Format != authorityBlockFaultFormat || event.Event != "baseline-ready" ||
		event.Token != cfg.token || event.Case != cfg.caseName || event.Scenario != cfg.scenario {
		return event, fmt.Errorf("baseline-ready event identity mismatch")
	}
	return event, nil
}

func authorityBlockReadOperation(cfg authorityBlockFaultConfig) (authorityBlockActionResultEvent, error) {
	var event authorityBlockActionResultEvent
	body, err := authorityBlockReadFile(cfg.operation)
	if err != nil {
		return event, err
	}
	if err = json.Unmarshal(body, &event); err != nil {
		return event, err
	}
	if event.Format != authorityBlockFaultFormat || event.Event != "operation-result" ||
		event.Token != cfg.token || event.Case != cfg.caseName || event.Scenario != cfg.scenario {
		return event, fmt.Errorf("operation-result event identity mismatch")
	}
	return event, nil
}

func authorityBlockOpenCold(startupCtx, raftCtx context.Context, cfg authorityBlockFaultConfig, observation *authorityBlockColdEvent) (*namespaceSnapshotTestNode, *authorityBlockSnapshotSummary, string, *meta.NamespaceInstallInfo, error) {
	authority, err := clustermeta.Open(snapshotTestAuthorityConfig(filepath.Join(cfg.root, "authority")))
	if err != nil {
		observation.Stage = "authority-open"
		return nil, nil, "", nil, err
	}
	closed := false
	var base *meta.BoltEngine
	var engine *Engine
	defer func() {
		if closed {
			return
		}
		// Authority owns the Raft goroutine whose Apply callback borrows the
		// namespace Engine. Stop and join it before either database handle.
		if closeErr := authority.Close(); closeErr != nil && observation != nil {
			observation.CloseErrors = append(observation.CloseErrors, "authority: "+closeErr.Error())
		}
		if engine != nil {
			if closeErr := engine.Close(); closeErr != nil && observation != nil {
				observation.CloseErrors = append(observation.CloseErrors, "namespace engine: "+closeErr.Error())
			}
		} else if base != nil {
			if closeErr := base.Close(); closeErr != nil && observation != nil {
				observation.CloseErrors = append(observation.CloseErrors, "namespace base: "+closeErr.Error())
			}
		}
	}()
	raftConfig := snapshotTestRaftConfig(filepath.Join(cfg.root, "authority"))
	pending, err := authority.PendingWeightedSnapshot(startupCtx, raftConfig)
	if err != nil {
		observation.Stage = "pending-snapshot"
		return nil, nil, "", nil, err
	}
	if pending == nil {
		observation.Stage = "open-existing-native"
		closeErr := authority.Close()
		closed = true
		if closeErr != nil {
			observation.CloseErrors = append(observation.CloseErrors, "authority: "+closeErr.Error())
			return nil, nil, "", nil, closeErr
		}
		node, openErr := openNamespaceSnapshotTestNodeWithRaftContext(startupCtx, raftCtx, cfg.root, false)
		if openErr != nil {
			observation.Stage = "authority-or-native-open"
			return nil, nil, "", nil, openErr
		}
		if node.cancel == nil {
			node.cancel = func() {}
		}
		namespace, openNamespaceErr := meta.OpenNamespace(startupCtx, node.engine)
		if openNamespaceErr != nil {
			observation.CloseErrors = append(observation.CloseErrors, authorityBlockCloseNode(node)...)
			observation.Stage = "open-existing-namespace"
			return nil, nil, "", nil, openNamespaceErr
		}
		node.namespace = namespace
		return node, nil, "wal-only", nil, nil
	}
	info, err := authority.InspectLocalSnapshot(startupCtx, *pending)
	if err != nil {
		observation.Stage = "inspect-selected-snapshot"
		return nil, nil, "", nil, err
	}
	if err = authorityBlockValidateSnapshotReceipt(*pending, info); err != nil {
		observation.Stage = "validate-selected-snapshot-receipt"
		return nil, nil, "", nil, err
	}
	summary, err := authorityBlockSummarizeSnapshot(*pending, &info)
	if err != nil {
		observation.Stage = "summarize-selected-snapshot-receipt"
		return nil, nil, "", nil, err
	}
	summary.Source = "pending"
	var domain *clustermeta.SnapshotDomain
	for index := range info.Domains {
		if info.Domains[index].Domain == "namespace" {
			domain = &info.Domains[index]
			break
		}
	}
	if domain == nil {
		observation.Stage = "namespace-domain"
		return nil, &summary, "pending", nil, fmt.Errorf("selected snapshot omits namespace domain")
	}
	installParent := filepath.Join(cfg.root, "cold-namespace-"+cfg.token)
	if err = os.Mkdir(installParent, 0o700); err != nil {
		observation.Stage = "create-cold-install-parent"
		return nil, &summary, "pending", nil, err
	}
	observation.InstalledPath = filepath.Join(installParent, "namespace.db")
	domainDigest := sha256.Sum256(domain.Payload)
	installInfo, err := meta.InstallFreshNamespace(
		startupCtx, bytes.NewReader(domain.Payload),
		meta.Options{Path: observation.InstalledPath, Engine: meta.EngineBolt},
		meta.NamespaceExpectation{
			Domain: domain.Domain, AppliedSequence: domain.Applied,
			Bytes: int64(len(domain.Payload)), SHA256: hex.EncodeToString(domainDigest[:]),
		},
		meta.NamespaceLimits{},
	)
	if err != nil {
		observation.Stage = "install-selected-namespace"
		return nil, &summary, "pending", nil, err
	}
	base, err = meta.OpenBolt(observation.InstalledPath, meta.BoltOptions{SyncPolicy: meta.SyncAlways})
	if err != nil {
		observation.Stage = "open-installed-namespace"
		return nil, &summary, "pending", &installInfo, err
	}
	engine, err = NewEngine(base, authority, "namespace")
	if err != nil {
		observation.Stage = "register-installed-namespace"
		return nil, &summary, "pending", &installInfo, err
	}
	if err = authority.StartWeightedRaft(raftCtx, raftConfig, func(context.Context, clustermeta.Status) error { return nil }); err != nil {
		observation.Stage = "start-selected-building"
		return nil, &summary, "pending", &installInfo, err
	}
	if _, err = waitNamespaceSnapshotNodeReady(startupCtx, authority); err != nil {
		observation.Stage = "activate-selected-building"
		return nil, &summary, "pending", &installInfo, err
	}
	volumeFormat, err := fsformat.New(64 << 10)
	if err != nil {
		observation.Stage = "select-volume-format"
		return nil, &summary, "pending", &installInfo, err
	}
	storedFormat, found, readErr := meta.ReadFormat(startupCtx, engine)
	if readErr != nil {
		observation.Stage = "read-selected-volume-format"
		return nil, &summary, "pending", &installInfo, readErr
	}
	if !found || !storedFormat.Equal(volumeFormat) {
		observation.Stage = "verify-selected-volume-format"
		return nil, &summary, "pending", &installInfo, fmt.Errorf("cold namespace format marker is missing or differs from expected")
	}
	namespace, err := meta.OpenNamespace(startupCtx, engine)
	if err != nil {
		observation.Stage = "open-selected-namespace"
		return nil, &summary, "pending", &installInfo, err
	}
	closed = true
	node := &namespaceSnapshotTestNode{
		ctx: startupCtx, root: cfg.root, authority: authority, base: base, engine: engine,
		namespace: namespace,
	}
	return node, &summary, "pending", &installInfo, nil
}
