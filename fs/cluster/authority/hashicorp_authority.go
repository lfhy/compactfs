package authority

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hashicorp/raft"
	"github.com/lfhy/compactfs/utils/hashicorpraft"
	weightedraft "github.com/lfhy/compactfs/utils/raft"
	bolt "go.etcd.io/bbolt"
)

// authorityHashiCorpRaft owns one single-use upstream Raft node. Authority
// remains the only application state machine: every proposal is a canonical
// Authority command and every committed log is applied through RaftFSMHooks.
type authorityHashiCorpRaft struct {
	node                *hashicorpraft.Node
	cancel              context.CancelFunc
	done                chan struct{}
	once                sync.Once
	activeTerm          atomic.Uint64
	activation          atomic.Uint64
	replaying           atomic.Bool
	suspended           atomic.Bool
	firstStartHeld      bool
	firstStartVerifyCut bool
	// firstStartConversionVerified latches the source-cut readback after the
	// first activation succeeds. Later leader terms may legitimately advance
	// the Authority journal, so they must continue checking static conversion
	// evidence without comparing the live cut to the historical receipt.
	firstStartConversionVerified atomic.Bool
	poisonMu                     sync.RWMutex
	poisonErr                    error
	activateMu                   sync.RWMutex
	activateErr                  string
}

func (r *authorityHashiCorpRaft) setActivationError(err error) {
	r.activateMu.Lock()
	if err == nil {
		r.activateErr = ""
	} else {
		r.activateErr = err.Error()
	}
	r.activateMu.Unlock()
}

func (r *authorityHashiCorpRaft) activationError() string {
	r.activateMu.RLock()
	defer r.activateMu.RUnlock()
	return r.activateErr
}

func (r *authorityHashiCorpRaft) poison(err error) {
	if err == nil {
		return
	}
	r.poisonMu.Lock()
	first := r.poisonErr == nil
	if first {
		r.poisonErr = err
	}
	r.poisonMu.Unlock()
	if first {
		// A poisoned FSM already fails Ready closed, but silently waiting for a
		// later request hides the original durable-state error from operators.
		fmt.Fprintf(os.Stderr, "compactfs Authority HashiCorp FSM poisoned: %v\n", err)
	}
	r.activeTerm.Store(0)
}

func (r *authorityHashiCorpRaft) poisoned() error {
	r.poisonMu.RLock()
	defer r.poisonMu.RUnlock()
	return r.poisonErr
}

func (r *authorityHashiCorpRaft) decorate(s *Status) {
	r.decorateStatus(s, r.node.Status())
}

// decorateStatus projects one already-captured upstream status into the
// Authority status. Callers that have just completed VerifyLeader/ReadBarrier
// can reuse that same point-in-time observation; the final proposal or apply
// check still performs its own fresh leadership validation.
func (r *authorityHashiCorpRaft) decorateStatus(s *Status, v hashicorpraft.Status) {
	s.Consensus = string(EngineHashiCorpRaft)
	s.Role = Follower
	s.Term, s.LeaderID = v.Term, v.LeaderID
	s.VotingReady = v.Started
	s.Activation = r.activation.Load()
	if v.State == "Leader" {
		s.Role = Leader
	}
	poisoned := r.poisoned() != nil
	// Ready is the serving runtime's lifecycle state, not write/read admission.
	// Upstream Applied counts dispatch to the FSM; a full dispatch queue may
	// temporarily trail Commit even for this already activated leader. Keep
	// that generation alive while its original admission barriers/native prefix
	// checks wait. Initial activation and every actual operation still require
	// the original complete prefix; role/term changes and fences remain closed.
	dispatchBacklog := v.Started && v.State == "Leader" && v.Term != 0 &&
		v.Leader != "" && v.LeaderID == v.NodeID && s.Activation != 0 &&
		r.activeTerm.Load() == v.Term && !r.suspended.Load() && v.Applied < v.Commit
	s.Ready = v.Started && !poisoned && (v.Ready || dispatchBacklog)
	s.Active = s.Ready && s.Role == Leader && !r.suspended.Load() && r.activeTerm.Load() == v.Term
}

func (r *authorityHashiCorpRaft) engineStatus() weightedraft.Status {
	v := r.node.Status()
	poison := r.poisoned()
	role := strings.ToLower(v.State)
	if v.State == "Leader" {
		role = "leader"
	} else if v.State != "Follower" && v.State != "Candidate" {
		role = "follower"
	}
	status := weightedraft.Status{
		VotingReady: v.Started,
		Term:        v.Term,
		Role:        role,
		LeaderID:    v.LeaderID,
		Commit:      v.Commit,
		Applied:     v.Applied,
		Last:        v.Last,
		Ready:       v.Ready && poison == nil,
	}
	if poison != nil {
		status.Error = poison.Error()
	} else {
		status.Error = r.activationError()
	}
	return status
}

// StartHashiCorpRaft opens the persisted Authority journal under its engine
// marker and starts one upstream HashiCorp Raft node in Authority-owned
// storage. The activation callback runs after a fresh quorum-verified read
// barrier for every leader term. It may use Bootstrap to seed an empty domain;
// ordinary Transact calls remain unavailable until the callback succeeds.
func (a *Authority) StartHashiCorpRaft(ctx context.Context, activate func(context.Context, Status) error) error {
	if a.cfg.Hashicorp == nil {
		return errors.New("HashiCorp runtime configuration is required")
	}
	if activate == nil {
		return errors.New("HashiCorp activation callback is required")
	}
	if err := a.acquire(ctx); err != nil {
		return err
	}
	defer a.release()
	a.mu.RLock()
	existing := a.hashicorp
	startupPoison := a.hashicorpPoison
	closed := a.closed
	a.mu.RUnlock()
	if closed {
		return ErrClosed
	}
	if existing != nil {
		return errors.New("HashiCorp Raft already started")
	}
	if startupPoison != nil {
		return fmt.Errorf("%w: previous HashiCorp startup poisoned Authority: %w", ErrNotReady, startupPoison)
	}
	if a.raft != nil {
		return errors.New("authority already runs a consensus runtime")
	}
	if err := a.db.View(checkRestoreComplete); err != nil {
		return err
	}
	snapshotPeers, err := a.hashicorpSnapshotPeersIfPresent()
	if err != nil {
		return err
	}
	if err := a.validateHashiCorpDurableState(); err != nil {
		return err
	}
	if err := a.reconcileHashiCorpNativeState(ctx); err != nil {
		return err
	}
	stateDir := filepath.Join(a.cfg.Directory, hashicorpStateDirName)
	if err := rejectAuthorityMigrationPathSymlinks(stateDir); err != nil {
		return fmt.Errorf("inspect HashiCorp state path: %w", err)
	}
	if err := validateHashiCorpFirstStartServingRuntime(a.cfg.Directory, a.cfg.NodeID); err != nil {
		return fmt.Errorf("validate first-start serving gate before Node.Start: %w", err)
	}
	firstStartHeld, err := hashicorpFirstStartActivationPending(a.cfg.Directory)
	if err != nil {
		return fmt.Errorf("inspect HashiCorp first-start activation state: %w", err)
	}
	if err := a.validateHashiCorpFirstStartRestoreRuntime(); err != nil {
		return fmt.Errorf("validate HashiCorp first-start restore sidecar: %w", err)
	}
	if firstStartHeld {
		if err := validateHashiCorpFirstStartActivationHoldRuntime(a.cfg.Directory); err != nil {
			return fmt.Errorf("HashiCorp first-start activation hold is required before Node.Start: %w", err)
		}
	}
	if err := os.MkdirAll(stateDir, 0o700); err != nil {
		return fmt.Errorf("create HashiCorp state directory: %w", err)
	}
	hooks, err := a.RaftFSMHooks()
	if err != nil {
		return err
	}
	life, cancel := context.WithCancel(ctx)
	r := &authorityHashiCorpRaft{cancel: cancel, done: make(chan struct{}), firstStartHeld: firstStartHeld, firstStartVerifyCut: firstStartHeld}
	// A failed local apply is a committed, potentially partial native update.
	// Poison the Authority runtime before any subsequent caller can submit on
	// this process; restart/reconciliation is required.
	apply := hooks.Apply
	hooks.Apply = func(applyCtx context.Context, log *raft.Log) any {
		if poison := r.poisoned(); poison != nil {
			return fmt.Errorf("%w: authority FSM is poisoned: %w", ErrIndeterminate, poison)
		}
		value := apply(applyCtx, log)
		if applyErr, ok := value.(error); ok && applyErr != nil {
			r.poison(applyErr)
		}
		return value
	}
	restore := hooks.Restore
	hooks.Restore = func(restoreCtx context.Context, meta hashicorpraft.SnapshotMeta, payload []byte) error {
		err := restore(restoreCtx, meta, payload)
		if err == nil {
			// The restored image is authoritative. Require a new quorum-verified
			// activation before this process can write again.
			r.activeTerm.Store(0)
		} else {
			r.poison(err)
		}
		return err
	}
	options := a.cfg.Hashicorp.options(a.cfg, stateDir)
	options.SnapshotPeerNodeIDs = snapshotPeers
	node, err := hashicorpraft.Open(options)
	if err != nil {
		cancel()
		return fmt.Errorf("open HashiCorp Raft: %w", err)
	}
	r.node = node
	if a.beforeHashicorpRuntimePublish != nil {
		a.beforeHashicorpRuntimePublish()
	}
	a.mu.Lock()
	a.hashicorp = r
	a.mu.Unlock()
	r.replaying.Store(true)
	err = node.Start(life, hooks)
	if poison := r.poisoned(); poison != nil {
		if err == nil {
			err = fmt.Errorf("startup FSM restore poisoned Authority: %w", poison)
		} else {
			err = errors.Join(err, poison)
		}
	}
	if err != nil {
		r.replaying.Store(false)
		// Signal callback cancellation before joining its apply ownership.
		// A native Apply can hold raftApplyMu while waiting for life to end.
		cancel()
		if poison := r.poisoned(); poison != nil {
			a.mu.Lock()
			if a.hashicorpPoison == nil {
				a.hashicorpPoison = poison
			}
			a.mu.Unlock()
		}
		_ = node.Close()
		a.raftApplyMu.Lock()
		a.startupControlReplay = nil
		a.raftApplyMu.Unlock()
		// activationLoop owns done after a successful Start.  On this
		// pre-activation failure no loop was launched, so close it here so a
		// concurrent Authority.Close cannot wait forever for a lifecycle that
		// will never run.
		close(r.done)
		a.mu.Lock()
		if a.hashicorp == r {
			a.hashicorp = nil
		}
		a.mu.Unlock()
		return fmt.Errorf("start HashiCorp Raft: %w", err)
	}
	r.replaying.Store(false)
	go r.activationLoop(life, a, activate)
	return nil
}

// validateHashiCorpDurableState prevents a restored Authority journal from
// silently starting a fresh empty consensus group. Once the application log
// contains committed history, matching HashiCorp identity and log state must
// already exist unless the database is a verified offline migration target
// whose fresh static group has not been bootstrapped yet. The adapter's
// bootstrap fence remains responsible for validating any existing state.
func (a *Authority) validateHashiCorpDurableState() error {
	status := a.Status()
	if status.Last == 0 {
		return nil
	}
	stateDir := filepath.Join(a.cfg.Directory, hashicorpStateDirName)
	info, err := os.Lstat(stateDir)
	if errors.Is(err, os.ErrNotExist) {
		// An offline engine migration copies the stable Authority/native cut but
		// cannot copy a HashiCorp Raft log.  Permit exactly this fresh static
		// group bootstrap when the destination database carries the canonical
		// migration manifest and stamp.  The first successful Start creates the
		// identity, raft store, bootstrap marker and snapshots; any partial state
		// is rejected below on a later attempt.
		if err := a.validateHashiCorpMigrationBootstrap(status); err != nil {
			return err
		}
		return nil
	}
	if err != nil {
		return fmt.Errorf("inspect HashiCorp state directory: %w", err)
	}
	if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("HashiCorp state %s is not a regular directory", stateDir)
	}
	for _, name := range []string{hashicorpEngineMarkerFileName, hashicorpStoreFileName} {
		path := filepath.Join(stateDir, name)
		info, err := os.Lstat(path)
		if err != nil {
			return fmt.Errorf("HashiCorp Authority history requires durable %s: %w", path, err)
		}
		if !info.Mode().IsRegular() {
			return fmt.Errorf("HashiCorp Authority %s is %s, want regular file", path, info.Mode().Type())
		}
	}
	return nil
}

// validateHashiCorpTargetManifestIfPresent binds an operator-published target
// member manifest to the same Authority migration cut whenever the file is
// present. The file is optional for ordinary already-materialized runtimes;
// its presence can never weaken the migration gate or authorize fresh
// multi-member bootstrap without durable Raft state.
func (a *Authority) validateHashiCorpTargetManifestIfPresent() error {
	_, err := a.hashicorpSnapshotPeersIfPresent()
	return err
}

// hashicorpSnapshotPeersIfPresent derives producer provenance only from the
// same fully validated manifest used by runtime startup. The v2 snapshot still
// carries the producer's original NodeID/PeerNodeID; local engine identity and
// bootstrap markers remain unchanged. No manifest keeps the legacy rule.
func (a *Authority) hashicorpSnapshotPeersIfPresent() (map[string]string, error) {
	path := HashiCorpTargetManifestPath(a.cfg.Directory)
	if _, err := os.Lstat(path); errors.Is(err, os.ErrNotExist) {
		if _, receiptErr := os.Lstat(AuthorityConversionReceiptPath(a.cfg.Directory)); receiptErr == nil {
			return nil, fmt.Errorf("%w: HashiCorp conversion receipt requires a target manifest", ErrMigrationMismatch)
		} else if !errors.Is(receiptErr, os.ErrNotExist) {
			return nil, fmt.Errorf("%w: inspect HashiCorp conversion receipt: %v", ErrMigrationMismatch, receiptErr)
		}
		return nil, nil
	} else if err != nil {
		return nil, fmt.Errorf("inspect HashiCorp target manifest: %w", err)
	}
	target, err := LoadHashiCorpTargetManifest(path)
	if err != nil {
		return nil, fmt.Errorf("HashiCorp target manifest rejected: %w", err)
	}
	if err := validateHashiCorpTargetManifestForRuntime(target, a.cfg); err != nil {
		return nil, fmt.Errorf("HashiCorp target manifest rejected by runtime preflight: %w", err)
	}
	authority, exists, err := readAuthorityMigration(a.cfg.Directory)
	if err != nil {
		return nil, fmt.Errorf("read Authority migration for target manifest: %w", err)
	}
	if !exists {
		return nil, fmt.Errorf("HashiCorp target manifest rejected: Authority migration manifest is missing")
	}
	if err := ValidateHashiCorpTargetManifestForAuthority(target, authority); err != nil {
		return nil, fmt.Errorf("HashiCorp target manifest rejected: %w", err)
	}
	// A receipt-bearing initializing seed must still prove that the opened
	// Authority database is exactly the source cut before its first
	// activation.  Once Node.Start has completed the bootstrap marker, later
	// writes are legitimate and the receipt is only static migration evidence;
	// comparing the live cut here would reject every cold restart after the
	// first post-cut transaction.  The activation loop performs the same
	// one-time live readback and latches it for the current runtime.
	pending, markerErr := hashicorpFirstStartActivationPending(a.cfg.Directory)
	if markerErr != nil {
		return nil, fmt.Errorf("inspect HashiCorp first-start bootstrap marker: %w", markerErr)
	}
	// A fresh seed or a follower has not crossed its local leader barrier yet;
	// its live cut may legitimately be empty or already ahead of the receipt.
	// The status helper allows a complete post-cut prefix to use static
	// evidence, while a durable pre-callback attempt always resumes a strict
	// source-cut readback after a crash.
	verifyCut := false
	if pending {
		verifyCut, markerErr = hashicorpFirstStartActivationVerifyCut(a, a.cfg.Directory, a.Status())
		if markerErr != nil {
			return nil, fmt.Errorf("inspect HashiCorp activation cut: %w", markerErr)
		}
	}
	if err := a.validateHashiCorpConversionEvidenceWithCut(authority, target, verifyCut); err != nil {
		return nil, err
	}
	// The effective producer map follows the membership plan, not the
	// immutable original target set: an online AddVoter introduces a voter
	// absent from hashicorp-target.json, while a removed voter may remain in
	// the historical manifest. Plan identity fields are mandatory for added
	// voters; original voters fall back to their manifest identity.
	peers := make(map[string]string, len(target.Members))
	targetByID := make(map[string]HashiCorpTargetMember, len(target.Members))
	for _, member := range target.Members {
		targetByID[member.NodeID] = member
	}
	if a.cfg.Hashicorp != nil && a.cfg.Hashicorp.Membership != nil {
		for _, member := range a.cfg.Hashicorp.Membership.Members {
			peer := member.PeerNodeID
			if peer == "" {
				original, ok := targetByID[member.ID]
				if !ok {
					return nil, fmt.Errorf("%w: plan-added member %q has no identity binding", ErrMigrationMismatch, member.ID)
				}
				peer = original.PeerNodeID
			}
			if peer == "" || peer == member.ID {
				return nil, fmt.Errorf("%w: invalid snapshot producer binding for %q", ErrMigrationMismatch, member.ID)
			}
			for node, existing := range peers {
				if existing == peer {
					return nil, fmt.Errorf("%w: snapshot producer peer %q is bound to both %q and %q", ErrMigrationMismatch, peer, node, member.ID)
				}
			}
			peers[member.ID] = peer
		}
		return peers, nil
	}
	for _, member := range target.Members {
		peers[member.NodeID] = member.PeerNodeID
	}
	return peers, nil
}

// hashicorpControlSourceMember reports whether nodeID is authorized to have
// produced a migration-fence control command. The immutable static members
// remain authoritative when no membership plan is installed. A plan-widened
// runtime must instead use the complete planned voter history: an online
// AddVoter may have installed the fence from a member absent from
// hashicorp-target.json, while a removed voter can still own an older durable
// control record. Plan history is never synthesized from live Raft status.
func (a *Authority) hashicorpControlSourceMember(nodeID string) bool {
	if a.cfg.Hashicorp == nil || nodeID == "" {
		return false
	}
	if plan := a.cfg.Hashicorp.Membership; plan != nil {
		for _, member := range plan.Members {
			if member.ID == nodeID {
				return true
			}
		}
		for _, member := range plan.PreviousMembers {
			if member.ID == nodeID {
				return true
			}
		}
		return false
	}
	for _, member := range a.cfg.Hashicorp.Members {
		if member.ID == nodeID {
			return true
		}
	}
	return false
}

// validateHashiCorpConversionEvidence is an explicit opt-in gate for the
// offline non-empty weighted-to-HashiCorp conversion path. Ordinary
// already-materialized HashiCorp runtimes remain compatible when no receipt is
// present; once the receipt marker exists, startup requires both the strict
// receipt/target binding and a complete post-materialization member inventory.
// The inventory is evidence only: it does not import WAL or replace the
// HashiCorp startup validator.
func (a *Authority) validateHashiCorpConversionEvidence(authority AuthorityMigrationManifest, target HashiCorpTargetManifest) error {
	return a.validateHashiCorpConversionEvidenceWithCut(authority, target, true)
}

func (a *Authority) validateHashiCorpConversionEvidenceWithCut(authority AuthorityMigrationManifest, target HashiCorpTargetManifest, verifyCut bool) error {
	receiptPath := AuthorityConversionReceiptPath(a.cfg.Directory)
	if _, err := os.Lstat(receiptPath); errors.Is(err, os.ErrNotExist) {
		return nil
	} else if err != nil {
		return fmt.Errorf("%w: inspect HashiCorp conversion receipt: %v", ErrMigrationMismatch, err)
	}
	if a.Status().Last == 0 {
		return fmt.Errorf("HashiCorp conversion receipt requires a non-empty Authority cut")
	}
	receipt, err := LoadAuthorityConversionReceipt(receiptPath)
	if err != nil {
		return fmt.Errorf("HashiCorp conversion receipt rejected: %w", err)
	}
	if err := ValidateAuthorityConversionReceiptForTarget(receipt, authority, target); err != nil {
		return fmt.Errorf("HashiCorp conversion receipt rejected: %w", err)
	}
	if verifyCut {
		if err := validateHashiCorpConversionStatus(a.Status(), receipt); err != nil {
			return fmt.Errorf("HashiCorp conversion cut readback rejected: %w", err)
		}
	}
	inventoryPath := AuthorityConversionInventoryPath(a.cfg.Directory)
	if _, err := os.Lstat(inventoryPath); err != nil {
		return fmt.Errorf("%w: HashiCorp conversion inventory is required: %v", ErrMigrationMismatch, err)
	}
	if _, err := LoadHashiCorpTargetStateInventory(inventoryPath, target); err != nil {
		return fmt.Errorf("HashiCorp conversion inventory rejected: %w", err)
	}
	return nil
}

// validateHashiCorpConversionStatus binds the Authority database cut opened by
// the target runtime to the exact source cut captured in the conversion
// receipt. The receipt and inventory are portable evidence files; neither is
// sufficient if the copied Authority journal or its native watermarks drifted
// before Node.Start or after snapshot restore.
func validateHashiCorpConversionStatus(status Status, receipt AuthorityConversionReceipt) error {
	if status.Last != receipt.JournalEntries || status.Committed != receipt.JournalEntries || status.Applied != receipt.JournalEntries || status.Pending || status.HeadHash != receipt.JournalHeadHash {
		return fmt.Errorf("%w: Authority journal cut differs from conversion receipt", ErrMigrationMismatch)
	}
	if len(status.DomainApplied) != len(receipt.NativeDomains) {
		return fmt.Errorf("%w: Authority native watermark set differs from conversion receipt", ErrMigrationMismatch)
	}
	for _, domain := range receipt.NativeDomains {
		if status.DomainApplied[domain.Domain] != domain.Applied {
			return fmt.Errorf("%w: Authority native watermark for %q differs from conversion receipt", ErrMigrationMismatch, domain.Domain)
		}
	}
	return nil
}

// validateHashiCorpConversionPrefix proves that a member whose local journal
// has advanced beyond the offline cut still contains the exact converted
// prefix.  A later committed/applied entry is a replicated activation proof,
// but it cannot replace the receipt's cut binding: the entry at the cut and
// every native watermark must still agree with the receipt.
func (a *Authority) validateHashiCorpConversionPrefix(status Status, receipt AuthorityConversionReceipt) error {
	if status.Committed <= receipt.JournalEntries || status.Applied < receipt.JournalEntries || status.Pending {
		return fmt.Errorf("%w: Authority journal has no complete committed prefix after conversion cut", ErrMigrationMismatch)
	}
	entry, err := a.getEntry(receipt.JournalEntries)
	if err != nil {
		return fmt.Errorf("%w: read Authority conversion cut entry: %v", ErrMigrationMismatch, err)
	}
	if entry.Sequence != receipt.JournalEntries || entry.Hash != receipt.JournalHeadHash {
		return fmt.Errorf("%w: Authority conversion cut entry differs from receipt", ErrMigrationMismatch)
	}
	for _, domain := range receipt.NativeDomains {
		if status.DomainApplied[domain.Domain] < domain.Applied {
			return fmt.Errorf("%w: Authority native watermark for %q precedes conversion cut", ErrMigrationMismatch, domain.Domain)
		}
	}
	return nil
}

// validateHashiCorpMigrationBootstrap authorizes the one safe exception to
// the non-empty-history guard: an offline migration has already materialized
// the Authority database at a stable source cut, but the destination static
// Raft group has not yet been bootstrapped.  This is deliberately checked
// against the canonical manifest/stamp and the destination marker rather than
// a caller-provided flag, so an arbitrary Authority history cannot start a new
// consensus group by merely deleting its hashicorp directory.
func (a *Authority) validateHashiCorpMigrationBootstrap(status Status) error {
	manifest, exists, err := readAuthorityMigration(a.cfg.Directory)
	if err != nil {
		return err
	}
	if !exists || manifest.destinationEngine() != hashicorpConsensusEngine {
		return fmt.Errorf("HashiCorp Authority history requires durable consensus state")
	}
	// The executor copies only the Authority journal; it cannot materialize a
	// multi-member HashiCorp WAL, bootstrap marker, or per-member identity.
	// Starting a fresh multi-member group here would therefore create a new
	// consensus history behind a non-empty application cut. Require a
	// pre-materialized durable HashiCorp state directory for production-sized
	// groups; the singleton path remains a narrow test/development bootstrap.
	if len(a.cfg.Hashicorp.Members) != 1 {
		return fmt.Errorf("HashiCorp migration bootstrap requires durable state for %d static members", len(a.cfg.Hashicorp.Members))
	}
	identity, exists, err := readEngineIdentity(a.cfg.Directory)
	if err != nil {
		return err
	}
	if !exists {
		return fmt.Errorf("HashiCorp migration bootstrap is not authorized: destination marker is missing")
	}
	engine, err := identity.consensusEngine()
	if err != nil {
		return err
	}
	if engine != hashicorpConsensusEngine {
		return fmt.Errorf("HashiCorp migration bootstrap is not authorized: destination marker is %s/v%d", engine.ID, engine.Version)
	}
	var stamp migrationStamp
	if err := a.db.View(func(tx *bolt.Tx) error {
		bucket := tx.Bucket([]byte(migrationStampBucket))
		if bucket == nil {
			return fmt.Errorf("destination migration stamp is missing")
		}
		raw := bucket.Get([]byte(migrationStampKey))
		if raw == nil {
			return fmt.Errorf("destination migration stamp is missing")
		}
		if err := json.Unmarshal(raw, &stamp); err != nil {
			return fmt.Errorf("decode destination migration stamp: %w", err)
		}
		return stamp.validate()
	}); err != nil {
		return fmt.Errorf("HashiCorp migration bootstrap is not authorized: %w", err)
	}
	wantStamp := migrationStamp{
		Format: migrationStampFormat, FormatVersion: migrationStampFormatVer,
		MigrationID: manifest.MigrationID, SourceDigest: manifest.SourceDigest,
		Destination: manifest.Destination,
	}
	if stamp != wantStamp {
		return fmt.Errorf("HashiCorp migration bootstrap is not authorized: destination migration stamp differs")
	}
	if err := validateStableMigrationStatus(status); err != nil {
		return fmt.Errorf("HashiCorp migration bootstrap is not authorized: %w", err)
	}
	if status.Consensus != string(EngineHashiCorpRaft) || status.Last == 0 {
		return fmt.Errorf("HashiCorp migration bootstrap requires a non-empty destination cut")
	}
	if migrationCutFromStatus(status, manifest.sourceEngine()) != manifest.Source {
		return fmt.Errorf("HashiCorp migration bootstrap status differs from manifest source cut")
	}
	return nil
}

// reconcileHashiCorpNativeState rebuilds native domains before the upstream
// Raft node starts replaying its committed log. The Authority journal and FSM
// watermark survive a process restart, while domains such as writerlease keep
// their applied state in memory. Replaying only entries above the persisted
// FSM watermark would therefore feed a later fence into an empty state
// machine. Durable domains may skip entries at or below their own watermark;
// a fresh or behind domain receives the missing prefix in sequence order.
//
// The caller must hold the Authority gate and must not have started a
// consensus runtime. A committed tail beyond the persisted Applied prefix is
// applied through applyEntryTx so the Authority status is repaired in the
// same fail-closed path as ordinary FSM replay.
func (a *Authority) reconcileHashiCorpNativeState(ctx context.Context) error {
	a.raftApplyMu.Lock()
	defer a.raftApplyMu.Unlock()
	a.mu.RLock()
	closed := a.closed
	started := a.raft != nil || a.hashicorp != nil
	domains := make(map[string]ApplyFunc, len(a.domains))
	for domain, apply := range a.domains {
		domains[domain] = apply
	}
	watermarks := make(map[string]func(context.Context) (uint64, error), len(a.watermarks))
	for domain, read := range a.watermarks {
		watermarks[domain] = read
	}
	a.mu.RUnlock()
	if closed {
		return ErrClosed
	}
	if started {
		return errors.New("cannot reconcile native state after consensus starts")
	}
	status, _ := a.snapshotState()
	if status.Committed < status.Applied || status.Committed > status.Last {
		return ErrSequence
	}
	if status.Committed == 0 {
		return nil
	}
	if a.cfg.ControlOnly {
		// A control-only copy registers no native domains, so there is nothing
		// to rebuild and no apply function that could accept a committed tail.
		// An unapplied tail would therefore be silently dropped; refuse it and
		// require the operator to finish the tail with the real Meta runtime.
		if status.Last != status.Committed || status.Committed != status.Applied {
			return fmt.Errorf("%w: control-only Authority refuses an unapplied committed tail last=%d committed=%d applied=%d", ErrSequence, status.Last, status.Committed, status.Applied)
		}
		return a.validateWatermarks(ctx)
	}
	native := make(map[string]uint64, len(watermarks))
	for domain, read := range watermarks {
		sequence, err := read(ctx)
		if err != nil {
			return fmt.Errorf("read HashiCorp native watermark %q: %w", domain, err)
		}
		native[domain] = sequence
	}
	// A normal restart has no committed tail and every registered native
	// watermark already equals the durable Authority watermark. Avoid opening
	// one bbolt read transaction per historical entry in that case, but first
	// validate the committed head so a malformed/missing domain marker cannot
	// turn into a false fast-path success.
	if status.Last == status.Committed && status.Committed == status.Applied &&
		a.hashiCorpNativeWatermarksAligned(ctx, status, native) {
		return a.validateWatermarks(ctx)
	}

	baseline := status.Applied
	for sequence := uint64(1); sequence <= status.Committed; {
		if err := ctx.Err(); err != nil {
			return err
		}
		end := sequence + 127
		if end < sequence || end > status.Committed {
			end = status.Committed
		}
		entries, err := a.getEntryBatch(sequence, end)
		if err != nil {
			return fmt.Errorf("read HashiCorp journal sequence %d: %w", sequence, err)
		}
		expected := sequence
		for _, entry := range entries {
			if err := ctx.Err(); err != nil {
				return err
			}
			if entry.Sequence < 1 || entry.Sequence > status.Committed || entry.Sequence != expected {
				return fmt.Errorf("%w: HashiCorp journal sequence %d is outside replay cut", ErrSequence, entry.Sequence)
			}
			if entry.Decision == "" {
				return fmt.Errorf("%w: HashiCorp journal sequence %d is not decided", ErrSequence, entry.Sequence)
			}
			if entry.Sequence > baseline {
				if err := a.applyEntryTx(ctx, entry, nil); err != nil {
					return fmt.Errorf("replay HashiCorp committed tail sequence %d: %w", entry.Sequence, err)
				}
				expected++
				continue
			}
			if entry.Decision != "commit" {
				expected++
				continue
			}
			if _, hasWatermark := watermarks[entry.Domain]; !hasWatermark {
				// Legacy callers may register an in-memory domain without a
				// watermark. Production Meta domains all register one and are
				// checked below.
				expected++
				continue
			}
			if native[entry.Domain] >= entry.Sequence {
				expected++
				continue
			}
			apply := domains[entry.Domain]
			if apply == nil {
				return fmt.Errorf("authority domain %q not registered", entry.Domain)
			}
			if err := apply(ctx, entry.Sequence, entry.Payload); err != nil {
				return fmt.Errorf("replay HashiCorp native domain %q at sequence %d: %w", entry.Domain, entry.Sequence, err)
			}
			native[entry.Domain] = entry.Sequence
			expected++
		}
		if len(entries) == 0 {
			return fmt.Errorf("%w: empty HashiCorp journal replay window at sequence %d", ErrSequence, sequence)
		}
		sequence = entries[len(entries)-1].Sequence + 1
	}
	if err := a.validateWatermarks(ctx); err != nil {
		return fmt.Errorf("validate HashiCorp native replay: %w", err)
	}
	return nil
}

func (a *Authority) hashiCorpNativeWatermarksAligned(ctx context.Context, status Status, native map[string]uint64) bool {
	if err := ctx.Err(); err != nil {
		return false
	}
	for domain, expected := range status.DomainApplied {
		if native[domain] != expected {
			return false
		}
	}
	for domain, sequence := range native {
		if status.DomainApplied[domain] != sequence {
			return false
		}
	}
	// Validate the committed head once before skipping the historical scan.
	// A commit must have persisted its domain watermark; an abort has no native
	// domain effect and is safe to skip.
	head, err := a.getEntry(status.Committed)
	if err != nil || head.Sequence != status.Committed || head.Decision == "" {
		return false
	}
	if head.Decision == "commit" && status.DomainApplied[head.Domain] != status.Committed {
		return false
	}
	return true
}

func (r *authorityHashiCorpRaft) activationLoop(life context.Context, a *Authority, activate func(context.Context, Status) error) {
	defer close(r.done)
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for {
		r.attemptActivation(life, a, activate)
		select {
		case <-life.Done():
			return
		case <-ticker.C:
		}
	}
}

func (r *authorityHashiCorpRaft) attemptActivation(life context.Context, a *Authority, activate func(context.Context, Status) error) {
	if r.poisoned() != nil || r.suspended.Load() || a.migrationFenced() || a.migrationFencePending.Load() {
		return
	}
	if r.firstStartHeld {
		released, err := HashiCorpFirstStartActivationReleased(a.cfg.Directory)
		if err != nil {
			r.setActivationError(fmt.Errorf("validate first-start activation release: %w", err))
			return
		}
		if !released {
			return
		}
	}
	v := r.node.Status()
	if v.State != "Leader" || !v.Ready || v.Term == 0 || r.activeTerm.Load() == v.Term {
		return
	}
	term := v.Term
	attempt, stop := context.WithTimeout(life, a.cfg.ReplicationTimeout)
	defer stop()
	if err := r.node.VerifyLeader(attempt); err != nil {
		r.setActivationError(err)
		return
	}
	if err := r.node.ReadBarrier(attempt); err != nil {
		r.setActivationError(err)
		return
	}
	now := r.node.Status()
	if now.State != "Leader" || now.Term != term || !now.Ready {
		return
	}
	a.raftApplyMu.Lock()
	err := a.validateWatermarks(attempt)
	a.raftApplyMu.Unlock()
	if err != nil {
		r.setActivationError(fmt.Errorf("validate activation watermarks: %w", err))
		return
	}
	status := a.Status()
	if status.Last != status.Committed || status.Applied != status.Committed || status.Pending {
		r.setActivationError(fmt.Errorf("%w: activation requires a complete applied prefix", ErrNotReady))
		return
	}
	if a.migrationFenced() || a.migrationFencePending.Load() {
		return
	}
	if r.firstStartHeld {
		attempted, err := hashicorpFirstStartActivationAttempted(a.cfg.Directory)
		if err != nil {
			r.setActivationError(fmt.Errorf("validate first-start activation attempt: %w", err))
			return
		}
		verifyCut, err := hashicorpFirstStartActivationVerifyCut(a, a.cfg.Directory, status)
		if err != nil {
			r.setActivationError(fmt.Errorf("inspect first-start activation cut: %w", err))
			return
		}
		if !attempted && verifyCut {
			if err := PublishHashiCorpFirstStartActivationAttempt(a.cfg.Directory, time.Now().UTC()); err != nil {
				r.setActivationError(fmt.Errorf("publish first-start activation attempt: %w", err))
				return
			}
		}
		if err := validateHashiCorpFirstStartActivationRuntime(a, a.cfg.Directory, r.firstStartVerifyCut && !r.firstStartConversionVerified.Load() && verifyCut); err != nil {
			r.setActivationError(fmt.Errorf("validate first-start activation evidence: %w", err))
			return
		}
	}
	if err = activate(attempt, status); err != nil {
		r.setActivationError(fmt.Errorf("activation callback: %w", err))
		return
	}
	if a.migrationFenced() || a.migrationFencePending.Load() {
		return
	}
	if err = r.node.ReadBarrier(attempt); err != nil {
		r.setActivationError(fmt.Errorf("activation barrier: %w", err))
		return
	}
	now = r.node.Status()
	if a.migrationFenced() || a.migrationFencePending.Load() || now.State != "Leader" || now.Term != term || !now.Ready || r.poisoned() != nil {
		return
	}
	if r.firstStartHeld {
		complete, completed, err := loadValidatedHashiCorpFirstStartActivationComplete(a.cfg.Directory)
		if err != nil {
			r.setActivationError(fmt.Errorf("validate first-start activation completion: %w", err))
			return
		}
		if completed {
			if complete.ActivatedTerm > term {
				r.setActivationError(fmt.Errorf("%w: first-start activation completion term exceeds current Raft term", ErrMigrationMismatch))
				return
			}
			// Complete records the first successful activation, not every term.
			// Preserve its bytes (also bound by serving authorization) while
			// requiring this term's full quorum/barrier/callback path above.
		} else if r.firstStartConversionVerified.Load() {
			// This process already became active with its historical Complete.
			// Losing that evidence must not create a new term/time identity.
			r.setActivationError(fmt.Errorf("%w: first-start activation completion disappeared after successful activation", ErrMigrationMismatch))
			return
		} else if err := PublishHashiCorpFirstStartActivationComplete(a.cfg.Directory, term, time.Now().UTC()); err != nil {
			r.setActivationError(fmt.Errorf("publish first-start activation completion: %w", err))
			return
		}
	}
	// Filesystem evidence validation/publication can outlive the barrier's
	// status sample. It must not publish an activation after cancellation,
	// fencing, poison, suspension or a real leadership/term change.
	if err := attempt.Err(); err != nil {
		r.setActivationError(err)
		return
	}
	now = r.node.Status()
	if a.migrationFenced() || a.migrationFencePending.Load() || r.suspended.Load() || now.State != "Leader" || now.Term != term || !now.Ready || r.poisoned() != nil {
		return
	}
	r.activation.Add(1)
	r.activeTerm.Store(term)
	if r.firstStartHeld {
		r.firstStartConversionVerified.Store(true)
	}
	r.setActivationError(nil)
}

func (a *Authority) hashicorpRuntime() (*authorityHashiCorpRaft, error) {
	a.mu.RLock()
	r, closed := a.hashicorp, a.closed
	a.mu.RUnlock()
	if closed {
		return nil, ErrClosed
	}
	if r == nil {
		return nil, ErrNotReady
	}
	if err := r.poisoned(); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrNotReady, err)
	}
	return r, nil
}

func (a *Authority) HashiCorpStatus() (hashicorpraft.Status, error) {
	r, err := a.hashicorpRuntime()
	if err != nil {
		return hashicorpraft.Status{}, err
	}
	return r.node.Status(), nil
}

// HashiCorpConfiguration reads the committed voter set from the Raft
// configuration log. It is read-only and never uses the operator plan as a
// substitute for consensus state.
func (a *Authority) HashiCorpConfiguration(ctx context.Context) ([]hashicorpraft.Member, error) {
	r, err := a.hashicorpRuntime()
	if err != nil {
		return nil, err
	}
	return r.node.Configuration(ctx)
}

// HashiCorpMembershipPlan returns the staged plan currently active in this
// process. A nil result preserves the original static-membership behavior.
func (a *Authority) HashiCorpMembershipPlan() *hashicorpraft.MembershipPlan {
	if a == nil || a.cfg.Hashicorp == nil {
		return nil
	}
	if r, err := a.hashicorpRuntime(); err == nil && r.node != nil {
		return r.node.MembershipPlan()
	}
	return a.cfg.Hashicorp.Membership
}

// InstallHashiCorpMembershipPlan atomically publishes and activates the next
// plan revision on this running process. Every existing voter must be updated
// before a planned AddVoter/RemoveServer is submitted to the leader.
func (a *Authority) InstallHashiCorpMembershipPlan(ctx context.Context, plan hashicorpraft.MembershipPlan) error {
	r, err := a.hashicorpRuntime()
	if err != nil {
		return err
	}
	return r.node.InstallMembershipPlan(ctx, plan)
}

// InstallHashiCorpLocalCertificate atomically installs one new mutual-TLS
// leaf on this running process. The plan must be the exact live version 2
// overlap plan and must contain both the currently active and the replacement
// fingerprints; InstallLocalCertificate enforces that ordering. The returned
// fingerprint is the leaf now used by every new server and client handshake.
func (a *Authority) InstallHashiCorpLocalCertificate(ctx context.Context, cert tls.Certificate, plan hashicorpraft.MembershipPlan) (string, error) {
	r, err := a.hashicorpRuntime()
	if err != nil {
		return "", err
	}
	if err := r.node.InstallLocalCertificate(ctx, cert, plan); err != nil {
		return "", err
	}
	fingerprint := r.node.LocalCertificateFingerprint()
	if fingerprint == "" {
		return "", fmt.Errorf("%w: mutual-TLS identity is unavailable after rotation", ErrNotReady)
	}
	return fingerprint, nil
}

// AddHashiCorpVoter commits one planned voter addition. The Raft configuration
// log remains the only membership truth; the plan merely authorizes it.
func (a *Authority) AddHashiCorpVoter(ctx context.Context, id, address string) error {
	r, err := a.hashicorpRuntime()
	if err != nil {
		return err
	}
	return r.node.AddVoter(ctx, id, address)
}

// TransferHashiCorpLeadership moves active leadership to another planned
// voter. Operators use it before removing the current leader: the next plan
// omits that node, survivors install it, and the newly elected leader commits
// RemoveServer. It does not alter membership or the acknowledgement boundary.
func (a *Authority) TransferHashiCorpLeadership(ctx context.Context, id string) error {
	r, err := a.hashicorpRuntime()
	if err != nil {
		return err
	}
	return r.node.TransferLeadership(ctx, id)
}

// RemoveHashiCorpServer commits one planned voter removal.
func (a *Authority) RemoveHashiCorpServer(ctx context.Context, id string) error {
	r, err := a.hashicorpRuntime()
	if err != nil {
		return err
	}
	return r.node.RemoveServer(ctx, id)
}

func (a *Authority) hashicorpTransact(ctx context.Context, domain string, prepare PrepareFunc, bootstrap bool) (Result, error) {
	if err := a.acquire(ctx); err != nil {
		return Result{}, err
	}
	defer a.release()
	if a.migrationFenced() {
		return Result{}, ErrMigrationFenced
	}
	r, err := a.hashicorpRuntime()
	if err != nil {
		return Result{}, err
	}
	if r.suspended.Load() {
		return Result{}, fmt.Errorf("%w: HashiCorp Authority is deactivated", ErrNotReady)
	}
	call, stop := context.WithTimeout(ctx, a.cfg.ReplicationTimeout)
	defer stop()
	if bootstrap {
		// A cancelled proposal can release the Authority gate while its
		// committed FSM still runs. Bootstrap also runs before activation, so
		// neither the gate nor Active can prove that its zero prefix is fresh.
		// The real Barrier future joins every preceding FSM callback; upstream
		// AppliedIndex only records dispatch and is insufficient here.
		err = r.node.ReadBarrier(call)
	} else {
		// Ordinary writes require the completed activation fence below and
		// retain their fresh quorum verification without an extra log entry.
		err = r.node.VerifyLeader(call)
	}
	if err != nil {
		return Result{}, mapHashicorpLeadershipError(err)
	}
	if bootstrap {
		if err := call.Err(); err != nil {
			return Result{}, err
		}
		// A Barrier succeeding does not propagate an earlier FSM error. That
		// callback may have poisoned the runtime after our entry-time check.
		if err := r.poisoned(); err != nil {
			return Result{}, fmt.Errorf("%w: %w", ErrNotReady, err)
		}
	}
	now := r.node.Status()
	if now.State != "Leader" || now.Term == 0 || !now.Ready {
		return Result{}, fmt.Errorf("%w: leadership changed during verification", ErrNotLeader)
	}
	term := now.Term
	s := a.transactStatus()
	r.decorateStatus(&s, now)
	if !bootstrap && (!s.Active || s.Term != term) {
		return Result{}, fmt.Errorf("%w: leader is not activated for term %d", ErrNotReady, term)
	}
	if s.Pending || s.Applied != s.Committed || s.Last != s.Applied {
		return Result{}, fmt.Errorf("%w: applied prefix is not stable", ErrNotReady)
	}
	if bootstrap && s.Last > 0 {
		return Result{s.Applied, s.Epoch, s.Incarnation}, nil
	}
	a.mu.RLock()
	apply := a.domains[domain]
	a.mu.RUnlock()
	if apply == nil || prepare == nil {
		return Result{}, errors.New("registered authority domain and prepare function required")
	}
	payload, err := prepare(call, s.Last+1)
	if err != nil {
		return Result{}, err
	}
	if len(payload) > a.cfg.MaxEntryBytes {
		return Result{}, errors.New("authority payload exceeds limit")
	}
	entry := Entry{Sequence: s.Last + 1, Epoch: s.Epoch, Incarnation: s.Incarnation, Domain: domain, Payload: append([]byte(nil), payload...), Previous: s.HeadHash}
	entry.Hash = entryHash(entry)
	data, err := EncodeCommand(entry)
	if err != nil {
		return Result{}, err
	}
	proposal, err := r.node.ProposeInTerm(call, term, data)
	if err != nil {
		mapped := mapHashicorpProposalError(err)
		if errors.Is(err, hashicorpraft.ErrCommitted) {
			r.poison(err)
		}
		if errors.Is(err, hashicorpraft.ErrIndeterminate) || errors.Is(err, hashicorpraft.ErrLeadershipLost) {
			r.activeTerm.Store(0)
		}
		return Result{}, mapped
	}
	result, ok := proposal.Response.(RaftApplyResult)
	if !ok || result.Sequence != entry.Sequence || result.Index != proposal.Index || result.Term != term || result.HeadHash != entry.Hash {
		err = fmt.Errorf("%w: proposal index=%d term=%d result=%T %+v", ErrDiverged, proposal.Index, proposal.Term, proposal.Response, proposal.Response)
		r.poison(err)
		return Result{}, errors.Join(ErrIndeterminate, err)
	}
	// ProposeInTerm returns only after the FSM Apply future completed. The
	// result's sequence, term, and head hash are produced inside that same
	// serialized apply and therefore prove this exact command without a second
	// Authority status lock plus bbolt read transaction.
	return Result{entry.Sequence, entry.Epoch, entry.Incarnation}, nil
}

func (a *Authority) hashicorpView(ctx context.Context, fn func(Status) error) error {
	if fn == nil {
		return errors.New("authority view callback required")
	}
	if err := a.acquire(ctx); err != nil {
		return err
	}
	defer a.release()
	fencedRead := false
	if _, ok := a.migrationFenceReadFor(ctx); ok {
		fencedRead = true
	} else if a.migrationFenced() {
		return ErrMigrationFenced
	}
	r, err := a.hashicorpRuntime()
	if err != nil {
		return err
	}
	if r.suspended.Load() && !fencedRead {
		return fmt.Errorf("%w: HashiCorp Authority is deactivated", ErrNotReady)
	}
	v := r.node.Status()
	if v.State != "Leader" || v.Term == 0 {
		return fmt.Errorf("%w: HashiCorp node state is %s", ErrNotLeader, v.State)
	}
	term := v.Term
	call, stop := context.WithTimeout(ctx, a.cfg.ReplicationTimeout)
	defer stop()
	// ReadBarrier commits a new Raft log entry through the quorum and waits for
	// the preceding FSM work. It supplies both checks needed by this view.
	if err = r.node.ReadBarrier(call); err != nil {
		return mapHashicorpLeadershipError(err)
	}
	// Keep the final status read under the same apply lock as the callback. This
	// preserves the fresh term/leader check immediately before the view while
	// avoiding a pre-lock scalar snapshot and a second Node.Status inside
	// Authority.Status. decorateStatus still admits an already activated leader
	// during the normal commit-to-dispatch backlog window.
	a.raftApplyMu.Lock()
	defer a.raftApplyMu.Unlock()
	now := r.node.Status()
	if now.State != "Leader" || now.Term != term {
		return fmt.Errorf("%w: leadership changed during read barrier", ErrNotLeader)
	}
	s, _ := a.snapshotState()
	r.decorateStatus(&s, now)
	if s.Term != term || (!s.Active && !fencedRead) {
		return ErrNotLeader
	}
	return fn(s)
}

func (a *Authority) hashicorpLeaderBarrier(ctx context.Context) error {
	if err := a.acquire(ctx); err != nil {
		return err
	}
	defer a.release()
	r, err := a.hashicorpRuntime()
	if err != nil {
		return err
	}
	call, stop := context.WithTimeout(ctx, a.cfg.ReplicationTimeout)
	defer stop()
	// The new, quorum-committed barrier also waits for earlier FSM work.
	return mapHashicorpLeadershipError(r.node.ReadBarrier(call))
}

// HashiCorpSnapshotInfo is the validated result of one forced upstream
// snapshot. It reports the exact durable index/term plus the encoded envelope
// size and SHA-256; it does not expose the payload.
type HashiCorpSnapshotInfo struct {
	Generation        uint64
	LastIncludedIndex uint64
	LastIncludedTerm  uint64
	Term              uint64
	Commit            uint64
	Applied           uint64
	Bytes             int64
	SHA256            string
}

func (a *Authority) CreateHashiCorpSnapshot(ctx context.Context) error {
	_, err := a.CreateHashiCorpSnapshotInfo(ctx)
	return err
}

func (a *Authority) CreateHashiCorpSnapshotInfo(ctx context.Context) (HashiCorpSnapshotInfo, error) {
	var zero HashiCorpSnapshotInfo
	if err := a.acquire(ctx); err != nil {
		return zero, err
	}
	defer a.release()
	fenced := a.migrationFenced()
	r, err := a.hashicorpRuntime()
	if err != nil {
		return zero, err
	}
	if s := a.Status(); (!s.Active || s.Role != Leader) && !fenced {
		return zero, ErrNotLeader
	}
	if v := r.node.Status(); v.State != "Leader" || !v.Ready {
		return zero, ErrNotLeader
	}
	call, stop := context.WithTimeout(ctx, a.cfg.ReplicationTimeout)
	defer stop()
	if err = r.node.VerifyLeader(call); err != nil {
		return zero, mapHashicorpLeadershipError(err)
	}
	info, err := r.node.SnapshotInfo(call)
	if err != nil {
		return zero, mapHashicorpLeadershipError(err)
	}
	return HashiCorpSnapshotInfo{
		Generation:        info.Generation,
		LastIncludedIndex: info.LastIncludedIndex,
		LastIncludedTerm:  info.LastIncludedTerm,
		Term:              info.Term,
		Commit:            info.Commit,
		Applied:           info.Applied,
		Bytes:             info.Bytes,
		SHA256:            info.SHA256,
	}, nil
}

func (a *Authority) stopHashiCorp() {
	a.mu.RLock()
	r := a.hashicorp
	a.mu.RUnlock()
	if r == nil {
		return
	}
	r.once.Do(func() {
		r.cancel()
		_ = r.node.Close()
		<-r.done
	})
}

func mapHashicorpLeadershipError(err error) error {
	if err == nil {
		return nil
	}
	switch {
	case errors.Is(err, hashicorpraft.ErrClosed):
		return errors.Join(ErrClosed, err)
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded),
		errors.Is(err, hashicorpraft.ErrNotLeader), errors.Is(err, hashicorpraft.ErrLeadershipLost),
		errors.Is(err, hashicorpraft.ErrEnqueueTimeout), errors.Is(err, hashicorpraft.ErrTermChanged):
		return errors.Join(ErrNotLeader, err)
	default:
		return err
	}
}

func mapHashicorpProposalError(err error) error {
	if err == nil {
		return nil
	}
	switch {
	case errors.Is(err, hashicorpraft.ErrClosed):
		// Shutdown after enqueue or commit cannot make the proposal definite.
		// Keep both Authority classifications so callers retain the exact
		// possible token while still observing the closed runtime.
		if errors.Is(err, hashicorpraft.ErrIndeterminate) || errors.Is(err, hashicorpraft.ErrCommitted) {
			return errors.Join(ErrClosed, ErrIndeterminate, err)
		}
		return errors.Join(ErrClosed, err)
	case errors.Is(err, hashicorpraft.ErrCommitted), errors.Is(err, hashicorpraft.ErrIndeterminate),
		errors.Is(err, hashicorpraft.ErrLeadershipLost), errors.Is(err, hashicorpraft.ErrAbortedByRestore):
		return errors.Join(ErrIndeterminate, err)
	case errors.Is(err, hashicorpraft.ErrNotLeader), errors.Is(err, hashicorpraft.ErrTermChanged),
		errors.Is(err, hashicorpraft.ErrEnqueueTimeout):
		return errors.Join(ErrNotLeader, err)
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return errors.Join(ErrIndeterminate, err)
	default:
		return err
	}
}
