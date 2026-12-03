package authority

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"

	"github.com/lfhy/compactfs/utils/hashicorpraft"
	"github.com/lfhy/compactfs/utils/raftstore"
)

// NativeDomainVerification records the exact source bytes and committed domain
// tail that were reconstructed. Neither digest is a logical native-state hash:
// native equality is checked by the domain's complete-content Verify callback.
type NativeDomainVerification struct {
	Domain              string `json:"domain"`
	SourceApplied       uint64 `json:"source_applied"`
	Applied             uint64 `json:"applied"`
	Entries             uint64 `json:"entries"`
	SourcePayloadSHA256 string `json:"source_payload_sha256"`
	TailSHA256          string `json:"tail_sha256"`
}

// HashiCorpNativeStateVerification binds a successful local, read-only native
// reconstruction to one complete persisted application cut and an exact source
// CPFSAIM1 image. SHA256 covers every returned field except SHA256 itself; it is
// not a signature. RaftBefore/After are separate same-term observations around
// the stable application window, not a cross-database atomic snapshot or lease.
// Persisted Raft log/snapshot coverage and payload authenticity, product initialization, receipt/hold/release
// chains and transition/serving authorization are deliberately not verified.
type HashiCorpNativeStateVerification struct {
	Version           uint32                     `json:"version"`
	SourceImageSHA256 string                     `json:"source_image_sha256"`
	SourceLast        uint64                     `json:"source_last"`
	Identity          hashicorpraft.Identity     `json:"identity"`
	Application       HashiCorpApplicationCut    `json:"application"`
	FSM               HashiCorpFSMCut            `json:"fsm"`
	Domains           []NativeDomainVerification `json:"domains"`
	RaftBefore        hashicorpraft.Status       `json:"raft_before"`
	RaftAfter         hashicorpraft.Status       `json:"raft_after"`
	Records           uint64                     `json:"records"`
	Bytes             uint64                     `json:"bytes"`
	SHA256            string                     `json:"sha256,omitempty"`
}

// VerifyHashiCorpNativeState verifies sourceImage's complete journal prefix,
// every current persisted journal record and every registered native domain.
// Its only writes are the original fresh Raft ReadBarrier and private scratch
// storage owned by native callbacks. It never invokes Restore or lends startup
// permission. A missing verifier, reader, domain, incomplete cut or mismatch is
// an error; all errors return a wholly zero result.
//
// Mandatory limits share raftstore's 65,536-record/64-MiB caps. They charge the
// complete source bytes, then every selected raw Authority key/value before
// decoding/copying, plus each domain name/watermark. Native callbacks retain
// their own image/scratch bounds. Cancellation cannot interrupt mutex/bbolt
// acquisition or a native callback that ignores ctx. Inputs and returned data
// are independently owned; callbacks must not reenter Authority.
func (a *Authority) VerifyHashiCorpNativeState(ctx context.Context, sourceImage []byte, limits raftstore.ObservationLimits) (HashiCorpNativeStateVerification, error) {
	return a.verifyHashiCorpNativeState(ctx, sourceImage, limits, nil)
}

func (a *Authority) verifyHashiCorpNativeState(ctx context.Context, sourceImage []byte, limits raftstore.ObservationLimits, durable *nativeDurableVerification) (HashiCorpNativeStateVerification, error) {
	var zero HashiCorpNativeStateVerification
	if ctx == nil {
		return zero, errors.New("authority: nil native verification context")
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if limits.Records == 0 || limits.Records > raftstore.MaxObservationRecords || limits.Bytes == 0 || limits.Bytes > raftstore.MaxObservationBytes {
		return zero, fmt.Errorf("%w: invalid native verification bounds", raftstore.ErrObservationLimit)
	}
	out := HashiCorpNativeStateVerification{Version: 1}
	charge := func(key, raw []byte) error {
		if out.Records == limits.Records || uint64(len(key)) > limits.Bytes-out.Bytes || uint64(len(raw)) > limits.Bytes-out.Bytes-uint64(len(key)) {
			return raftstore.ErrObservationLimit
		}
		out.Records++
		out.Bytes += uint64(len(key)) + uint64(len(raw))
		return ctx.Err()
	}
	if err := charge(nil, sourceImage); err != nil {
		return zero, err
	}
	ownedSource := append([]byte(nil), sourceImage...)
	image, err := DecodeAuthoritySnapshotImage(ownedSource)
	if err != nil {
		return zero, err
	}
	if err := ValidateAuthoritySnapshotImage(image); err != nil {
		return zero, err
	}
	if a == nil {
		return zero, ErrClosed
	}
	if err := a.acquire(ctx); err != nil {
		return zero, err
	}
	defer a.release()
	r, err := a.hashicorpRuntime()
	if err != nil {
		return zero, err
	}
	identity := r.node.Identity()
	if err := a.validateHashiCorpObservationIdentity(identity); err != nil {
		return zero, err
	}
	initial := r.node.Status()
	if err := a.nativeVerificationAdmission(ctx, r, initial, 0, durable); err != nil {
		return zero, err
	}
	if image.ClusterID != a.cfg.ClusterID || image.SourceEpoch > a.cfg.Epoch {
		return zero, fmt.Errorf("%w: native verification source identity differs", ErrDiverged)
	}
	call, stop := context.WithTimeout(ctx, a.cfg.ReplicationTimeout)
	defer stop()
	if durable == nil || durable.member == nil {
		if err := r.node.ReadBarrier(call); err != nil {
			return zero, mapHashicorpLeadershipError(err)
		}
	}
	a.raftApplyMu.Lock()
	defer a.raftApplyMu.Unlock()
	out.RaftBefore = r.node.Status()
	if err := a.nativeVerificationAdmission(call, r, out.RaftBefore, initial.Term, durable); err != nil {
		return zero, err
	}
	if durable != nil && durable.member != nil && !sameDurableRaftFrontier(out.RaftBefore, out.RaftBefore) {
		// A follower can still be committing/dispatching replication even when
		// its application cut is caught up. Do not hold the Apply lock across
		// native reconstruction for a window we already know cannot qualify.
		return zero, fmt.Errorf("%w: member capture requires a complete Raft frontier (last=%d commit=%d applied=%d)", ErrNotReady, out.RaftBefore.Last, out.RaftBefore.Commit, out.RaftBefore.Applied)
	}
	journal, cut, err := a.validatedNativeJournal(call, image, nil, charge)
	if err != nil {
		return zero, err
	}
	if durable != nil && durable.member != nil {
		if err := durable.member.validateApplication(hashicorpApplicationCut(cut.Status)); err != nil {
			return zero, err
		}
	}
	previous := cut.watermark
	if previous.Index > out.RaftBefore.Commit || previous.Index > out.RaftBefore.Applied || previous.Term > initial.Term ||
		(previous.Kind != "command" && previous.Kind != "configuration" && previous.Kind != "snapshot") || !isLowerHex(previous.PayloadSHA256, sha256.Size*2) {
		return zero, ErrRaftFSMWatermark
	}
	if previous.Kind == "command" {
		var command []byte
		if c := cut.control; c != nil && c.Engine == EngineHashiCorpRaft && c.EngineVersion == EngineVersionV1 && c.Index == previous.Index {
			if c.Term != previous.Term || c.Operation != migrationFenceCommandClear || c.PayloadSHA256 != previous.PayloadSHA256 {
				return zero, ErrRaftFSMWatermark
			}
			command, err = encodeMigrationFenceCommand(migrationFenceCommand{Format: migrationFenceCommandFormat, Version: migrationFenceCommandVersion, Operation: migrationFenceCommandClear, MigrationID: c.MigrationID})
		} else if len(journal) != 0 {
			head := journal[len(journal)-1]
			if head.Decision == "commit" {
				head.Decision = ""
			}
			command, err = EncodeCommand(head)
			if err == nil && nativeVerificationSHA(command) != previous.PayloadSHA256 {
				// The existing decoder also accepts the exact legacy raw Entry
				// encoding. Preserve it without accepting arbitrary JSON bytes.
				command, err = encodeLegacyCommand(head)
			}
		} else {
			return zero, ErrRaftFSMWatermark
		}
		if err != nil || nativeVerificationSHA(command) != previous.PayloadSHA256 {
			return zero, ErrRaftFSMWatermark
		}
	}
	a.mu.RLock()
	if uint64(len(a.domains)) > limits.Records-out.Records {
		a.mu.RUnlock()
		return zero, raftstore.ErrObservationLimit
	}
	participants := make(map[string]SnapshotParticipant, len(a.domains))
	readers := make(map[string]func(context.Context) (uint64, error), len(a.domains))
	for domain := range a.domains {
		participants[domain] = a.snapshots[domain]
		readers[domain] = a.watermarks[domain]
	}
	a.mu.RUnlock()
	if len(image.Domains) != len(participants) {
		return zero, fmt.Errorf("%w: native verification source domain set differs", ErrDiverged)
	}
	sections := make(map[string]SnapshotDomain, len(image.Domains))
	for _, domain := range image.Domains {
		if _, registered := participants[domain.Domain]; !registered {
			return zero, fmt.Errorf("%w: unknown verification domain %q", ErrDiverged, domain.Domain)
		}
		sections[domain.Domain] = domain
	}
	names := make([]string, 0, len(participants))
	for domain, participant := range participants {
		if participant.Verify == nil || readers[domain] == nil {
			return zero, fmt.Errorf("%w: domain %q lacks native verifier or reader", ErrNotReady, domain)
		}
		names = append(names, domain)
	}
	sort.Strings(names)
	out.SourceImageSHA256 = nativeVerificationSHA(ownedSource)
	out.SourceLast = image.Last
	out.Identity = identity
	out.Application = hashicorpApplicationCut(cut.Status)
	out.FSM = HashiCorpFSMCut{Index: previous.Index, Term: previous.Term, Kind: previous.Kind, PayloadSHA256: previous.PayloadSHA256, Sequence: previous.Sequence, HeadHash: previous.HeadHash}
	tails := make(map[string][]Entry, len(participants))
	for _, entry := range journal[image.Last:] {
		if entry.Decision == "commit" {
			tails[entry.Domain] = append(tails[entry.Domain], entry)
		}
	}
	for _, domain := range names {
		if err := charge([]byte(domain), make([]byte, 8)); err != nil {
			return zero, err
		}
		current := cut.DomainApplied[domain]
		if applied, err := readers[domain](call); err != nil {
			return zero, err
		} else if applied != current {
			return zero, fmt.Errorf("%w: native verification watermark differs for %q", ErrDiverged, domain)
		}
		section := sections[domain]
		tail := NativeSnapshotReplay{Version: 1, SourceLast: image.Last, Applied: current, Entries: tails[domain]}
		tailRaw, err := json.Marshal(struct {
			Version           int     `json:"version"`
			SourceImageSHA256 string  `json:"source_image_sha256"`
			Domain            string  `json:"domain"`
			SourceApplied     uint64  `json:"source_applied"`
			SourceLast        uint64  `json:"source_last"`
			Applied           uint64  `json:"applied"`
			Entries           []Entry `json:"entries"`
		}{1, out.SourceImageSHA256, domain, section.Applied, tail.SourceLast, tail.Applied, tail.Entries})
		if err != nil {
			return zero, err
		}
		proof := NativeDomainVerification{Domain: domain, SourceApplied: section.Applied, Applied: current, Entries: uint64(len(tail.Entries)), SourcePayloadSHA256: nativeVerificationSHA(section.Payload), TailSHA256: nativeVerificationSHA(tailRaw)}
		copied := SnapshotDomain{Version: section.Version, Domain: section.Domain, Applied: section.Applied, Payload: append([]byte(nil), section.Payload...)}
		tail.Entries = cloneSnapshotEntries(tail.Entries)
		if err := participants[domain].Verify(call, copied, tail); err != nil {
			return zero, fmt.Errorf("verify authority domain %q: %w", domain, err)
		}
		if err := call.Err(); err != nil {
			return zero, err
		}
		if applied, err := readers[domain](call); err != nil {
			return zero, err
		} else if applied != current {
			return zero, fmt.Errorf("%w: native verification changed watermark for %q", ErrDiverged, domain)
		}
		out.Domains = append(out.Domains, proof)
	}
	if durable != nil {
		if err := durable.capture(call, a, r.node, out, journal, cut, participants, readers, limits); err != nil {
			return zero, err
		}
		if durable.member != nil {
			if err := durable.member.capture(call, a, r, image, cut.Status, out, durable.out, journal, participants); err != nil {
				return zero, err
			}
		}
		if durable.initialization != nil {
			if err := durable.initialization.capture(call, a, r, image, cut.Status, out, durable.out, journal, participants); err != nil {
				return zero, err
			}
		}
	}
	out.RaftAfter = r.node.Status()
	if err := a.nativeVerificationAdmission(call, r, out.RaftAfter, initial.Term, durable); err != nil {
		return zero, err
	}
	if durable != nil && !sameDurableRaftFrontier(out.RaftBefore, out.RaftAfter) {
		return zero, fmt.Errorf("%w: Raft frontier changed during durable verification", ErrNotReady)
	}
	if durable != nil && durable.member != nil {
		if err := durable.member.finalCheck(call, a, r, out.RaftBefore, out.RaftAfter); err != nil {
			return zero, err
		}
	}
	if durable != nil && durable.initialization != nil {
		if err := durable.initialization.finalCheck(call, a, r, out.RaftAfter); err != nil {
			return zero, err
		}
	}
	raw, err := json.Marshal(out)
	if err != nil {
		return zero, err
	}
	out.SHA256 = nativeVerificationSHA(raw)
	if err := call.Err(); err != nil {
		return zero, err
	}
	return out, nil
}

func nativeVerificationSHA(raw []byte) string {
	hash := sha256.Sum256(raw)
	return hex.EncodeToString(hash[:])
}
