package hashicorpraft

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/lfhy/compactfs/utils"
)

const (
	membershipPlanFormat = "compactfs-hashicorp-raft-membership"
	// membershipPlanVersionV1 uses one PeerCertificates pin per member.
	membershipPlanVersionV1 = uint32(1)
	// membershipPlanVersionV2 replaces PeerCertificates with a non-empty
	// PeerCertificateSets entry per member. The set is the overlap window
	// that lets an operator install both the old and new leaf before any
	// member switches its local TLS certificate.
	membershipPlanVersionV2 = uint32(2)
	// membershipPlanVersion is the legacy builder's version. Existing callers
	// and canonical v1 files retain their exact bytes and semantics.
	membershipPlanVersion = membershipPlanVersionV1
	membershipPlanFile    = "membership-plan.json"
	maxMembershipPlanSize = 64 << 10
	// maxCertificatePinsPerMember bounds one member's old+new overlap window.
	// Eight is deliberately generous for staged rotations while keeping the
	// handshake pin table bounded.
	maxCertificatePinsPerMember = 8
)

// ErrMembershipPlan reports a plan that cannot authorize the requested voter
// set. A plan never changes membership by itself: AddVoter/RemoveServer still
// go through the Raft configuration log.
var ErrMembershipPlan = errors.New("hashicorpraft: membership plan rejected")

var (
	ErrMembershipPlanRequired = errors.New("hashicorpraft: membership change requires a plan")
	ErrMemberNotPlanned       = errors.New("hashicorpraft: member is not in the plan")
	ErrMemberStillPlanned     = errors.New("hashicorpraft: member is still in the plan")
)

// MembershipMember is one voter admitted by an operator-staged plan. Voters
// only; the adapter deliberately does not support non-voters. The optional
// identity fields bind a planned voter that is not present in the immutable
// migration target manifest (for example a member added online): PeerNodeID,
// Incarnation and Epoch must either all be present or all be empty. Empty
// fields preserve legacy revision-1 plans and static fresh clusters.
type MembershipMember struct {
	ID          string `json:"id"`
	Address     string `json:"address"`
	PeerNodeID  string `json:"peer_node_id,omitempty"`
	Incarnation string `json:"incarnation,omitempty"`
	Epoch       uint64 `json:"epoch,omitempty"`
}

// MembershipPlan is the versioned, operator-authored target voter set for one
// engine directory. Revision increases by one per planned change. The plan is
// not a consensus record; it authorizes the engine-side AddVoter/RemoveServer
// call and binds the peer certificate pins used by the mTLS transport. The
// Raft configuration log remains the only membership truth.
type MembershipPlan struct {
	Format           string             `json:"format"`
	Version          uint32             `json:"version"`
	ClusterID        string             `json:"cluster_id"`
	GroupID          string             `json:"group_id"`
	Revision         uint64             `json:"revision"`
	BootstrapSHA256  string             `json:"bootstrap_sha256"`
	PreviousSHA256   string             `json:"previous_sha256,omitempty"`
	PreviousMembers  []MembershipMember `json:"previous_members,omitempty"`
	Members          []MembershipMember `json:"members"`
	PeerCertificates map[string]string  `json:"peer_certificates,omitempty"`
	// PeerCertificateSets is the v2 per-member pin set. Version 1 files omit
	// it and keep their single PeerCertificates pin semantics. Version 2 files
	// must leave PeerCertificates empty and give every member a non-empty,
	// sorted, duplicate-free set.
	PeerCertificateSets map[string][]string `json:"peer_certificate_sets,omitempty"`
	Digest              string              `json:"digest"`
}

func (p MembershipPlan) members() []Member {
	members := make([]Member, len(p.Members))
	for i, member := range p.Members {
		members[i] = Member{ID: member.ID, Address: member.Address}
	}
	return members
}

// normalizeCertificateFingerprintSet validates one member's pin set. The
// canonical representation is lowercase hexadecimal SHA-256 values in
// ascending order with no duplicates. Callers that construct plans use this
// normalizer; a decoded plan is rejected unless it already has that exact
// representation.
func normalizeCertificateFingerprintSet(values []string) ([]string, error) {
	if len(values) == 0 {
		return nil, errors.New("certificate pin set is empty")
	}
	if len(values) > maxCertificatePinsPerMember {
		return nil, fmt.Errorf("certificate pin set has %d entries, limit %d", len(values), maxCertificatePinsPerMember)
	}
	normalized := make([]string, len(values))
	seen := make(map[string]struct{}, len(values))
	for i, value := range values {
		fingerprint, err := normalizeFingerprint(value)
		if err != nil {
			return nil, err
		}
		if _, exists := seen[fingerprint]; exists {
			return nil, fmt.Errorf("certificate pin set contains duplicate fingerprint %s", fingerprint)
		}
		seen[fingerprint] = struct{}{}
		normalized[i] = fingerprint
	}
	sort.Strings(normalized)
	return normalized, nil
}

// validateCanonicalCertificateFingerprintSet requires a decoded plan's slice
// to already be the exact lowercase sorted representation produced by the
// builder. This keeps the JSON digest independent of map iteration order.
func validateCanonicalCertificateFingerprintSet(values []string) ([]string, error) {
	normalized, err := normalizeCertificateFingerprintSet(values)
	if err != nil {
		return nil, err
	}
	if len(values) != len(normalized) {
		return nil, errors.New("certificate pin set has an unexpected length")
	}
	for i, value := range values {
		if value != normalized[i] {
			return nil, errors.New("certificate pin set is not canonical (lowercase sorted fingerprints required)")
		}
	}
	return normalized, nil
}

// effectiveCertificateSets returns the plan's normalized member pin table.
// Version 1 plans yield singleton sets from PeerCertificates; version 2 plans
// yield their explicit sets. A plan with no certificate pins yields nil.
func (p MembershipPlan) effectiveCertificateSets() map[string][]string {
	if len(p.PeerCertificateSets) != 0 {
		sets := make(map[string][]string, len(p.PeerCertificateSets))
		for id, set := range p.PeerCertificateSets {
			sets[id] = append([]string(nil), set...)
		}
		return sets
	}
	if len(p.PeerCertificates) == 0 {
		return nil
	}
	sets := make(map[string][]string, len(p.PeerCertificates))
	for id, fingerprint := range p.PeerCertificates {
		sets[id] = []string{fingerprint}
	}
	return sets
}

// PeerCertificateSet returns a copy of the normalized pin set for one member.
// It exposes the exact old+new overlap window to operators without granting
// any authority by itself.
func (p MembershipPlan) PeerCertificateSet(id string) []string {
	set, ok := p.effectiveCertificateSets()[id]
	if !ok {
		return nil
	}
	return set
}

// EffectivePeerCertificateSets returns a deep copy of the complete per-member
// pin table. It is the startup assembler's authoritative view of a v1 or v2
// plan, so a v2 file does not silently degrade into an empty legacy pin map.
func (p MembershipPlan) EffectivePeerCertificateSets() map[string][]string {
	sets := p.effectiveCertificateSets()
	if sets == nil {
		return nil
	}
	copied := make(map[string][]string, len(sets))
	for id, set := range sets {
		copied[id] = append([]string(nil), set...)
	}
	return copied
}

// HasCertificatePins reports whether the plan carries a complete per-member
// pin table. Version 1 plans without pins preserve the legacy static behavior.
func (p MembershipPlan) HasCertificatePins() bool {
	return len(p.effectiveCertificateSets()) != 0
}

func containsFingerprint(set []string, fingerprint string) bool {
	for _, candidate := range set {
		if candidate == fingerprint {
			return true
		}
	}
	return false
}

// clone returns a deep copy so a live node never aliases an operator-supplied
// plan slice or certificate map.
func (p MembershipPlan) clone() MembershipPlan {
	plan := p
	plan.PreviousMembers = append([]MembershipMember(nil), p.PreviousMembers...)
	plan.Members = append([]MembershipMember(nil), p.Members...)
	if p.PeerCertificates != nil {
		plan.PeerCertificates = make(map[string]string, len(p.PeerCertificates))
		for id, fingerprint := range p.PeerCertificates {
			plan.PeerCertificates[id] = fingerprint
		}
	}
	if p.PeerCertificateSets != nil {
		plan.PeerCertificateSets = make(map[string][]string, len(p.PeerCertificateSets))
		for id, set := range p.PeerCertificateSets {
			plan.PeerCertificateSets[id] = append([]string(nil), set...)
		}
	}
	return plan
}

func sameMembershipMembers(got, want []MembershipMember) bool {
	if len(got) != len(want) {
		return false
	}
	for i := range got {
		if got[i] != want[i] {
			return false
		}
	}
	return true
}

// validateMembershipPlanSuccessor enforces the operator-visible revision chain
// for a live install. The plan file publisher enforces the same chain on disk;
// this check prevents a process from adopting an unrelated file that happened
// to be copied into its directory.
func validateMembershipPlanSuccessor(current, next MembershipPlan) error {
	if err := current.validate(); err != nil {
		return err
	}
	if err := next.validate(); err != nil {
		return err
	}
	if current.ClusterID != next.ClusterID || current.GroupID != next.GroupID ||
		current.BootstrapSHA256 != next.BootstrapSHA256 {
		return fmt.Errorf("%w: successor changed cluster, group or bootstrap identity", ErrMembershipPlan)
	}
	if next.Revision != current.Revision+1 || next.PreviousSHA256 != current.Digest {
		return fmt.Errorf("%w: plan revision %d does not extend %d", ErrMembershipPlan, next.Revision, current.Revision)
	}
	if !sameMembershipMembers(next.PreviousMembers, current.Members) {
		return fmt.Errorf("%w: previous member set does not match the live plan", ErrMembershipPlan)
	}
	if err := validateCertificateSetSuccessor(current, next); err != nil {
		return err
	}
	return validateMembershipIdentitySuccessor(current, next)
}

// validateCertificateSetSuccessor preserves the explicit old-certificate
// overlap window when either side is a v2 plan. A member's new pin set must
// intersect the previous set, so a rotation must first publish old+new and may
// then publish a set containing only the new fingerprint. Version 1 to version
// 1 pin changes retain their historical unchecked behavior.
func validateCertificateSetSuccessor(current, next MembershipPlan) error {
	if current.Version != membershipPlanVersionV2 && next.Version != membershipPlanVersionV2 {
		return nil
	}
	currentSets := current.effectiveCertificateSets()
	nextSets := next.effectiveCertificateSets()
	for _, member := range next.Members {
		previous := currentSets[member.ID]
		if len(previous) == 0 {
			continue
		}
		successor := nextSets[member.ID]
		overlap := false
		for _, fingerprint := range successor {
			if containsFingerprint(previous, fingerprint) {
				overlap = true
				break
			}
		}
		if !overlap {
			return fmt.Errorf("%w: member %q successor certificate set does not retain any previous pin",
				ErrMembershipPlan, member.ID)
		}
	}
	return nil
}

// validateMembershipIdentitySuccessor forbids a plan from silently changing an
// existing voter's address or dropping/drifting its identity binding. Newly
// added voters may be legacy-empty only when the surrounding migration context
// does not require provenance.
func validateMembershipIdentitySuccessor(current, next MembershipPlan) error {
	currentByID := make(map[string]MembershipMember, len(current.Members))
	for _, member := range current.Members {
		currentByID[member.ID] = member
	}
	for _, member := range next.Members {
		previous, ok := currentByID[member.ID]
		if !ok {
			continue
		}
		if previous.Address != member.Address {
			return fmt.Errorf("%w: member %q address changed in successor plan", ErrMembershipPlan, member.ID)
		}
		if previous.PeerNodeID != "" &&
			(previous.PeerNodeID != member.PeerNodeID || previous.Incarnation != member.Incarnation || previous.Epoch != member.Epoch) {
			return fmt.Errorf("%w: member %q identity binding changed in successor plan", ErrMembershipPlan, member.ID)
		}
	}
	return nil
}

func (p MembershipPlan) hasMember(id, address string) bool {
	for _, member := range p.Members {
		if member.ID == id && member.Address == address {
			return true
		}
	}
	return false
}

// EffectiveMember returns the planned voter by Raft server ID. The returned
// identity fields are operator-authorized plan data, not live process claims.
func (p MembershipPlan) EffectiveMember(id string) (MembershipMember, bool) {
	for _, member := range p.Members {
		if member.ID == id {
			return member, true
		}
	}
	return MembershipMember{}, false
}

// snapshotPeerNodeIDs returns the complete producer binding only when every
// planned member carries an identity. A legacy plan returns nil so callers
// retain the shared-peer compatibility rule instead of half-binding a group.
func (p MembershipPlan) snapshotPeerNodeIDs() map[string]string {
	if len(p.Members) == 0 || p.Members[0].PeerNodeID == "" {
		return nil
	}
	peers := make(map[string]string, len(p.Members))
	for _, member := range p.Members {
		peers[member.ID] = member.PeerNodeID
	}
	return peers
}

func (p MembershipPlan) canonicalDigest() (string, error) {
	copy := p
	copy.Digest = ""
	raw, err := json.Marshal(copy)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

// validateMembershipMemberIdentity accepts the legacy all-empty identity and
// requires a complete, distinct producer identity when any field is present.
// The producer identity is separate from the Raft server ID so snapshot
// provenance cannot be satisfied by reusing the member's own ID.
func validateMembershipMemberIdentity(member MembershipMember) error {
	if member.PeerNodeID == "" && member.Incarnation == "" && member.Epoch == 0 {
		return nil
	}
	if strings.TrimSpace(member.PeerNodeID) == "" || strings.TrimSpace(member.Incarnation) == "" || member.Epoch == 0 {
		return fmt.Errorf("%w: member %q has an incomplete identity binding", ErrMembershipPlan, member.ID)
	}
	if member.PeerNodeID == member.ID {
		return fmt.Errorf("%w: member %q peer identity equals its server id", ErrMembershipPlan, member.ID)
	}
	return nil
}

// Validate checks the canonical plan format, membership geometry, pin sets and
// self-digest without opening Raft. Admin handlers use it to reject malformed
// plans before consuming a two-principal approval token.
func (p MembershipPlan) Validate() error { return p.validate() }

// ValidateMembershipPlanForBootstrap checks that a canonical plan authorizes
// one process identity against an explicit immutable bootstrap set. The
// command layer uses it before binding a listener or publishing an engine
// marker, so a join flag with no bootstrap context, a local voter absent from
// its bootstrap mode, or a plan built for another bootstrap set fails closed.
// It performs no I/O and does not change Raft membership.
func ValidateMembershipPlanForBootstrap(plan MembershipPlan, clusterID, groupID, nodeID, advertise string, bootstrap []Member, join bool) error {
	return plan.validateFor(clusterID, groupID, nodeID, advertise, bootstrap, join)
}

func (p MembershipPlan) validate() error {
	if p.Format != membershipPlanFormat ||
		(p.Version != membershipPlanVersionV1 && p.Version != membershipPlanVersionV2) {
		return fmt.Errorf("%w: unsupported format or version", ErrMembershipPlan)
	}
	if strings.TrimSpace(p.ClusterID) == "" || strings.TrimSpace(p.GroupID) == "" || p.Revision == 0 {
		return fmt.Errorf("%w: missing cluster, group or revision", ErrMembershipPlan)
	}
	if !validDigest(p.BootstrapSHA256) {
		return fmt.Errorf("%w: invalid bootstrap digest", ErrMembershipPlan)
	}
	if p.PreviousSHA256 != "" && !validDigest(p.PreviousSHA256) {
		return fmt.Errorf("%w: invalid previous digest", ErrMembershipPlan)
	}
	for _, member := range p.PreviousMembers {
		if strings.TrimSpace(member.ID) == "" || strings.TrimSpace(member.Address) == "" {
			return fmt.Errorf("%w: previous member id and address are required", ErrMembershipPlan)
		}
		if err := validateMembershipMemberIdentity(member); err != nil {
			return err
		}
	}
	if len(p.Members) == 0 || len(p.Members) > 1024 {
		return fmt.Errorf("%w: member count %d", ErrMembershipPlan, len(p.Members))
	}
	ids := make(map[string]struct{}, len(p.Members))
	addresses := make(map[string]struct{}, len(p.Members))
	peers := make(map[string]string, len(p.Members))
	for _, member := range p.Members {
		if strings.TrimSpace(member.ID) == "" || strings.TrimSpace(member.Address) == "" {
			return fmt.Errorf("%w: member id and address are required", ErrMembershipPlan)
		}
		if _, exists := ids[member.ID]; exists {
			return fmt.Errorf("%w: duplicate member id %q", ErrMembershipPlan, member.ID)
		}
		if _, exists := addresses[member.Address]; exists {
			return fmt.Errorf("%w: duplicate member address %q", ErrMembershipPlan, member.Address)
		}
		if err := validateMembershipMemberIdentity(member); err != nil {
			return err
		}
		if member.PeerNodeID != "" {
			if previous, exists := peers[member.PeerNodeID]; exists {
				return fmt.Errorf("%w: peer identity %q is shared by members %q and %q", ErrMembershipPlan, member.PeerNodeID, previous, member.ID)
			}
			peers[member.PeerNodeID] = member.ID
		}
		ids[member.ID] = struct{}{}
		addresses[member.Address] = struct{}{}
	}
	bound := 0
	for _, member := range p.Members {
		if member.PeerNodeID != "" {
			bound++
		}
	}
	if bound != 0 && bound != len(p.Members) {
		return fmt.Errorf("%w: identity binding must cover every planned member", ErrMembershipPlan)
	}
	switch p.Version {
	case membershipPlanVersionV1:
		if len(p.PeerCertificateSets) != 0 {
			return fmt.Errorf("%w: version 1 plan cannot carry peer_certificate_sets", ErrMembershipPlan)
		}
		if len(p.PeerCertificates) != 0 {
			if len(p.PeerCertificates) != len(p.Members) {
				return fmt.Errorf("%w: peer certificate pins do not cover every member", ErrMembershipPlan)
			}
			for _, member := range p.Members {
				fingerprint, ok := p.PeerCertificates[member.ID]
				if !ok {
					return fmt.Errorf("%w: member %q has no certificate pin", ErrMembershipPlan, member.ID)
				}
				if _, err := normalizeFingerprint(fingerprint); err != nil {
					return fmt.Errorf("%w: member %q: %v", ErrMembershipPlan, member.ID, err)
				}
			}
		}
	case membershipPlanVersionV2:
		if len(p.PeerCertificates) != 0 {
			return fmt.Errorf("%w: version 2 plan must use peer_certificate_sets, not peer_certificates", ErrMembershipPlan)
		}
		if len(p.PeerCertificateSets) != len(p.Members) {
			return fmt.Errorf("%w: peer certificate sets cover %d entries for %d members",
				ErrMembershipPlan, len(p.PeerCertificateSets), len(p.Members))
		}
		seenFingerprints := make(map[string]string, len(p.Members))
		for _, member := range p.Members {
			set, ok := p.PeerCertificateSets[member.ID]
			if !ok {
				return fmt.Errorf("%w: member %q has no certificate pin set", ErrMembershipPlan, member.ID)
			}
			normalized, err := validateCanonicalCertificateFingerprintSet(set)
			if err != nil {
				return fmt.Errorf("%w: member %q: %v", ErrMembershipPlan, member.ID, err)
			}
			for _, fingerprint := range normalized {
				if other, exists := seenFingerprints[fingerprint]; exists {
					return fmt.Errorf("%w: members %q and %q share certificate %s",
						ErrMembershipPlan, other, member.ID, fingerprint)
				}
				seenFingerprints[fingerprint] = member.ID
			}
		}
	}
	if !validDigest(p.Digest) {
		return fmt.Errorf("%w: invalid plan digest", ErrMembershipPlan)
	}
	expected, err := p.canonicalDigest()
	if err != nil {
		return fmt.Errorf("%w: digest: %v", ErrMembershipPlan, err)
	}
	if expected != p.Digest {
		return fmt.Errorf("%w: digest mismatch", ErrMembershipPlan)
	}
	return nil
}

func validDigest(value string) bool {
	if len(value) != sha256.Size*2 {
		return false
	}
	raw, err := hex.DecodeString(value)
	return err == nil && hex.EncodeToString(raw) == value
}

// validateFor checks that the plan belongs to the local engine identity and
// authorizes this process. join is true only for a fresh member that is absent
// from the bootstrap set and waits for an existing leader.
func (p MembershipPlan) validateFor(clusterID, groupID, nodeID, advertise string, bootstrap []Member, join bool) error {
	if err := p.validate(); err != nil {
		return err
	}
	if p.ClusterID != clusterID || p.GroupID != groupID {
		return fmt.Errorf("%w: plan belongs to cluster/group %q/%q, local is %q/%q",
			ErrMembershipPlan, p.ClusterID, p.GroupID, clusterID, groupID)
	}
	bootstrapDigest, err := configurationDigest(raftConfiguration(bootstrap))
	if err != nil {
		return fmt.Errorf("%w: bootstrap digest: %v", ErrMembershipPlan, err)
	}
	if p.BootstrapSHA256 != bootstrapDigest {
		return fmt.Errorf("%w: plan bootstrap digest does not match Options.Members", ErrMembershipPlan)
	}
	if !p.hasMember(nodeID, advertise) {
		return fmt.Errorf("%w: local node %q at %q is not in the planned voter set", ErrMembershipPlan, nodeID, advertise)
	}
	inBootstrap := hasMember(bootstrap, nodeID, advertise)
	if join && inBootstrap {
		return fmt.Errorf("%w: join mode requires a member absent from the bootstrap set", ErrMembershipPlan)
	}
	if !join && !inBootstrap {
		return fmt.Errorf("%w: a bootstrap member must be present in Options.Members", ErrMembershipPlan)
	}
	return nil
}

// LoadMembershipPlan reads and validates an optional plan file. A missing file
// returns (nil, nil), preserving the static behavior.
func LoadMembershipPlan(dir string) (*MembershipPlan, error) {
	return loadMembershipPlanFile(filepath.Join(dir, membershipPlanFile), membershipPlanFile)
}

// LoadMembershipPlanFile reads one explicit operator-selected plan file. The
// bytes are the same canonical format as membership-plan.json; the caller is
// responsible for placing the plan in the engine directory when the engine
// must also reload it after a restart.
func LoadMembershipPlanFile(path string) (*MembershipPlan, error) {
	return loadMembershipPlanFile(path, path)
}

func loadMembershipPlanFile(path, display string) (*MembershipPlan, error) {
	raw, err := readHashiCorpRegularFile(path, maxMembershipPlanSize)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("%w: read %s: %v", ErrMembershipPlan, display, err)
	}
	var plan MembershipPlan
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&plan); err != nil {
		return nil, fmt.Errorf("%w: decode %s: %v", ErrMembershipPlan, display, err)
	}
	if err := decoder.Decode(&struct{}{}); !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("%w: trailing %s data", ErrMembershipPlan, display)
	}
	if err := plan.validate(); err != nil {
		return nil, err
	}
	canonical, err := json.Marshal(plan)
	if err != nil || !bytes.Equal(canonical, raw) {
		return nil, fmt.Errorf("%w: %s is not canonical JSON", ErrMembershipPlan, display)
	}
	return &plan, nil
}

// PublishMembershipPlan atomically installs a plan. When a plan already
// exists, the new plan must be the immediate revision successor and name the
// exact old digest; an identical plan is idempotent.
func PublishMembershipPlan(dir string, plan MembershipPlan) error {
	return PublishMembershipPlanFile(filepath.Join(dir, membershipPlanFile), plan)
}

// PublishMembershipPlanFile is the explicit-path form of
// PublishMembershipPlan. The destination file must be canonical and is
// replaced atomically after the same revision-chain validation.
func PublishMembershipPlanFile(path string, plan MembershipPlan) error {
	if err := plan.validate(); err != nil {
		return err
	}
	existing, err := loadMembershipPlanFile(path, path)
	if err != nil {
		return err
	}
	if existing != nil {
		if existing.Digest == plan.Digest {
			return nil
		}
		if plan.Revision != existing.Revision+1 || plan.PreviousSHA256 != existing.Digest {
			return fmt.Errorf("%w: plan revision %d does not extend %d", ErrMembershipPlan, plan.Revision, existing.Revision)
		}
		if len(plan.PreviousMembers) != len(existing.Members) {
			return fmt.Errorf("%w: previous member set does not match the prior plan", ErrMembershipPlan)
		}
		for i := range plan.PreviousMembers {
			if plan.PreviousMembers[i] != existing.Members[i] {
				return fmt.Errorf("%w: previous member set does not match the prior plan", ErrMembershipPlan)
			}
		}
		if err := validateMembershipIdentitySuccessor(*existing, plan); err != nil {
			return err
		}
		if err := validateCertificateSetSuccessor(*existing, plan); err != nil {
			return err
		}
	}
	raw, err := json.Marshal(plan)
	if err != nil {
		return fmt.Errorf("%w: encode plan: %v", ErrMembershipPlan, err)
	}
	if len(raw) > maxMembershipPlanSize {
		return fmt.Errorf("%w: encoded plan is %d bytes", ErrMembershipPlan, len(raw))
	}
	dir := filepath.Dir(path)
	if info, err := os.Lstat(path); err == nil && !info.Mode().IsRegular() {
		return fmt.Errorf("%w: %s is not a regular file", ErrMembershipPlan, path)
	} else if err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("%w: inspect %s: %v", ErrMembershipPlan, path, err)
	}
	base := filepath.Base(path)
	temp, err := os.CreateTemp(dir, "."+base+".tmp-")
	if err != nil {
		return fmt.Errorf("%w: create plan temp: %v", ErrMembershipPlan, err)
	}
	tempName := temp.Name()
	defer func() { _ = os.Remove(tempName) }()
	if err := temp.Chmod(0o600); err != nil {
		_ = temp.Close()
		return fmt.Errorf("%w: chmod plan temp: %v", ErrMembershipPlan, err)
	}
	if _, err := temp.Write(raw); err != nil {
		_ = temp.Close()
		return fmt.Errorf("%w: write plan temp: %v", ErrMembershipPlan, err)
	}
	if err := temp.Sync(); err != nil {
		_ = temp.Close()
		return fmt.Errorf("%w: sync plan temp: %v", ErrMembershipPlan, err)
	}
	if err := temp.Close(); err != nil {
		return fmt.Errorf("%w: close plan temp: %v", ErrMembershipPlan, err)
	}
	if err := os.Rename(tempName, path); err != nil {
		return fmt.Errorf("%w: publish plan: %v", ErrMembershipPlan, err)
	}
	if err := utils.SyncDir(dir); err != nil {
		return fmt.Errorf("%w: sync plan directory: %v", ErrMembershipPlan, err)
	}
	return nil
}

func newMembershipPlan(clusterID, groupID string, revision uint64, previous string, previousMembers, bootstrap, members []Member) (MembershipPlan, error) {
	planned := make([]MembershipMember, len(members))
	for i, member := range members {
		planned[i] = MembershipMember{ID: member.ID, Address: member.Address}
	}
	previousPlanned := make([]MembershipMember, len(previousMembers))
	for i, member := range previousMembers {
		previousPlanned[i] = MembershipMember{ID: member.ID, Address: member.Address}
	}
	return newMembershipPlanMembers(clusterID, groupID, revision, previous, previousPlanned, bootstrap, planned)
}

func newMembershipPlanMembers(clusterID, groupID string, revision uint64, previous string, previousMembers []MembershipMember, bootstrap []Member, members []MembershipMember) (MembershipPlan, error) {
	digest, err := configurationDigest(raftConfiguration(bootstrap))
	if err != nil {
		return MembershipPlan{}, err
	}
	plan := MembershipPlan{
		Format: membershipPlanFormat, Version: membershipPlanVersion,
		ClusterID: clusterID, GroupID: groupID, Revision: revision,
		BootstrapSHA256: digest, PreviousSHA256: previous,
	}
	plan.Members = append([]MembershipMember(nil), members...)
	plan.PreviousMembers = append([]MembershipMember(nil), previousMembers...)
	sort.Slice(plan.Members, func(i, j int) bool { return plan.Members[i].ID < plan.Members[j].ID })
	sort.Slice(plan.PreviousMembers, func(i, j int) bool { return plan.PreviousMembers[i].ID < plan.PreviousMembers[j].ID })
	plan.Digest, err = plan.canonicalDigest()
	if err != nil {
		return MembershipPlan{}, err
	}
	if err := plan.validate(); err != nil {
		return MembershipPlan{}, err
	}
	return plan, nil
}

// BuildMembershipPlan constructs one canonical staged plan. previous must be
// the exact prior plan for revisions above one; bootstrap is the original
// cluster voter set whose digest the plan permanently binds. Peer certificate
// pins are optional but, when present, become authoritative for the planned
// member set.
func BuildMembershipPlan(clusterID, groupID string, revision uint64, previous *MembershipPlan, bootstrap, members []Member, peerCertificates map[string]string) (MembershipPlan, error) {
	planned := make([]MembershipMember, len(members))
	for i, member := range members {
		planned[i] = MembershipMember{ID: member.ID, Address: member.Address}
	}
	return BuildMembershipPlanWithIdentities(clusterID, groupID, revision, previous, bootstrap, planned, peerCertificates)
}

// BuildMembershipPlanWithIdentities is the identity-carrying builder for
// plans that must authorize a member absent from the immutable migration
// target manifest. Every planned member may optionally carry PeerNodeID,
// Incarnation and Epoch; the plan digest then binds those identities.
func BuildMembershipPlanWithIdentities(clusterID, groupID string, revision uint64, previous *MembershipPlan, bootstrap []Member, members []MembershipMember, peerCertificates map[string]string) (MembershipPlan, error) {
	if revision == 0 {
		return MembershipPlan{}, fmt.Errorf("%w: revision must be positive", ErrMembershipPlan)
	}
	if revision == 1 && previous != nil {
		return MembershipPlan{}, fmt.Errorf("%w: revision 1 cannot have a previous plan", ErrMembershipPlan)
	}
	if revision > 1 {
		if previous == nil {
			return MembershipPlan{}, fmt.Errorf("%w: revision %d requires the previous plan", ErrMembershipPlan, revision)
		}
		if previous.Revision+1 != revision {
			return MembershipPlan{}, fmt.Errorf("%w: revision %d does not follow %d", ErrMembershipPlan, revision, previous.Revision)
		}
	}
	var previousDigest string
	var previousMembers []MembershipMember
	if previous != nil {
		previousDigest = previous.Digest
		previousMembers = append([]MembershipMember(nil), previous.Members...)
	}
	plan, err := newMembershipPlanMembers(clusterID, groupID, revision, previousDigest, previousMembers, bootstrap, members)
	if err != nil {
		return MembershipPlan{}, err
	}
	if len(peerCertificates) != 0 {
		plan.PeerCertificates = make(map[string]string, len(peerCertificates))
		for id, pin := range peerCertificates {
			plan.PeerCertificates[id] = pin
		}
		plan.Digest, err = plan.canonicalDigest()
		if err != nil {
			return MembershipPlan{}, err
		}
		if err := plan.validate(); err != nil {
			return MembershipPlan{}, err
		}
	}
	return plan, nil
}

// BuildMembershipPlanWithCertificateSets constructs a version 2 plan with an
// explicit old+new pin set per member. It is the certificate-rotation builder:
// callers first publish a plan whose local set contains both the running leaf
// and the replacement leaf, install it on every voter, and only then switch
// local certificates. Previous may be a version 1 or version 2 plan.
func BuildMembershipPlanWithCertificateSets(clusterID, groupID string, revision uint64, previous *MembershipPlan, bootstrap []Member, members []MembershipMember, peerCertificateSets map[string][]string) (MembershipPlan, error) {
	if revision == 0 {
		return MembershipPlan{}, fmt.Errorf("%w: revision must be positive", ErrMembershipPlan)
	}
	if revision == 1 && previous != nil {
		return MembershipPlan{}, fmt.Errorf("%w: revision 1 cannot have a previous plan", ErrMembershipPlan)
	}
	if revision > 1 {
		if previous == nil {
			return MembershipPlan{}, fmt.Errorf("%w: revision %d requires the previous plan", ErrMembershipPlan, revision)
		}
		if previous.Revision+1 != revision {
			return MembershipPlan{}, fmt.Errorf("%w: revision %d does not follow %d", ErrMembershipPlan, revision, previous.Revision)
		}
	}
	var previousDigest string
	var previousMembers []MembershipMember
	if previous != nil {
		previousDigest = previous.Digest
		previousMembers = append([]MembershipMember(nil), previous.Members...)
	}
	digest, err := configurationDigest(raftConfiguration(bootstrap))
	if err != nil {
		return MembershipPlan{}, err
	}
	plan := MembershipPlan{
		Format: membershipPlanFormat, Version: membershipPlanVersionV2,
		ClusterID: clusterID, GroupID: groupID, Revision: revision,
		BootstrapSHA256: digest, PreviousSHA256: previousDigest,
		Members:         append([]MembershipMember(nil), members...),
		PreviousMembers: previousMembers,
	}
	sort.Slice(plan.Members, func(i, j int) bool { return plan.Members[i].ID < plan.Members[j].ID })
	sort.Slice(plan.PreviousMembers, func(i, j int) bool { return plan.PreviousMembers[i].ID < plan.PreviousMembers[j].ID })
	if len(peerCertificateSets) != 0 {
		plan.PeerCertificateSets = make(map[string][]string, len(peerCertificateSets))
		for id, set := range peerCertificateSets {
			normalized, err := normalizeCertificateFingerprintSet(set)
			if err != nil {
				return MembershipPlan{}, fmt.Errorf("%w: member %q: %v", ErrMembershipPlan, id, err)
			}
			plan.PeerCertificateSets[id] = normalized
		}
	}
	plan.Digest, err = plan.canonicalDigest()
	if err != nil {
		return MembershipPlan{}, err
	}
	if err := plan.validate(); err != nil {
		return MembershipPlan{}, err
	}
	if previous != nil {
		if err := validateCertificateSetSuccessor(*previous, plan); err != nil {
			return MembershipPlan{}, err
		}
	}
	return plan, nil
}
