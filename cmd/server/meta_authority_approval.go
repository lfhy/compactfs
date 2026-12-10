package server

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"sync"

	"github.com/lfhy/compactfs/fs/cluster"
)

const (
	metaApprovalActionPlan        = "plan"
	metaApprovalActionCertificate = "certificate"
	metaApprovalActionAdd         = "add"
	metaApprovalActionRemove      = "remove"
	metaApprovalActionTransfer    = "transfer"
	maxMetaApprovalEntries        = 1024
)

// metaAuthorityApprovalRequest is the admin RPC request. The second principal
// repeats the exact action/digest/target/evidence tuple used by the mutation;
// the resulting token is checked again at mutation time.
type metaAuthorityApprovalRequest struct {
	Action         string `json:"action"`
	PlanDigest     string `json:"plan_digest,omitempty"`
	Target         string `json:"target,omitempty"`
	EvidenceDigest string `json:"evidence_digest,omitempty"`
}

type metaAuthorityApprovalResult struct {
	Pending bool   `json:"pending"`
	Token   string `json:"token,omitempty"`
}

// metaMembershipApprovalRequired parses the process-wide opt-in. The default
// remains off so existing operators and regression lanes keep their exact
// behavior; production hardening must select "required" explicitly.
func metaMembershipApprovalRequired(value string) (bool, error) {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "", "off":
		return false, nil
	case "required":
		return true, nil
	default:
		return false, fmt.Errorf("membership approval mode %q must be off or required", value)
	}
}

type metaApprovalBinding struct {
	Action         string
	PlanDigest     string
	Target         string
	EvidenceDigest string
}

func (b metaApprovalBinding) key() string {
	return strings.Join([]string{b.Action, b.PlanDigest, b.Target, b.EvidenceDigest}, "\x00")
}

type metaApprovalPending struct {
	Binding        metaApprovalBinding
	FirstPrincipal string
}

type metaApprovalToken struct {
	Binding    metaApprovalBinding
	Principals [2]string
}

// metaAuthorityApprovalStore is an in-memory, single-process two-principal
// approval gate. Approvals are bound to the exact plan digest/action target and
// evidence digest, and a completed token is consumed before the mutation.
// Restarting the Meta process discards pending/token state; operators must
// re-approve. There is no TTL-based correctness assumption.
type metaAuthorityApprovalStore struct {
	mu      sync.Mutex
	pending map[string]metaApprovalPending
	tokens  map[string]metaApprovalToken
}

func newMetaAuthorityApprovalStore() *metaAuthorityApprovalStore {
	return &metaAuthorityApprovalStore{pending: make(map[string]metaApprovalPending), tokens: make(map[string]metaApprovalToken)}
}

func validMetaApprovalDigest(value string) bool {
	if len(value) != sha256.Size*2 || strings.ToLower(value) != value {
		return false
	}
	_, err := hex.DecodeString(value)
	return err == nil
}

func normalizeMetaApprovalBinding(action, planDigest, target, evidenceDigest string) (metaApprovalBinding, error) {
	binding := metaApprovalBinding{
		Action: strings.TrimSpace(action), PlanDigest: strings.TrimSpace(planDigest),
		Target: strings.TrimSpace(target), EvidenceDigest: strings.TrimSpace(evidenceDigest),
	}
	switch binding.Action {
	case metaApprovalActionPlan, metaApprovalActionCertificate:
		if !validMetaApprovalDigest(binding.PlanDigest) {
			return metaApprovalBinding{}, errors.New("approval requires a canonical lowercase SHA-256 plan digest")
		}
		if binding.Target != "" {
			return metaApprovalBinding{}, errors.New("plan/certificate approval does not take a target")
		}
		if binding.Action == metaApprovalActionCertificate {
			if !validMetaApprovalDigest(binding.EvidenceDigest) {
				return metaApprovalBinding{}, errors.New("certificate approval requires the leaf SHA-256")
			}
		} else if binding.EvidenceDigest != "" {
			return metaApprovalBinding{}, errors.New("plan approval does not take certificate evidence")
		}
	case metaApprovalActionAdd:
		id, address, ok := strings.Cut(binding.Target, "@")
		if !ok || id == "" || address == "" || strings.Contains(address, "@") {
			return metaApprovalBinding{}, errors.New("add approval target must be id@address")
		}
		if binding.EvidenceDigest != "" {
			return metaApprovalBinding{}, errors.New("add approval does not take certificate evidence")
		}
	case metaApprovalActionRemove, metaApprovalActionTransfer:
		if binding.Target == "" || strings.Contains(binding.Target, "@") {
			return metaApprovalBinding{}, fmt.Errorf("%s approval target must be a member id", binding.Action)
		}
		if binding.EvidenceDigest != "" {
			return metaApprovalBinding{}, fmt.Errorf("%s approval does not take certificate evidence", binding.Action)
		}
	default:
		return metaApprovalBinding{}, fmt.Errorf("unknown approval action %q", binding.Action)
	}
	return binding, nil
}

// approve records the first principal or completes the approval with a second,
// distinct principal. It returns complete=false for the first call.
func (s *metaAuthorityApprovalStore) approve(principal string, binding metaApprovalBinding) (string, bool, error) {
	if s == nil {
		return "", false, errors.New("membership approval store is unavailable")
	}
	if strings.TrimSpace(principal) == "" {
		return "", false, errors.New("approval principal identity is required")
	}
	key := binding.key()
	s.mu.Lock()
	defer s.mu.Unlock()
	if pending, ok := s.pending[key]; ok {
		if pending.FirstPrincipal == principal {
			return "", false, errors.New("membership approval requires a different second admin principal")
		}
		if len(s.tokens) >= maxMetaApprovalEntries {
			return "", false, errors.New("membership approval token limit reached")
		}
		for attempts := 0; attempts < 4; attempts++ {
			token, err := cluster.NewSecret()
			if err != nil {
				return "", false, err
			}
			if _, exists := s.tokens[token]; exists {
				continue
			}
			s.tokens[token] = metaApprovalToken{Binding: binding, Principals: [2]string{pending.FirstPrincipal, principal}}
			delete(s.pending, key)
			return token, true, nil
		}
		return "", false, errors.New("could not allocate a unique approval token")
	}
	if len(s.pending) >= maxMetaApprovalEntries {
		return "", false, errors.New("membership approval pending limit reached")
	}
	s.pending[key] = metaApprovalPending{Binding: binding, FirstPrincipal: principal}
	return "", false, nil
}

// consume deletes an exact token before the mutation. A mismatched binding
// leaves the token untouched so a typo cannot burn a valid approval.
func (s *metaAuthorityApprovalStore) consume(token string, binding metaApprovalBinding) error {
	if s == nil {
		return errors.New("membership approval store is unavailable")
	}
	token = strings.TrimSpace(token)
	if token == "" {
		return errors.New("membership approval token is required")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	record, ok := s.tokens[token]
	if !ok {
		return errors.New("membership approval token is unknown or already used")
	}
	if record.Binding != binding {
		return errors.New("membership approval token does not match this exact operation")
	}
	delete(s.tokens, token)
	return nil
}
