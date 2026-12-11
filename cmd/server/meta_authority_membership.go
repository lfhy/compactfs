package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"

	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/utils/hashicorpraft"
)

type metaAuthorityMembershipRequest struct {
	ID            string `json:"id"`
	Address       string `json:"address"`
	ApprovalToken string `json:"approval_token,omitempty"`
}

type metaAuthorityMembershipPlanRequest struct {
	Plan          hashicorpraft.MembershipPlan `json:"plan"`
	ApprovalToken string                       `json:"approval_token,omitempty"`
}

type metaAuthorityMembershipCertificateRequest struct {
	Plan           hashicorpraft.MembershipPlan `json:"plan"`
	CertificatePEM []byte                       `json:"certificate_pem"`
	PrivateKeyPEM  []byte                       `json:"private_key_pem"`
	ApprovalToken  string                       `json:"approval_token,omitempty"`
}

const (
	maxAuthorityCertificatePEM = 1 << 20
	maxAuthorityPrivateKeyPEM  = 256 << 10
)

type metaAuthorityMembershipResult struct {
	Members                []hashicorpraft.Member `json:"members"`
	NodeID                 string                 `json:"node_id,omitempty"`
	LeaderID               string                 `json:"leader_id,omitempty"`
	Term                   uint64                 `json:"term,omitempty"`
	PlanRevision           uint64                 `json:"plan_revision,omitempty"`
	PlanDigest             string                 `json:"plan_digest,omitempty"`
	PlanMemberCount        int                    `json:"plan_member_count,omitempty"`
	CertificateFingerprint string                 `json:"certificate_fingerprint,omitempty"`
}

// authorityMembershipRequiresLeader keeps local staging/observation methods
// reachable on every voter while mutations and the normal status view retain
// the active-leader gate. The leader handoff itself can close the initiating
// response stream, so clients need an authenticated follower observation to
// prove the resulting leader rather than treating EOF as success.
func authorityMembershipRequiresLeader(method string) bool {
	switch method {
	case "authority.membership.plan", "authority.membership.certificate",
		"authority.membership.approve", "authority.membership.observe":
		return false
	default:
		return true
	}
}

// newMetaAuthorityMembershipHandler exposes the narrow, authenticated
// HashiCorp voter-management surface. Every mutation is still committed by the
// upstream Raft configuration log; the staged plan only authorizes the exact
// add/remove and never serves as a substitute for consensus state. When
// approvalRequired is set, the exact mutation additionally needs a token
// completed by two distinct admin principals on this process.
func newMetaAuthorityMembershipHandler(authority *cm.Authority, approvals *metaAuthorityApprovalStore, approvalRequired bool) cluster.RPCHandler {
	return func(ctx context.Context, principal cluster.Principal, method string, raw json.RawMessage) (any, error) {
		admin := false
		for _, role := range principal.Roles {
			admin = admin || role == "admin"
		}
		if !admin {
			return nil, cluster.Error(cluster.CodePermissionDenied, "authority membership requires admin role")
		}
		consume := func(token string, binding metaApprovalBinding, normalizeErr error) error {
			if !approvalRequired {
				return nil
			}
			if normalizeErr != nil {
				return cluster.Error(cluster.CodeInvalidArgument, normalizeErr.Error())
			}
			if strings.TrimSpace(token) == "" {
				return cluster.Error(cluster.CodeInvalidArgument, "approval_token is required when membership approval mode is required")
			}
			if err := approvals.consume(token, binding); err != nil {
				return cluster.Error(cluster.CodePermissionDenied, err.Error())
			}
			return nil
		}
		switch method {
		case "authority.membership.approve":
			var request metaAuthorityApprovalRequest
			decoder := json.NewDecoder(bytes.NewReader(raw))
			decoder.DisallowUnknownFields()
			if err := decoder.Decode(&request); err != nil {
				return nil, cluster.Error(cluster.CodeInvalidArgument, err.Error())
			}
			if !approvalRequired {
				return nil, cluster.Error(cluster.CodeUnavailable, "membership approval mode is off on this process")
			}
			binding, err := normalizeMetaApprovalBinding(request.Action, request.PlanDigest, request.Target, request.EvidenceDigest)
			if err != nil {
				return nil, cluster.Error(cluster.CodeInvalidArgument, err.Error())
			}
			token, complete, err := approvals.approve(principal.ID, binding)
			if err != nil {
				return nil, cluster.Error(cluster.CodeResourceExhausted, err.Error())
			}
			if !complete {
				return metaAuthorityApprovalResult{Pending: true}, nil
			}
			return metaAuthorityApprovalResult{Token: token}, nil
		case "authority.membership.config", "authority.membership.observe":
			return metaAuthorityMembershipState(ctx, authority)
		case "authority.membership.plan":
			var request metaAuthorityMembershipPlanRequest
			decoder := json.NewDecoder(bytes.NewReader(raw))
			decoder.DisallowUnknownFields()
			if err := decoder.Decode(&request); err != nil {
				return nil, cluster.Error(cluster.CodeInvalidArgument, err.Error())
			}
			if err := request.Plan.Validate(); err != nil {
				return nil, cluster.Error(cluster.CodeInvalidArgument, err.Error())
			}
			binding := metaApprovalBinding{Action: metaApprovalActionPlan, PlanDigest: request.Plan.Digest}
			if err := consume(request.ApprovalToken, binding, nil); err != nil {
				return nil, err
			}
			if err := authority.InstallHashiCorpMembershipPlan(ctx, request.Plan); err != nil {
				return nil, cluster.Error(cluster.CodeUnavailable, err.Error())
			}
			return metaAuthorityMembershipState(ctx, authority)
		case "authority.membership.certificate":
			var request metaAuthorityMembershipCertificateRequest
			decoder := json.NewDecoder(bytes.NewReader(raw))
			decoder.DisallowUnknownFields()
			if err := decoder.Decode(&request); err != nil {
				return nil, cluster.Error(cluster.CodeInvalidArgument, err.Error())
			}
			defer clear(request.PrivateKeyPEM)
			if len(request.CertificatePEM) == 0 || len(request.PrivateKeyPEM) == 0 {
				return nil, cluster.Error(cluster.CodeInvalidArgument, "certificate_pem and private_key_pem are required")
			}
			if len(request.CertificatePEM) > maxAuthorityCertificatePEM || len(request.PrivateKeyPEM) > maxAuthorityPrivateKeyPEM {
				return nil, cluster.Error(cluster.CodeInvalidArgument, "certificate or private key exceeds the bounded request size")
			}
			cert, err := tls.X509KeyPair(request.CertificatePEM, request.PrivateKeyPEM)
			if err != nil {
				return nil, cluster.Error(cluster.CodeInvalidArgument, "parse certificate material: "+err.Error())
			}
			if err := request.Plan.Validate(); err != nil {
				return nil, cluster.Error(cluster.CodeInvalidArgument, err.Error())
			}
			evidence, err := metaCertificateEvidenceDigest(cert)
			if err != nil {
				return nil, cluster.Error(cluster.CodeInvalidArgument, err.Error())
			}
			binding := metaApprovalBinding{Action: metaApprovalActionCertificate, PlanDigest: request.Plan.Digest, EvidenceDigest: evidence}
			if err := consume(request.ApprovalToken, binding, nil); err != nil {
				return nil, err
			}
			fingerprint, err := authority.InstallHashiCorpLocalCertificate(ctx, cert, request.Plan)
			if err != nil {
				return nil, cluster.Error(cluster.CodeUnavailable, err.Error())
			}
			result, err := metaAuthorityMembershipState(ctx, authority)
			if err != nil {
				return nil, err
			}
			result.CertificateFingerprint = fingerprint
			return result, nil
		case "authority.membership.transfer":
			var request metaAuthorityMembershipRequest
			decoder := json.NewDecoder(bytes.NewReader(raw))
			decoder.DisallowUnknownFields()
			if err := decoder.Decode(&request); err != nil {
				return nil, cluster.Error(cluster.CodeInvalidArgument, err.Error())
			}
			request.ID = strings.TrimSpace(request.ID)
			if request.ID == "" || request.Address != "" {
				return nil, cluster.Error(cluster.CodeInvalidArgument, "transfer requires only a member id")
			}
			binding, bindingErr := normalizeMetaApprovalBinding(metaApprovalActionTransfer, "", request.ID, "")
			if err := consume(request.ApprovalToken, binding, bindingErr); err != nil {
				return nil, err
			}
			// Leadership transfer does not change membership or the staged plan.
			// Capture the leader-bound view before stepping down: after the
			// transfer the old leader is a follower, and GetConfiguration can
			// time out while the target is still becoming ready. Returning that
			// transient error would audit a completed transfer as failed.
			result, err := metaAuthorityMembershipState(ctx, authority)
			if err != nil {
				return nil, err
			}
			if err := authority.TransferHashiCorpLeadership(ctx, request.ID); err != nil {
				return nil, cluster.Error(cluster.CodeUnavailable, err.Error())
			}
			status := authority.Status()
			result.NodeID, result.LeaderID, result.Term = status.NodeID, status.LeaderID, status.Term
			return result, nil
		case "authority.membership.add", "authority.membership.remove":
			var request metaAuthorityMembershipRequest
			decoder := json.NewDecoder(bytes.NewReader(raw))
			decoder.DisallowUnknownFields()
			if err := decoder.Decode(&request); err != nil {
				return nil, cluster.Error(cluster.CodeInvalidArgument, err.Error())
			}
			request.ID = strings.TrimSpace(request.ID)
			request.Address = strings.TrimSpace(request.Address)
			if method == "authority.membership.add" {
				if request.ID == "" || request.Address == "" {
					return nil, cluster.Error(cluster.CodeInvalidArgument, "member id and address are required")
				}
				binding, bindingErr := normalizeMetaApprovalBinding(metaApprovalActionAdd, "", request.ID+"@"+request.Address, "")
				if err := consume(request.ApprovalToken, binding, bindingErr); err != nil {
					return nil, err
				}
				if err := authority.AddHashiCorpVoter(ctx, request.ID, request.Address); err != nil {
					return nil, cluster.Error(cluster.CodeUnavailable, err.Error())
				}
			} else {
				if request.ID == "" {
					return nil, cluster.Error(cluster.CodeInvalidArgument, "member id is required")
				}
				binding, bindingErr := normalizeMetaApprovalBinding(metaApprovalActionRemove, "", request.ID, "")
				if err := consume(request.ApprovalToken, binding, bindingErr); err != nil {
					return nil, err
				}
				if err := authority.RemoveHashiCorpServer(ctx, request.ID); err != nil {
					return nil, cluster.Error(cluster.CodeUnavailable, err.Error())
				}
			}
			return metaAuthorityMembershipState(ctx, authority)
		default:
			return nil, cluster.Error(cluster.CodeNotFound, "unknown authority membership method")
		}
	}
}

// metaCertificateEvidenceDigest binds an approval to the exact leaf bytes.
func metaCertificateEvidenceDigest(cert tls.Certificate) (string, error) {
	if len(cert.Certificate) == 0 {
		return "", errors.New("certificate material contains no leaf")
	}
	sum := sha256.Sum256(cert.Certificate[0])
	return hex.EncodeToString(sum[:]), nil
}

func metaAuthorityMembershipState(ctx context.Context, authority *cm.Authority) (metaAuthorityMembershipResult, error) {
	members, err := authority.HashiCorpConfiguration(ctx)
	if err != nil {
		return metaAuthorityMembershipResult{}, cluster.Error(cluster.CodeUnavailable, err.Error())
	}
	status := authority.Status()
	result := metaAuthorityMembershipResult{
		Members: members, NodeID: status.NodeID, LeaderID: status.LeaderID, Term: status.Term,
	}
	if plan := authority.HashiCorpMembershipPlan(); plan != nil {
		result.PlanRevision = plan.Revision
		result.PlanDigest = plan.Digest
		result.PlanMemberCount = len(plan.Members)
	}
	return result, nil
}
