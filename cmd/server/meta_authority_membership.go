package server

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"

	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/utils/hashicorpraft"
)

type metaAuthorityMembershipRequest struct {
	ID      string `json:"id"`
	Address string `json:"address"`
}

type metaAuthorityMembershipPlanRequest struct {
	Plan hashicorpraft.MembershipPlan `json:"plan"`
}

type metaAuthorityMembershipCertificateRequest struct {
	Plan           hashicorpraft.MembershipPlan `json:"plan"`
	CertificatePEM []byte                       `json:"certificate_pem"`
	PrivateKeyPEM  []byte                       `json:"private_key_pem"`
}

const (
	maxAuthorityCertificatePEM = 1 << 20
	maxAuthorityPrivateKeyPEM  = 256 << 10
)

type metaAuthorityMembershipResult struct {
	Members                []hashicorpraft.Member `json:"members"`
	PlanRevision           uint64                 `json:"plan_revision,omitempty"`
	PlanDigest             string                 `json:"plan_digest,omitempty"`
	PlanMemberCount        int                    `json:"plan_member_count,omitempty"`
	CertificateFingerprint string                 `json:"certificate_fingerprint,omitempty"`
}

// newMetaAuthorityMembershipHandler exposes the narrow, authenticated
// HashiCorp voter-management surface. Every mutation is still committed by the
// upstream Raft configuration log; the staged plan only authorizes the exact
// add/remove and never serves as a substitute for consensus state.
func newMetaAuthorityMembershipHandler(authority *cm.Authority) cluster.RPCHandler {
	return func(ctx context.Context, principal cluster.Principal, method string, raw json.RawMessage) (any, error) {
		admin := false
		for _, role := range principal.Roles {
			admin = admin || role == "admin"
		}
		if !admin {
			return nil, cluster.Error(cluster.CodePermissionDenied, "authority membership requires admin role")
		}
		switch method {
		case "authority.membership.config":
			return metaAuthorityMembershipState(ctx, authority)
		case "authority.membership.plan":
			var request metaAuthorityMembershipPlanRequest
			decoder := json.NewDecoder(bytes.NewReader(raw))
			decoder.DisallowUnknownFields()
			if err := decoder.Decode(&request); err != nil {
				return nil, cluster.Error(cluster.CodeInvalidArgument, err.Error())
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
		case "authority.membership.add", "authority.membership.remove":
			var request metaAuthorityMembershipRequest
			decoder := json.NewDecoder(bytes.NewReader(raw))
			decoder.DisallowUnknownFields()
			if err := decoder.Decode(&request); err != nil {
				return nil, cluster.Error(cluster.CodeInvalidArgument, err.Error())
			}
			if method == "authority.membership.add" {
				if request.ID == "" || request.Address == "" {
					return nil, cluster.Error(cluster.CodeInvalidArgument, "member id and address are required")
				}
				if err := authority.AddHashiCorpVoter(ctx, request.ID, request.Address); err != nil {
					return nil, cluster.Error(cluster.CodeUnavailable, err.Error())
				}
			} else {
				if request.ID == "" {
					return nil, cluster.Error(cluster.CodeInvalidArgument, "member id is required")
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

func metaAuthorityMembershipState(ctx context.Context, authority *cm.Authority) (metaAuthorityMembershipResult, error) {
	members, err := authority.HashiCorpConfiguration(ctx)
	if err != nil {
		return metaAuthorityMembershipResult{}, cluster.Error(cluster.CodeUnavailable, err.Error())
	}
	result := metaAuthorityMembershipResult{Members: members}
	if plan := authority.HashiCorpMembershipPlan(); plan != nil {
		result.PlanRevision = plan.Revision
		result.PlanDigest = plan.Digest
		result.PlanMemberCount = len(plan.Members)
	}
	return result, nil
}
