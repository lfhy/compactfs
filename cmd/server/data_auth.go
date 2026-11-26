package server

import (
	"context"
	"errors"
	"net/http"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
)

func verifyDataRequest(authority *cluster.Authority, r *http.Request, op clusterdata.Operation, t clusterdata.Transfer) error {
	verified, err := authority.VerifyRequest(r, t.NodeID, string(op), clusterdata.TransferObject(t))
	if err != nil {
		return err
	}
	g := verified.Claims.Grant
	if g.NamespaceID != t.Descriptor.NamespaceID || g.StorageIncarnation != t.StorageIncarnation || g.UploadID != t.UploadID || g.AttemptID != t.AttemptID {
		return cluster.Error(cluster.CodePermissionDenied, "transfer incarnation or attempt mismatch")
	}
	return nil
}

func authorizeDataClient(authority *cluster.Authority) func(*http.Request, clusterdata.Operation, clusterdata.Transfer) error {
	return authorizeDataClientWithIssuer(authority, nil)
}

func authorizeDataClientWithIssuer(authority *cluster.Authority, issuer cluster.Issuer) func(*http.Request, clusterdata.Operation, clusterdata.Transfer) error {
	return func(r *http.Request, op clusterdata.Operation, t clusterdata.Transfer) error {
		requestID, err := cluster.NewSecret()
		if err != nil {
			return err
		}
		planID := requestID
		if t.UploadID != "" {
			planID = t.UploadID
		}
		credentials, err := issueCredentials(r.Context(), authority, issuer, "meta", cluster.Grant{NamespaceID: t.Descriptor.NamespaceID, TargetNodeID: t.NodeID, StorageIncarnation: t.StorageIncarnation, Operation: string(op), PlanID: planID, UploadID: t.UploadID, AttemptID: t.AttemptID, Objects: []cluster.ObjectScope{clusterdata.TransferObject(t)}, Expires: time.Now().Add(time.Minute)})
		if err != nil {
			return err
		}
		return cluster.SignRequest(r, credentials, cluster.RequestScope{TargetNodeID: t.NodeID, Operation: string(op), Object: clusterdata.TransferObject(t), RequestID: requestID})
	}
}

func signDataResponse(authority *cluster.Authority) func(*http.Request, clusterdata.Operation, clusterdata.Transfer, http.Header) error {
	return func(r *http.Request, op clusterdata.Operation, t clusterdata.Transfer, h http.Header) error {
		_, secret, err := authority.VerifyCredentials(r.Header.Get(cluster.HeaderAccessKey), r.Header.Get(cluster.HeaderSecurityToken), t.NodeID)
		if err != nil {
			return err
		}
		h.Set(clusterdata.ResponseSignatureHeader, cluster.SignResponseProof(secret, clusterdata.ResponseProof(r, op, t, h, http.StatusOK)))
		return nil
	}
}

func verifyDataResponse(authority *cluster.Authority) func(*http.Response, clusterdata.Operation, clusterdata.Transfer) error {
	return func(r *http.Response, op clusterdata.Operation, t clusterdata.Transfer) error {
		if r.Request == nil {
			return errors.New("missing data request identity")
		}
		_, secret, err := authority.VerifyCredentials(r.Request.Header.Get(cluster.HeaderAccessKey), r.Request.Header.Get(cluster.HeaderSecurityToken), t.NodeID)
		if err != nil {
			return err
		}
		return clusterdata.VerifyResponse(secret, r, op, t)
	}
}

func issueCredentials(ctx context.Context, authority *cluster.Authority, issuer cluster.Issuer, principal string, grant cluster.Grant) (cluster.Credentials, error) {
	if issuer != nil {
		return issuer(ctx, principal, grant)
	}
	if err := ctx.Err(); err != nil {
		return cluster.Credentials{}, err
	}
	return authority.Issue(principal, grant)
}

// authorityBatchIssuer admits one set of independently scoped replica grants
// through a fresh Authority view. rawIssuer must bypass this Meta's Check: the
// callback already owns the Authority gate, and recursively acquiring it would
// deadlock. External Auth still applies its own independent admission checks.
func authorityBatchIssuer(view func(context.Context, func(cm.Status) error) error, tickets *cluster.Authority, rawIssuer cluster.Issuer, rawBatch cluster.BatchIssuer) cluster.BatchIssuer {
	return func(ctx context.Context, principal string, grants []cluster.Grant) ([]cluster.Credentials, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		credentials := make([]cluster.Credentials, 0, len(grants))
		err := view(ctx, func(cm.Status) error {
			if rawBatch != nil {
				issued, err := rawBatch(ctx, principal, grants)
				if err != nil {
					return err
				}
				if err := ctx.Err(); err != nil {
					return err
				}
				if len(issued) != len(grants) {
					return errors.New("Auth batch issuer returned an incomplete credential set")
				}
				credentials = issued
				return nil
			}
			for _, grant := range grants {
				if err := ctx.Err(); err != nil {
					return err
				}
				credential, err := issueCredentials(ctx, tickets, rawIssuer, principal, grant)
				if err != nil {
					return err
				}
				credentials = append(credentials, credential)
			}
			return ctx.Err()
		})
		if err != nil {
			return nil, err
		}
		return credentials, nil
	}
}
