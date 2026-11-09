package cmd

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	"github.com/lfhy/compactfs/fs/clusterdata"
)

const clusterResponseSignature = "X-Cpfs-Response-Signature"

func jsonMarshalClusterConfig(cfg cluster.Config) ([]byte, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return json.MarshalIndent(cfg, "", "  ")
}
func transferObject(t clusterdata.Transfer) cluster.ObjectScope {
	return cluster.ObjectScope{ID: t.Descriptor.ObjectID, Size: t.Descriptor.EncodedSize, Hash: t.Descriptor.EncodedHash}
}
func verifyDataRequest(authority *cluster.Authority, r *http.Request, op clusterdata.Operation, t clusterdata.Transfer) error {
	verified, err := authority.VerifyRequest(r, t.NodeID, string(op), transferObject(t))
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
		credentials, err := issueCredentials(r.Context(), authority, issuer, "meta", cluster.Grant{NamespaceID: t.Descriptor.NamespaceID, TargetNodeID: t.NodeID, StorageIncarnation: t.StorageIncarnation, Operation: string(op), PlanID: planID, UploadID: t.UploadID, AttemptID: t.AttemptID, Objects: []cluster.ObjectScope{transferObject(t)}, Expires: time.Now().Add(time.Minute)})
		if err != nil {
			return err
		}
		return cluster.SignRequest(r, credentials, cluster.RequestScope{TargetNodeID: t.NodeID, Operation: string(op), Object: transferObject(t), RequestID: requestID})
	}
}
func receiptBytes(r clusterdata.Receipt) []byte {
	r.Signature = ""
	body, _ := json.Marshal(r)
	return body
}

type dataResponseProof struct {
	RequestID       string                `json:"request_id"`
	Operation       clusterdata.Operation `json:"operation"`
	Transfer        clusterdata.Transfer  `json:"transfer"`
	Status          int                   `json:"status"`
	ContentLength   string                `json:"content_length"`
	ContentEncoding string                `json:"content_encoding"`
	Descriptor      string                `json:"descriptor"`
	Node            string                `json:"node"`
	Storage         string                `json:"storage"`
}

func responseProof(r *http.Request, op clusterdata.Operation, t clusterdata.Transfer, h http.Header, status int) []byte {
	proof := dataResponseProof{RequestID: r.Header.Get(cluster.HeaderRequestID), Operation: op, Transfer: t, Status: status, ContentLength: h.Get("Content-Length"), ContentEncoding: h.Get("Content-Encoding"), Descriptor: h.Get(clusterdata.DescriptorHeader), Node: h.Get(clusterdata.NodeHeader), Storage: h.Get(clusterdata.StorageHeader)}
	if op == clusterdata.Write {
		// net/http may synthesize a short JSON receipt's transport length after
		// the signer runs. The receipt itself has a separate durable signature.
		proof.ContentLength, proof.ContentEncoding = "", ""
	}
	body, _ := json.Marshal(proof)
	return body
}
func signDataResponse(authority *cluster.Authority) func(*http.Request, clusterdata.Operation, clusterdata.Transfer, http.Header) error {
	return func(r *http.Request, op clusterdata.Operation, t clusterdata.Transfer, h http.Header) error {
		_, secret, err := authority.VerifyCredentials(r.Header.Get(cluster.HeaderAccessKey), r.Header.Get(cluster.HeaderSecurityToken), t.NodeID)
		if err != nil {
			return err
		}
		h.Set(clusterResponseSignature, cluster.SignResponseProof(secret, responseProof(r, op, t, h, http.StatusOK)))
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
		return cluster.VerifyResponseProof(secret, responseProof(r.Request, op, t, r.Header, r.StatusCode), r.Header.Get(clusterResponseSignature))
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
