package server

import (
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
)

func TestDataResponseSignerUsesVerifiedRequestSecret(t *testing.T) {
	keys := cluster.NodeKeys{
		TokenKey:   strings.Repeat("t", 32),
		SecretKey:  strings.Repeat("s", 32),
		ReceiptKey: strings.Repeat("r", 32),
	}
	authority, err := cluster.NewAuthority(cluster.AuthorityConfig{
		ClusterID: "data-auth-cache", Incarnation: "incarnation-1",
		Nodes: map[string]cluster.NodeKeys{"data-1": keys},
	})
	if err != nil {
		t.Fatal(err)
	}
	body := []byte("verified response secret")
	descriptor, err := clusterdata.NewScopedDescriptor("tenant", chunk.Hash(body), int64(len(body)), "raw", body)
	if err != nil {
		t.Fatal(err)
	}
	transfer := clusterdata.Transfer{Descriptor: descriptor, NodeID: "data-1", StorageIncarnation: "disk-1", UploadID: "upload-1", AttemptID: "attempt-1"}
	credentials, err := authority.Issue("meta", cluster.Grant{
		TargetNodeID: "data-1", StorageIncarnation: transfer.StorageIncarnation,
		NamespaceID: descriptor.NamespaceID, Operation: string(clusterdata.Write), PlanID: "plan-1",
		UploadID: transfer.UploadID, AttemptID: transfer.AttemptID,
		Objects: []cluster.ObjectScope{{ID: descriptor.ObjectID, Size: descriptor.EncodedSize, Hash: descriptor.EncodedHash}},
		Expires: time.Now().Add(time.Minute),
	})
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequest(http.MethodPut, "http://data/v1/data/"+descriptor.ObjectID, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := clusterdata.SetTransfer(req, transfer); err != nil {
		t.Fatal(err)
	}
	if err := cluster.SignRequest(req, credentials, cluster.RequestScope{TargetNodeID: transfer.NodeID, Operation: string(clusterdata.Write), Object: clusterdata.TransferObject(transfer), RequestID: "request-1"}); err != nil {
		t.Fatal(err)
	}
	if _, err := verifyDataRequestClaims(authority, req, clusterdata.Write, transfer); err != nil {
		t.Fatal(err)
	}
	if _, ok := cluster.VerifiedRequestSecret(req, authority); !ok {
		t.Fatal("successful data verification did not retain the request-scoped secret")
	}
	other, err := cluster.NewAuthority(cluster.AuthorityConfig{
		ClusterID: "data-auth-cache", Incarnation: "incarnation-1",
		Nodes: map[string]cluster.NodeKeys{"data-1": cluster.NodeKeys{TokenKey: strings.Repeat("a", 32), SecretKey: strings.Repeat("b", 32), ReceiptKey: strings.Repeat("c", 32)}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := cluster.VerifiedRequestSecret(req, other); ok {
		t.Fatal("request secret was reused across Authority instances")
	}
	req.Header.Set(cluster.HeaderRequestID, "mutated")
	if _, ok := cluster.VerifiedRequestSecret(req, authority); ok {
		t.Fatal("request secret survived authenticated header mutation")
	}
	req.Header.Set(cluster.HeaderRequestID, "request-1")
	responseHeaders := make(http.Header)
	if err := signDataResponse(authority)(req, clusterdata.Write, transfer, responseHeaders); err != nil {
		t.Fatal(err)
	}
	secret, err := func() (string, error) {
		_, secret, err := authority.VerifyCredentials(credentials.AccessKeyID, credentials.SecurityToken, transfer.NodeID)
		return secret, err
	}()
	if err != nil {
		t.Fatal(err)
	}
	want := cluster.SignResponseProof(secret, clusterdata.ResponseProof(req, clusterdata.Write, transfer, responseHeaders, http.StatusOK))
	if got := responseHeaders.Get(clusterdata.ResponseSignatureHeader); got != want {
		t.Fatalf("response signature changed: got %q want %q", got, want)
	}
}
