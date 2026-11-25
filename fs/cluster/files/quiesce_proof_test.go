package files

import (
	"context"
	"errors"
	"testing"
)

func TestQuiesceProofRequiresActiveCallbackAndReportsDrainedService(t *testing.T) {
	f := newIntegrationFixture(t, t.TempDir(), false, 64<<10)
	if _, err := f.server.QuiesceProof(); !errors.Is(err, ErrQuiesceProofUnavailable) {
		t.Fatal("quiesce proof succeeded outside a Quiesce callback")
	}
	var got QuiesceProof
	err := f.server.Quiesce(context.Background(), func() error {
		var err error
		got, err = f.server.QuiesceProof()
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	if got.Version != QuiesceProofVersion || got.ClusterID != "integration" || got.NodeID != "meta" || len(got.Namespaces) != 1 {
		t.Fatalf("unexpected quiesce proof: %+v", got)
	}
	if got.Namespaces[0].NamespaceID != "" || got.Namespaces[0].MetadataInstance == "" || got.Namespaces[0].MutationOps != 0 {
		t.Fatalf("unexpected namespace proof: %+v", got.Namespaces[0])
	}
	if _, err := f.server.QuiesceProof(); !errors.Is(err, ErrQuiesceProofUnavailable) {
		t.Fatalf("proof remained usable after callback: %v", err)
	}
}
