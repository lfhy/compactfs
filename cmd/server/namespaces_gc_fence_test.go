package server

import (
	"testing"

	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

func TestReplicatedDeletionFenceAvailabilityFailsClosed(t *testing.T) {
	if replicatedDeletionFenceAvailable(nil) {
		t.Fatal("no Authority scope was reported as fence-capable")
	}
	if replicatedDeletionFenceAvailable([]namespaceAuthorityScope{{}}) {
		t.Fatal("a scope with a nil Authority was reported as fence-capable")
	}
	if !replicatedDeletionFenceAvailable([]namespaceAuthorityScope{{authority: &cm.Authority{}}}) {
		t.Fatal("an Authority scope was not reported as fence-capable")
	}
}
