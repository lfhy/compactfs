package auth

import (
	"testing"

	cm "github.com/lfhy/compactfs/fs/cluster/authority"
)

func TestAuthMigrationAdminMethodClassification(t *testing.T) {
	for _, method := range []string{
		cm.MethodMigrationFence, cm.MethodMigrationClear, cm.MethodMigrationStatus,
		cm.MethodMigrationOperationBegin, cm.MethodMigrationOperationEnd, cm.MethodMigrationCaptureSource,
	} {
		if !isAuthMigrationAdminMethod(method) {
			t.Fatalf("missing Auth migration admin route %q", method)
		}
	}
	for _, method := range []string{"authority.migration.operation.begin.extra", "authority.migration.unknown", "authority.raft"} {
		if isAuthMigrationAdminMethod(method) {
			t.Fatalf("overbroad Auth migration admin route %q", method)
		}
	}
}
