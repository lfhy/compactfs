package auth

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lfhy/compactfs/fs/cluster"
	clusterauth "github.com/lfhy/compactfs/fs/cluster/auth"
)

func TestStagedAdminPublishFailureKeepsOldControlIdentity(t *testing.T) {
	directory, _, server, http := authManageFixture(t)
	ctx := context.Background()
	admin, err := cluster.LoadConfig(filepath.Join(directory, "admin.json"))
	if err != nil {
		t.Fatal(err)
	}
	client, err := clusterauth.NewClient(clusterauth.ClientConfig{Endpoint: http.URL, Epoch: admin.AuthEpoch, Incarnation: admin.Incarnation, RPC: admin.RPCConfig()})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	staged, err := client.CreateKey(ctx, clusterauth.KeyRequest{Principal: "admin", Roles: []string{"admin"}})
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "owned.json")
	original := []byte("already owned")
	if err = os.WriteFile(path, original, 0600); err != nil {
		t.Fatal(err)
	}
	command := &authManageCommand{out: path}
	if _, err = command.publishKey(ctx, client, admin, staged); err == nil {
		t.Fatal("admin credential output overwritten")
	}
	if strings.Contains(err.Error(), staged.SecretAccessKey) {
		t.Fatal("management error disclosed staged SK")
	}
	if _, err = server.Lookup(admin.AccessKeyID, ""); err != nil {
		t.Fatal("failed publication disabled current admin", err)
	}
	if _, err = server.Lookup(staged.AccessKeyID, ""); err == nil {
		t.Fatal("failed publication left an unknown active admin")
	}
	saved, _ := os.ReadFile(path)
	if string(saved) != string(original) {
		t.Fatal("existing output changed")
	}
}
