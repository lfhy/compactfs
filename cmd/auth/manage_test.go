package auth

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	servercli "github.com/lfhy/compactfs/cmd/server"
	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/cluster"
	clusterauth "github.com/lfhy/compactfs/fs/cluster/auth"
)

func authManageFixture(t *testing.T) (string, cluster.Config, *clusterauth.Server, *httptest.Server) {
	t.Helper()
	root := t.TempDir()
	t.Setenv("HOME", root)
	directory := filepath.Join(root, "credentials")
	init := servercli.New(conf.GatewayOptions{})
	if err := init.Init("init", "--directory", directory, "--compute-nodes", "0"); err != nil {
		t.Fatal(err)
	}
	if err := init.Run(); err != nil {
		t.Fatal(err)
	}
	cfg, err := cluster.LoadConfig(filepath.Join(directory, "auth.json"))
	if err != nil {
		t.Fatal(err)
	}
	server, err := clusterauth.NewServer(clusterauth.Config{Identity: cfg, StatePath: filepath.Join(root, "auth.db")})
	if err != nil {
		t.Fatal(err)
	}
	http := httptest.NewServer(server)
	t.Cleanup(func() { server.Close(context.Background()); http.Close() })
	return directory, cfg, server, http
}

func TestAuthManageNamespaceKeysAndOfflineBackup(t *testing.T) {
	directory, auth, server, http := authManageFixture(t)
	ctx := context.Background()
	run := func(extra ...string) (string, error) {
		t.Helper()
		c := &authManageCommand{gatewayOptions: conf.GatewayOptions{Gateway: http.URL}}
		args := append([]string(nil), extra...)
		args = append(args, "--cluster-config", filepath.Join(directory, "admin.json"))
		if err := c.Init(args...); err != nil {
			return "", err
		}
		var out bytes.Buffer
		err := c.run(ctx, &out)
		return out.String(), err
	}
	raw, err := run("namespace", "create", "--name", "team-a", "--quota-bytes", "1024")
	if err != nil {
		t.Fatal(err)
	}
	var policy clusterauth.NamespacePolicy
	if err = json.Unmarshal([]byte(raw), &policy); err != nil || policy.ID == "" || policy.QuotaBytes != 1024 {
		t.Fatalf("policy %s %v", raw, err)
	}
	first := filepath.Join(t.TempDir(), "first.json")
	raw, err = run("key", "create", "--namespace", "team-a", "--principal", "alice", "--out", first)
	if err != nil {
		t.Fatal(err)
	}
	key, err := cluster.LoadConfig(first)
	if err != nil || key.NamespaceID != policy.ID || key.Role != "client" {
		t.Fatalf("client %+v %v", key, err)
	}
	stat, err := os.Stat(first)
	if err != nil || stat.Mode().Perm() != 0600 {
		t.Fatalf("credential permissions %v %v", stat, err)
	}
	if strings.Contains(raw, key.SecretAccessKey) {
		t.Fatal("SK appeared in management output")
	}
	before, _ := server.ListKeys(ctx, policy.ID)
	if _, err = run("key", "create", "--namespace", "team-a", "--out", first); err == nil {
		t.Fatal("existing output replaced")
	}
	after, _ := server.ListKeys(ctx, policy.ID)
	if len(after) != len(before) {
		t.Fatal("existing output caused an orphan AK")
	}
	rotated := filepath.Join(t.TempDir(), "rotated.json")
	if _, err = run("key", "rotate", "--ak", key.AccessKeyID, "--out", rotated); err != nil {
		t.Fatal(err)
	}
	if _, err = server.Lookup(key.AccessKeyID, ""); err == nil {
		t.Fatal("old rotated AK still authenticates")
	}
	next, err := cluster.LoadConfig(rotated)
	if err != nil || next.AccessKeyID == key.AccessKeyID || next.NamespaceID != policy.ID {
		t.Fatalf("rotated %+v %v", next, err)
	}
	admin, _ := cluster.LoadConfig(filepath.Join(directory, "admin.json"))
	var serviceAK string
	for ak, identity := range auth.Identities {
		if len(identity.Roles) == 1 && identity.Roles[0] == "meta" {
			serviceAK = ak
			break
		}
	}
	if _, err = run("key", "rotate", "--ak", serviceAK, "--out", filepath.Join(t.TempDir(), "service.json")); err == nil {
		t.Fatal("service key rotation modified unsupported output")
	}
	if _, err = server.Lookup(serviceAK, ""); err != nil {
		t.Fatal("unsupported rotation disabled service", err)
	}
	if _, err = run("namespace", "update", "--namespace", "team-a", "--disabled"); err != nil {
		t.Fatal(err)
	}
	if _, err = server.Lookup(next.AccessKeyID, ""); err == nil {
		t.Fatal("disabled namespace still authenticates")
	}
	if _, err = run("namespace", "update", "--namespace", "team-a", "--disabled=false", "--quota-bytes", "2048"); err != nil {
		t.Fatal(err)
	}
	if _, err = server.Lookup(next.AccessKeyID, ""); err != nil {
		t.Fatal(err)
	}
	// --wait failure reports a committed Auth change rather than a completed
	// cluster-wide revocation. This listener serves Auth, not Meta's sync method.
	if _, err = run("key", "disable", "--ak", next.AccessKeyID, "--wait", "--meta-server", http.URL); err == nil || !strings.Contains(err.Error(), "Auth 已提交") {
		t.Fatalf("wait outcome %v", err)
	}
	if _, err = server.Lookup(next.AccessKeyID, ""); err == nil {
		t.Fatal("wait failure rolled back Auth revocation")
	}
	newAdminPath := filepath.Join(t.TempDir(), "admin-new.json")
	if _, err = run("key", "rotate", "--ak", admin.AccessKeyID, "--out", newAdminPath); err != nil {
		t.Fatal(err)
	}
	newAdmin, err := cluster.LoadConfig(newAdminPath)
	if err != nil || newAdmin.Role != "admin" {
		t.Fatalf("admin rotation config %+v %v", newAdmin, err)
	}
	if _, err = server.Lookup(admin.AccessKeyID, ""); err == nil {
		t.Fatal("rotated admin reused old control credentials")
	}
	if _, err = server.Lookup(newAdmin.AccessKeyID, ""); err != nil {
		t.Fatal("new admin unavailable", err)
	}
	backup := filepath.Join(t.TempDir(), "auth.image")
	create := &authManageCommand{}
	if err = create.Init("backup", "create", "--state", filepath.Join(filepath.Dir(directory), "auth.db"), "--out", backup); err != nil {
		t.Fatal(err)
	}
	if err = create.run(ctx, &bytes.Buffer{}); err == nil {
		t.Fatal("offline backup read running database")
	}
	if err = server.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if err = create.run(ctx, &bytes.Buffer{}); err != nil {
		t.Fatal(err)
	}
	stat, _ = os.Stat(backup)
	if stat.Mode().Perm() != 0600 {
		t.Fatal("backup contains secrets with broad permissions")
	}
	auth.AuthEpoch++
	auth.Incarnation = "auth-disaster-generation"
	data, err := clusterruntime.MarshalConfig(auth)
	if err != nil {
		t.Fatal(err)
	}
	identity := filepath.Join(t.TempDir(), "auth-new.json")
	if err = conf.WriteNew(identity, data); err != nil {
		t.Fatal(err)
	}
	restored := filepath.Join(t.TempDir(), "restored", "auth.db")
	restore := &authManageCommand{}
	if err = restore.Init("backup", "restore", "--state", restored, "--in", backup, "--cluster-config", identity); err != nil {
		t.Fatal(err)
	}
	var report bytes.Buffer
	if err = restore.run(ctx, &report); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(report.String(), "\"users_retired\":true") || !strings.Contains(report.String(), "\"fresh_ha_wal_required\":true") {
		t.Fatalf("recovery policy not visible: %s", report.String())
	}
	recovered, err := clusterauth.NewServer(clusterauth.Config{Identity: auth, StatePath: restored})
	if err != nil {
		t.Fatal(err)
	}
	defer recovered.Close(ctx)
	if _, err = recovered.Lookup(next.AccessKeyID, ""); err == nil {
		t.Fatal("CLI restore resurrected revoked AK")
	}
	if _, err = recovered.Lookup(newAdmin.AccessKeyID, ""); err != nil {
		t.Fatal("recovery lost current admin", err)
	}
}

func TestAuthManageValidation(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	for _, args := range [][]string{{"namespace", "create"}, {"key", "create", "--cluster-config", "admin.json"}, {"key", "rotate", "--cluster-config", "admin.json", "--out", "new.json"}, {"backup", "create", "--out", "image"}, {"backup", "restore", "--state", "new.db", "--in", "image"}, {"namespace", "list", "--cluster-config", "admin.json", "--wait"}} {
		if err := new(authManageCommand).Init(args...); err == nil {
			t.Fatalf("invalid management args accepted %v", args)
		}
	}
}
