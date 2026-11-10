package clustercli

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/lfhy/compactfs/fs/cluster"
)

func TestClusterInitNamespacesAndMultipleCredentialGroups(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "credentials")
	c := &serverCommand{}
	args := []string{"init", "--directory", dir, "--namespaces", "root,team-a,team-b", "--namespace-keys", "2"}
	if err := c.Init(args...); err != nil {
		t.Fatal(err)
	}
	if err := c.Run(); err != nil {
		t.Fatal(err)
	}
	meta, err := cluster.LoadConfig(filepath.Join(dir, "meta.json"))
	if err != nil {
		t.Fatal(err)
	}
	if !meta.MultiUser || len(meta.NamespaceIDs()) != 3 || meta.Namespaces["team-a"] == "" || meta.Namespaces["team-a"] == meta.Namespaces["team-b"] {
		t.Fatal("missing independent opaque namespace IDs")
	}
	seenAKs, seenSKs := map[string]bool{}, map[string]bool{}
	for _, prefix := range []string{"client", "reader"} {
		for _, namespace := range []string{"", "team-a", "team-b"} {
			var principal string
			for index := 1; index <= 2; index++ {
				filename := prefix + ".json"
				if index == 2 {
					filename = prefix + "-2.json"
				}
				if namespace != "" {
					filename = fmt.Sprintf("%s-%s-%d.json", prefix, namespace, index)
				}
				path := filepath.Join(dir, filename)
				cfg, err := cluster.LoadConfig(path)
				if err != nil {
					t.Fatal(filename, err)
				}
				id := meta.Identities[cfg.AccessKeyID]
				if !cfg.MultiUser || cfg.NamespaceID != meta.Namespaces[namespace] || id.NamespaceID != cfg.NamespaceID || id.SecretAccessKey != cfg.SecretAccessKey || cfg.Role != prefix {
					t.Fatalf("credential scope mismatch: %s", filename)
				}
				if principal != "" && principal != id.Principal {
					t.Fatal("AK groups in one namespace have inconsistent principals")
				}
				principal = id.Principal
				if seenAKs[cfg.AccessKeyID] || seenSKs[cfg.SecretAccessKey] {
					t.Fatal("different credential groups reused secret material")
				}
				seenAKs[cfg.AccessKeyID], seenSKs[cfg.SecretAccessKey] = true, true
				info, err := os.Stat(path)
				if err != nil || info.Mode().Perm() != 0600 || len(cfg.NodeKeys) != 0 || len(cfg.Identities) != 0 {
					t.Fatalf("credential file permissions/contents: %s %v", filename, err)
				}
			}
		}
	}
	for _, role := range []string{"auth", "meta-a", "auth-a", "data-1", "compute-1"} {
		cfg, err := cluster.LoadConfig(filepath.Join(dir, role+".json"))
		if err != nil || !cfg.MultiUser || len(cfg.NamespaceIDs()) != 3 || cfg.NamespaceID != "" {
			t.Fatalf("service catalog %s: %v", role, err)
		}
	}
	before, err := os.ReadFile(filepath.Join(dir, "client-team-a-1.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := c.Run(); err == nil {
		t.Fatal("initialization overwrote existing namespace identities")
	}
	after, _ := os.ReadFile(filepath.Join(dir, "client-team-a-1.json"))
	if !bytes.Equal(before, after) {
		t.Fatal("existing credential changed after refused init")
	}
}

func TestClusterInitRejectsInvalidNamespaceOptionsWithoutFiles(t *testing.T) {
	for _, args := range [][]string{
		{"--namespaces", "../escape"}, {"--namespaces", "team-a,,team-b"},
		{"--namespaces", "team-a,team-a"}, {"--namespace-keys", "0"},
		{"--namespace-keys", "17"}, {"--namespaces", strings.Repeat("x", 65)},
	} {
		t.Run(strings.Join(args, "_"), func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "credentials")
			c := &serverCommand{}
			if err := c.Init(append([]string{"init", "--directory", dir}, args...)...); err != nil {
				t.Fatal(err)
			}
			if err := c.Run(); err == nil {
				t.Fatal("invalid namespace options accepted")
			}
			if entries, err := os.ReadDir(dir); !os.IsNotExist(err) || len(entries) != 0 {
				t.Fatalf("failed init published files: %v %v", entries, err)
			}
		})
	}
}
