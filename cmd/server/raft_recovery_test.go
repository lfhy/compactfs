package server

import (
	"bytes"
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	authcli "github.com/lfhy/compactfs/cmd/auth"
	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/cluster"
)

func TestRaftRecoveryPreservesIdentityAndPublishesPrivateNewGroup(t *testing.T) {
	directory := initializedCluster(t)
	for _, service := range []string{"auth", "meta"} {
		t.Run(service, func(t *testing.T) {
			path := filepath.Join(directory, service+".json")
			source, err := cluster.LoadConfig(path)
			if err != nil {
				t.Fatal(err)
			}
			before, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			state := filepath.Join(t.TempDir(), "native.db")
			if err = os.WriteFile(state, []byte("owned-native-state"), 0600); err != nil {
				t.Fatal(err)
			}
			destination := filepath.Join(t.TempDir(), "recovered-roles")
			builder := &clusterruntime.RecoveryMaterials{ConfigPath: path, OutDir: destination}
			var output bytes.Buffer
			if err = builder.Build(service, "http://127.0.0.1:7430", &output); err != nil {
				t.Fatal(err)
			}
			next, err := cluster.LoadConfig(filepath.Join(destination, service+".json"))
			if err != nil {
				t.Fatal(err)
			}
			if next.Consensus.GroupID == source.Consensus.GroupID || next.Consensus.Generation != source.Consensus.Generation+1 || next.AuthEpoch != source.AuthEpoch || next.Incarnation != source.Incarnation || !reflect.DeepEqual(next.Consensus.Members, source.Consensus.Members) || !reflect.DeepEqual(next.Identities, source.Identities) || !reflect.DeepEqual(next.NodeKeys, source.NodeKeys) || !reflect.DeepEqual(next.Namespaces, source.Namespaces) || next.ReplicaAccessKeyID != source.ReplicaAccessKeyID || next.ReplicaSecretAccessKey != source.ReplicaSecretAccessKey {
				t.Fatal("recovery changed application signing identities or reused the old group")
			}
			for _, name := range []string{service + ".json", next.ReplicaID + ".json", next.Consensus.BootstrapFile} {
				info, statErr := os.Stat(filepath.Join(destination, name))
				if statErr != nil || info.Mode().Perm() != 0600 || info.Size() == 0 {
					t.Fatal("private complete group material missing", name, statErr)
				}
			}
			info, err := os.Stat(destination)
			if err != nil || info.Mode().Perm() != 0700 {
				t.Fatal("recovery directory is not private", err)
			}
			after, _ := os.ReadFile(path)
			native, _ := os.ReadFile(state)
			if !bytes.Equal(before, after) || string(native) != "owned-native-state" {
				t.Fatal("material generation touched source identity or native state")
			}
			var summary struct {
				GroupID         string `json:"group_id"`
				NativeUnchanged bool   `json:"native_state_unchanged"`
			}
			if err = json.Unmarshal(output.Bytes(), &summary); err != nil || summary.GroupID != next.Consensus.GroupID || !summary.NativeUnchanged || bytes.Contains(output.Bytes(), []byte(source.ReplicaSecretAccessKey)) {
				t.Fatal("invalid or secret-bearing recovery summary", err)
			}
			image, _ := os.ReadFile(filepath.Join(destination, next.Consensus.BootstrapFile))
			if err = builder.Build(service, "", &output); err == nil {
				t.Fatal("existing recovery directory overwritten")
			}
			afterImage, _ := os.ReadFile(filepath.Join(destination, next.Consensus.BootstrapFile))
			if !bytes.Equal(image, afterImage) {
				t.Fatal("failed republish changed one-time voting state")
			}
		})
	}
}

func TestRaftRecoveryMemberOverrideAndFailureDoNotPublish(t *testing.T) {
	directory := initializedCluster(t)
	path := filepath.Join(directory, "auth.json")
	for _, members := range []string{
		"missing@http://127.0.0.1:17430@1@100",
		"auth-a@http://127.0.0.1:17430@0@0",
		"../auth-a@http://127.0.0.1:17430@1@100",
	} {
		destination := filepath.Join(t.TempDir(), "new")
		builder := &clusterruntime.RecoveryMaterials{ConfigPath: path, OutDir: destination, Members: members}
		if err := builder.Build("auth", "", &bytes.Buffer{}); err == nil {
			t.Fatal("invalid recovery members accepted", members)
		}
		if _, err := os.Lstat(destination); !os.IsNotExist(err) {
			t.Fatal("failed validation published a partial recovery directory", err)
		}
	}
	destination := filepath.Join(t.TempDir(), "new")
	builder := &clusterruntime.RecoveryMaterials{ConfigPath: path, OutDir: destination, Members: "auth-a@https://gw.example/v1/services/auth/auth-a@7@42"}
	if err := builder.Build("auth", "", &bytes.Buffer{}); err != nil {
		t.Fatal(err)
	}
	identity, err := cluster.LoadConfig(filepath.Join(destination, "auth-a.json"))
	if err != nil || identity.Consensus.Members[0].Weight != 7 || identity.Consensus.Members[0].Priority != 42 || identity.Consensus.Members[0].Endpoint != "https://gw.example/v1/services/auth/auth-a" {
		t.Fatal("explicit offline membership was not retained", err)
	}
	source, err := cluster.LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	source.Consensus.Generation = math.MaxUint64
	maxPath := filepath.Join(t.TempDir(), "max.json")
	if err = writeAuthHAJSON(maxPath, source); err != nil {
		t.Fatal(err)
	}
	builder.ConfigPath, builder.OutDir = maxPath, filepath.Join(t.TempDir(), "overflow")
	if err = builder.Build("auth", "", &bytes.Buffer{}); err == nil {
		t.Fatal("discovery generation overflow accepted")
	}
}

func TestRaftRecoveryRejectsHashiCorpDowngrade(t *testing.T) {
	directory := initializedCluster(t)
	path := filepath.Join(directory, "meta.json")
	cfg, err := cluster.LoadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	hashicorp := *cfg.Consensus
	hashicorp.Engine = "hashicorp-raft"
	hashicorp.Hashicorp = &cluster.HashicorpConsensusConfig{
		GroupID: hashicorp.GroupID, Generation: hashicorp.Generation,
		Bind: "127.0.0.1:17410", Advertise: "127.0.0.1:17410",
		Members: []cluster.HashicorpConsensusMember{{ID: cfg.ReplicaID, Address: "127.0.0.1:17410"}},
		CAFile:  "/missing/ca.pem", CertificateFile: "/missing/cert.pem", PrivateKeyFile: "/missing/key.pem", ServerName: "meta",
		PeerCertificates: map[string]string{cfg.ReplicaID: strings.Repeat("a", 64)},
	}
	cfg.Consensus = &hashicorp
	body, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	hashicorpPath := filepath.Join(t.TempDir(), "meta-hashicorp.json")
	if err = os.WriteFile(hashicorpPath, body, 0600); err != nil {
		t.Fatal(err)
	}
	destination := filepath.Join(t.TempDir(), "recovered")
	if err = (&clusterruntime.RecoveryMaterials{ConfigPath: hashicorpPath, OutDir: destination}).Build("meta", "", &bytes.Buffer{}); err == nil {
		t.Fatal("HashiCorp recovery was silently downgraded to weighted materials")
	}
	if _, err = os.Lstat(destination); !os.IsNotExist(err) {
		t.Fatalf("failed HashiCorp recovery published material: %v", err)
	}
}

func TestRaftRecoveryTypedCommands(t *testing.T) {
	directory := initializedCluster(t)
	auth := authcli.New(conf.GatewayOptions{})
	if err := auth.Init("raft-init", "--cluster-config", filepath.Join(directory, "auth.json"), "--out-dir", filepath.Join(t.TempDir(), "auth")); err != nil {
		t.Fatal("auth recovery did not select its typed command", err)
	}
	meta := &Command{}
	if err := meta.Init("raft-init", "--cluster-config", filepath.Join(directory, "meta.json"), "--out-dir", filepath.Join(t.TempDir(), "meta")); err != nil || meta.raftInitRecovery == nil {
		t.Fatal("server recovery did not select its typed command", err)
	}
	if err := meta.Run(); err != nil {
		t.Fatal("server recovery material generation failed", err)
	}
	for _, args := range [][]string{{}, {"--cluster-config", "source.json"}, {"--cluster-config", "source.json", "--out-dir", "out", "extra"}} {
		if err := authcli.New(conf.GatewayOptions{}).Init(append([]string{"raft-init"}, args...)...); err == nil {
			t.Fatal("incomplete or ambiguous recovery command accepted", args)
		}
	}
}
