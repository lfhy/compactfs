package storage

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/lfhy/compactfs/conf"
)

func TestArrayConfigScopesAndOverrides(t *testing.T) {
	file := filepath.Join(t.TempDir(), "volume.toml")
	content := `[storage]
backend_type='array'
[storage.array]
id='files'
level='raid1'
parallel=2
[[storage.array.members]]
id='local'
type='local'
path='~/array-files'
[[storage.array.members]]
id='cloud'
type='s3'
[storage.array.members.s3]
url='s3://bucket/mirror'
access_key_id='secret-ak'
secret_access_key='secret-sk'
[block.storage]
backend_type='array'
[block.storage.array]
id='blocks'
level='ec'
data_shards=2
parity_shards=1
[[block.storage.array.members]]
id='one'
type='memory'
[[block.storage.array.members]]
id='two'
type='memory'
[[block.storage.array.members]]
id='three'
type='memory'
`
	if err := os.WriteFile(file, []byte(content), 0600); err != nil {
		t.Fatal(err)
	}
	mount := &mountCommand{}
	if err := mount.Init("-c", file, "--array-parallel", "5", "/mnt/test"); err != nil {
		t.Fatal(err)
	}
	a := mount.opts.Array
	if a.ID != "files" || a.Parallel != 5 || len(a.Members) != 2 || a.Members[0].Path != conf.ExpandUser("~/array-files") || a.Members[1].S3.URL != "s3://bucket/mirror" || a.Members[1].S3.SecretAccessKey != "secret-sk" {
		t.Fatalf("array config: %+v", a)
	}
	block := &blkCommand{}
	if err := block.Init("-c", file); err != nil {
		t.Fatal(err)
	}
	if block.storage.Array.ID != "blocks" || block.storage.Array.DataShards != 2 || len(block.storage.Array.Members) != 3 {
		t.Fatal("block array config scope lost")
	}
}

func TestSPDKArrayConfigurationScopesAndMaintenance(t *testing.T) {
	root := t.TempDir()
	t.Setenv("HOME", root)
	file := filepath.Join(root, "volume.toml")
	content := `[storage]
backend_type='array'
[storage.array]
id='files'
level='raid0'
[[storage.array.members]]
id='one'
type='spdk'
[storage.array.members.spdk]
socket='~/one.sock'
max_conns=12
expected_identity='spdk-v1:one'
[[storage.array.members]]
id='two'
type='spdk'
[storage.array.members.spdk]
socket='~/two.sock'
max_conns=13
expected_identity='spdk-v1:two'
[block.storage]
backend_type='array'
[block.storage.array]
id='blocks'
level='raid0'
[[block.storage.array.members]]
id='block-one'
type='spdk'
[block.storage.array.members.spdk]
socket='~/block-one.sock'
max_conns=7
expected_identity='spdk-v1:block-one'
[[block.storage.array.members]]
id='block-two'
type='memory'
`
	if err := os.WriteFile(file, []byte(content), 0600); err != nil {
		t.Fatal(err)
	}
	mount := &mountCommand{}
	if err := mount.Init("-c", file, "/mnt/test"); err != nil {
		t.Fatal(err)
	}
	for _, profile := range []*Profile{mount.opts, mount.opts.ForMaintenance(MaintenancePolicy{}), mount.opts.ForNewVolume(), mount.opts.ForNamespace(NamespaceConfig{ID: "team"})} {
		member := profile.Array.Members[0]
		if member.Type != "spdk" || member.SPDK.Socket != filepath.Join(root, "one.sock") || member.SPDK.MaxConns != 12 || member.SPDK.ExpectedIdentity != "spdk-v1:one" {
			t.Fatalf("SPDK Array configuration: %+v", member)
		}
	}
	block := &blkCommand{}
	if err := block.Init("-c", file); err != nil {
		t.Fatal(err)
	}
	member := block.storage.Array.Members[0]
	if member.SPDK.Socket != filepath.Join(root, "block-one.sock") || member.SPDK.MaxConns != 7 || member.SPDK.ExpectedIdentity != "spdk-v1:block-one" {
		t.Fatalf("block SPDK Array configuration: %+v", member)
	}
}
