package storage

import (
	"github.com/lfhy/compactfs/conf"
	"os"
	"path/filepath"
	"testing"
)

func TestBackendConfigurationScopesAndOverrides(t *testing.T) {
	config := filepath.Join(t.TempDir(), "config.toml")
	content := `[storage]
backend_type = 's3'
backend = ''
[storage.s3]
bucket = 'files-bucket'
region = 'eu-west-1'
endpoint = 'https://files.example.com'
prefix = 'files'
path_style = true
temp_dir = '~/uploads'
access_key_id = 'files-ak'
secret_access_key = 'files-sk'
session_token = 'files-token'
[block.storage]
backend_type = 's3'
backend = ''
[block.storage.s3]
bucket = 'blocks-bucket'
region = 'us-west-2'
endpoint = 'https://blocks.example.com'
prefix = 'blocks'
addressing_style = 'path'
access_key_id = 'blocks-ak'
secret_access_key = 'blocks-sk'
`
	if err := os.WriteFile(config, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	mount := &mountCommand{}
	if err := mount.Init("--config", config, "--s3-prefix", "override", "--s3-secret-access-key", "override-sk", "/mnt/test"); err != nil {
		t.Fatal(err)
	}
	if mount.opts.Kind != "s3" || mount.opts.S3.Bucket != "files-bucket" || mount.opts.S3.Prefix != "override" || mount.opts.S3.Region != "eu-west-1" || !mount.opts.S3.UsePathStyle || mount.opts.S3.TempDir != conf.ExpandUser("~/uploads") {
		t.Fatalf("mount backend configuration: %+v", mount.opts.BackendConfig)
	}
	if mount.opts.S3.AccessKeyID != "files-ak" || mount.opts.S3.SecretAccessKey != "override-sk" || mount.opts.S3.SessionToken != "files-token" {
		t.Fatal("S3 credential options or CLI override were lost")
	}
	block := &blkCommand{}
	if err := block.Init("--config", config); err != nil {
		t.Fatal(err)
	}
	if block.storage.Kind != "s3" || block.storage.S3.Bucket != "blocks-bucket" || block.storage.S3.Prefix != "blocks" || block.storage.S3.Region != "us-west-2" || block.storage.S3.UsePathStyle {
		t.Fatalf("block configuration leaked across storage sections: %+v", block.storage.BackendConfig)
	}
	if block.storage.S3.AddressingStyle != "path" || block.storage.S3.AccessKeyID != "blocks-ak" || block.storage.S3.SecretAccessKey != "blocks-sk" {
		t.Fatal("block S3 options leaked across configuration sections")
	}
	if err := mount.Init("--config", config, "--backend-type", "disk", "--backend", t.TempDir(), "/mnt/test"); err != nil || mount.opts.Kind != "local" {
		t.Fatalf("local override: %v", err)
	}
	for _, args := range [][]string{
		{"--backend-type", "unknown"}, {"--backend-type", "spdk"}, {"--backend-type", "s3", "--s3-bucket", ""}, {"--backend-type", "local", "--backend", ""},
	} {
		if err := mount.Init(append([]string{"--config", config}, append(args, "/mnt/test")...)...); err == nil {
			t.Errorf("accepted invalid backend configuration: %v", args)
		}
	}
}

func TestS3LocationAndCredentialFlags(t *testing.T) {
	config := filepath.Join(t.TempDir(), "empty.toml")
	if err := os.WriteFile(config, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	for _, location := range [][]string{
		{"--backend", "s3://bucket/tenant%20one/"},
		{"--backend-type", "s3", "--s3-url", "s3://bucket/tenant%20one/"},
	} {
		mount := &mountCommand{}
		args := append([]string{"--config", config}, location...)
		args = append(args, "--s3-addressing-style", "path", "--s3-access-key-id", "option-ak", "--s3-secret-access-key", "option-sk", "--s3-session-token", "option-token", "/mnt/test")
		if err := mount.Init(args...); err != nil {
			t.Fatal(err)
		}
		if mount.opts.Kind != "s3" || mount.opts.Description() != "s3://bucket/tenant%20one/" || mount.opts.S3.AddressingStyle != "path" || mount.opts.S3.AccessKeyID != "option-ak" || mount.opts.S3.SecretAccessKey != "option-sk" || mount.opts.S3.SessionToken != "option-token" {
			t.Fatal("S3 location or credential flags were not applied")
		}
	}
	for _, extra := range [][]string{
		{"--s3-access-key-id", "private-ak"},
		{"--s3-secret-access-key", "private-sk"},
		{"--s3-session-token", "private-token"},
		{"--s3-addressing-style", "virtual", "--s3-path-style"},
		{"--s3-url", "s3://other-bucket/tenant"},
	} {
		mount := &mountCommand{}
		args := append([]string{"--config", config, "--backend", "s3://bucket/tenant"}, extra...)
		if err := mount.Init(append(args, "/mnt/test")...); err == nil {
			t.Fatal("accepted conflicting or incomplete S3 options")
		}
	}
}
