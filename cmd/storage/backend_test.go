package storage

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"

	cmdconfig "github.com/lfhy/compactfs/cmd/config"
	"github.com/lfhy/compactfs/fs/quota"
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
	if mount.opts.Kind != "s3" || mount.opts.S3.Bucket != "files-bucket" || mount.opts.S3.Prefix != "override" || mount.opts.S3.Region != "eu-west-1" || !mount.opts.S3.UsePathStyle || mount.opts.S3.TempDir != cmdconfig.ExpandUser("~/uploads") {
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
	usage := &quotaCommand{}
	if err := usage.Init("show", "--config", config); err != nil {
		t.Fatal(err)
	}
	if usage.show.Kind != "s3" || usage.show.S3.Bucket != "files-bucket" || usage.show.S3.Prefix != "files" {
		t.Fatalf("quota selected a different backend: %+v", usage.show.BackendConfig)
	}
	if err := mount.Init("--config", config, "--backend-type", "disk", "--backend", t.TempDir(), "/mnt/test"); err != nil || mount.opts.Kind != "local" {
		t.Fatalf("local override: %v", err)
	}
	for _, args := range [][]string{
		{"--backend-type", "unknown"}, {"--backend-type", "s3", "--s3-bucket", ""}, {"--backend-type", "local", "--backend", ""},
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

func TestConfigShowRedactsS3Credentials(t *testing.T) {
	config := filepath.Join(t.TempDir(), "config.toml")
	content := `[storage.s3]
bucket = 'visible-bucket'
access_key_id = 'private-files-ak'
secret_access_key = 'private-files-sk'
session_token = 'private-files-token'
[block.storage.s3]
access_key_id = 'private-blocks-ak'
secret_access_key = 'private-blocks-sk'
session_token = 'private-blocks-token'
`
	if err := os.WriteFile(config, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, jsonOutput := range []bool{false, true} {
		command := &configCommand{}
		args := []string{"show", "--config", config}
		if jsonOutput {
			args = append(args, "--json")
		}
		if err := command.Init(args...); err != nil {
			t.Fatal(err)
		}
		output, err := os.CreateTemp(t.TempDir(), "config-show-*")
		if err != nil {
			t.Fatal(err)
		}
		func() {
			stdout := os.Stdout
			os.Stdout = output
			defer func() { os.Stdout = stdout }()
			err = command.Run()
		}()
		_ = output.Close()
		if err != nil {
			t.Fatal(err)
		}
		data, err := os.ReadFile(output.Name())
		if err != nil {
			t.Fatal(err)
		}
		if bytes.Contains(data, []byte("private-")) || bytes.Count(data, []byte("[redacted]")) != 6 || !bytes.Contains(data, []byte("visible-bucket")) {
			t.Fatal("config show did not redact all S3 credentials while preserving location")
		}
		if jsonOutput && !json.Valid(data) {
			t.Fatal("redacted config show produced invalid JSON")
		}
	}
	data, err := os.ReadFile(config)
	if err != nil || string(data) != content {
		t.Fatal("config show changed the stored credentials")
	}
}

func TestS3ConfiguredStorageReopensWithoutCacheAndReportsUsage(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "compactfs-test-key")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "compactfs-test-secret")
	t.Setenv("AWS_SESSION_TOKEN", "")
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
	for _, staged := range []bool{false, true} {
		t.Run(fmt.Sprintf("writeback=%t", staged), func(t *testing.T) {
			var mu sync.Mutex
			objects := make(map[string][]byte)
			downloads := 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				defer mu.Unlock()
				if !strings.Contains(r.Header.Get("Authorization"), "Credential=compactfs-test-key/") {
					t.Error("configured storage did not use the AWS credential chain")
				}
				if r.URL.Query().Get("list-type") == "2" {
					type item struct {
						Key  string
						Size int64
					}
					page := struct {
						XMLName     xml.Name `xml:"ListBucketResult"`
						IsTruncated bool
						Contents    []item
					}{}
					for key, data := range objects {
						if strings.HasPrefix(key, r.URL.Query().Get("prefix")) {
							page.Contents = append(page.Contents, item{key, int64(len(data))})
						}
					}
					_ = xml.NewEncoder(w).Encode(page)
					return
				}
				key := strings.TrimPrefix(r.URL.Path, "/bucket/")
				if !strings.HasPrefix(key, "integration/chunks/") && !strings.HasPrefix(key, "integration/metadata/backups/") {
					t.Errorf("unexpected backend object namespace: %q", key)
					w.WriteHeader(400)
					return
				}
				data, exists := objects[key]
				switch r.Method {
				case http.MethodPut:
					if strings.HasPrefix(key, "integration/chunks/") && r.Header.Get("If-None-Match") != "*" {
						t.Error("chunk upload was not conditional")
					}
					if exists {
						w.WriteHeader(412)
						return
					}
					data, err := io.ReadAll(r.Body)
					if err != nil {
						// Stopping periodic backups cancels an in-flight upload;
						// the incomplete body must never be stored by this mock.
						if strings.HasPrefix(key, "integration/metadata/backups/") && errors.Is(err, io.ErrUnexpectedEOF) {
							return
						}
						t.Error(err)
						w.WriteHeader(400)
						return
					}
					objects[key] = data
				case http.MethodGet, http.MethodHead:
					if !exists {
						w.WriteHeader(404)
						return
					}
					w.Header().Set("Content-Length", strconv.Itoa(len(data)))
					if r.Method == http.MethodGet {
						downloads++
						_, _ = w.Write(data)
					}
				case http.MethodDelete:
					delete(objects, key)
				default:
					t.Errorf("unexpected S3 request method: %s", r.Method)
					w.WriteHeader(405)
				}
			}))
			defer server.Close()
			root := t.TempDir()
			config := filepath.Join(root, "config.toml")
			cacheRoot, algorithm := "", "none"
			if staged {
				cacheRoot, algorithm = filepath.Join(root, "cache"), "gzip"
			}
			content := fmt.Sprintf(`[storage]
backend_type = 's3'
backend = ''
metadata = '%s'
cache = '%s'
cache_bytes = '8MiB'
[storage.s3]
bucket = 'bucket'
endpoint = '%s'
prefix = 'integration'
path_style = true
[compression]
codec = '%s'
chunk_size = '4KiB'
[worker]
mode = 'local'
[read]
cache_bytes = '0'
[writeback]
sync_mode = 'backend'
`, filepath.Join(root, "metadata.db"), cacheRoot, server.URL, algorithm)
			if err := os.WriteFile(config, []byte(content), 0o600); err != nil {
				t.Fatal(err)
			}
			open := func(extra ...string) *Runtime {
				mount := &mountCommand{}
				args := append([]string{"--config", config}, extra...)
				if err := mount.Init(append(args, "/mnt/test")...); err != nil {
					t.Fatal(err)
				}
				storage, err := Open(mount.opts)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() {
					if err := storage.Close(); err != nil {
						t.Error(err)
					}
				})
				return storage
			}
			ctx := context.Background()
			storage := open()
			file, err := storage.FileSystem.CreateFile(ctx, 1, "s3-file", 0)
			if err != nil {
				t.Fatal(err)
			}
			payload := bytes.Repeat([]byte("persistent S3 data"), 900)
			if n, err := file.WriteAt(ctx, payload, 333); err != nil || n != len(payload) {
				t.Fatalf("S3-backed write: n=%d err=%v", n, err)
			}
			if err := file.Close(ctx); err != nil {
				t.Fatal(err)
			}
			if err := storage.Close(); err != nil {
				t.Fatal(err)
			}
			// Reopen from the local log with every data cache disabled, and a
			// different current codec to verify persisted representation decoding.
			storage = open("--cache", "", "--codec", "none")
			file, err = storage.FileSystem.OpenFile(ctx, 1, "s3-file")
			if err != nil {
				t.Fatal(err)
			}
			want := append(make([]byte, 333), payload...)
			got := make([]byte, len(want))
			if n, err := file.ReadAt(ctx, got, 0); err != nil || n != len(want) || !bytes.Equal(got, want) {
				t.Fatalf("S3 restart read: n=%d err=%v equal=%t", n, err, bytes.Equal(got, want))
			}
			if err := file.Close(ctx); err != nil {
				t.Fatal(err)
			}
			if err := storage.Close(); err != nil {
				t.Fatal(err)
			}
			usage := &quotaCommand{}
			if err := usage.Init("show", "--config", config, "--json"); err != nil {
				t.Fatal(err)
			}
			output, err := os.CreateTemp(root, "quota-*.json")
			if err != nil {
				t.Fatal(err)
			}
			func() {
				stdout := os.Stdout
				os.Stdout = output
				defer func() { os.Stdout = stdout }()
				err = usage.Run()
			}()
			_ = output.Close()
			if err != nil {
				t.Fatal(err)
			}
			data, err := os.ReadFile(output.Name())
			if err != nil {
				t.Fatal(err)
			}
			var report quota.Report
			if err := json.Unmarshal(data, &report); err != nil || report.Files != 1 || report.LogicalBytes != int64(len(want)) || report.BackendObjects == 0 {
				t.Fatalf("S3 quota report: %+v %v", report, err)
			}
			mu.Lock()
			defer mu.Unlock()
			var chunkObjects int64
			for key := range objects {
				if strings.HasPrefix(key, "integration/chunks/") {
					chunkObjects++
				}
			}
			if downloads == 0 || report.BackendObjects != chunkObjects {
				t.Fatalf("backend was not used after restart or for quota: downloads=%d report=%+v", downloads, report)
			}
		})
	}
}
