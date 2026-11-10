package quota

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/xml"
	"errors"
	"fmt"
	mountcmd "github.com/lfhy/compactfs/cmd/mount"
	"github.com/lfhy/compactfs/cmd/storage"
	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/quota"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
)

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
			open := func(extra ...string) *storage.Runtime {
				mount := mountcmd.New(conf.GatewayOptions{})
				args := append([]string{"--config", config}, extra...)
				if err := mount.Init(append(args, "/mnt/test")...); err != nil {
					t.Fatal(err)
				}
				storage, err := storage.Open(mount.Profile)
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
			usage := &Command{}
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
