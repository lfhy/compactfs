package server

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/lfhy/compactfs/fs/cluster"
	clusterauth "github.com/lfhy/compactfs/fs/cluster/auth"
	"github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/fs/meta"
)

func migrationSourceCaptureRequestFixture(service string) authority.MigrationSourceCaptureRequest {
	return authority.MigrationSourceCaptureRequest{Version: 1, AuthorityService: service, SourceFenceID: strings.Repeat("a", 32),
		Destination: authority.MigrationEngine{Engine: authority.EngineHashiCorpRaft, Version: 1}, CreatedAt: "2026-12-04T01:02:03Z", MaxImageBytes: 1 << 20}
}

func TestMigrationSourceCaptureCLIRequiresExplicitInputsAndReadsTOML(t *testing.T) {
	root := t.TempDir()
	for _, service := range []string{"meta", "auth"} {
		args := []string{"migration-fence", "capture-source", "--config=", "--cluster-config", "admin.json", "--service", service, "--server", "http://127.0.0.1:1", "--request-file", "source-request.json", "--evidence-file", "source-evidence.json"}
		var command Command
		if err := command.Init(args...); err != nil {
			t.Fatal(err)
		}
		if command.migrationFence == nil || command.migrationFence.action != "capture-source" || command.migrationFence.captureRequestFile != "source-request.json" || command.migrationFence.evidenceFile != "source-evidence.json" {
			t.Fatal("missing capture-source CLI fields")
		}
		for _, flag := range []string{"--request-file", "--evidence-file"} {
			altered := append([]string(nil), args...)
			for i, value := range altered {
				if value == flag {
					altered[i+1] = ""
				}
			}
			if err := new(Command).Init(altered...); err == nil {
				t.Fatalf("accepted missing %s", flag)
			}
		}
		for _, flag := range []string{"--image-file", "--fence-file", "--leader-evidence-file", "--migration-id"} {
			if err := new(Command).Init(append(append([]string(nil), args...), flag, "unrelated")...); err == nil {
				t.Fatalf("accepted unrelated %s", flag)
			}
		}
	}
	config := filepath.Join(root, "capture.toml")
	toml := "[migration_fence]\ncredentials = 'admin.json'\nserver = 'http://127.0.0.1:1'\nservice = 'auth'\ncapture_source_request_file = 'fixed-request.json'\ncapture_source_evidence_file = 'private-evidence.json'\n"
	if err := os.WriteFile(config, []byte(toml), 0600); err != nil {
		t.Fatal(err)
	}
	var command Command
	if err := command.Init("migration-fence", "capture-source", "--config", config); err != nil {
		t.Fatal(err)
	}
	c := command.migrationFence
	if c.service != "auth" || c.captureRequestFile != "fixed-request.json" || c.evidenceFile != "private-evidence.json" {
		t.Fatal("TOML lost explicit source capture inputs")
	}
	var override Command
	if err := override.Init("migration-fence", "capture-source", "--config", config, "--request-file", "cli-request.json"); err != nil {
		t.Fatal(err)
	}
	if override.migrationFence.captureRequestFile != "cli-request.json" {
		t.Fatal("CLI source request did not override TOML")
	}
}

func TestMigrationSourceCaptureRequestRejectsAmbiguityBeforeDial(t *testing.T) {
	root := t.TempDir()
	path := filepath.Join(root, "request.json")
	valid := migrationSourceCaptureRequestFixture("meta")
	raw, err := json.Marshal(valid)
	if err != nil {
		t.Fatal(err)
	}
	cases := map[string][]byte{
		"null": []byte("null"), "array": []byte("[]"), "unknown": bytes.Replace(raw, []byte(`"version":1`), []byte(`"version":1,"unexpected":true`), 1),
		"duplicate":        bytes.Replace(raw, []byte(`"version":1`), []byte(`"version":1,"version":1`), 1),
		"nested-duplicate": bytes.Replace(raw, []byte(`"engine_version":1`), []byte(`"engine_version":1,"engine_version":1`), 1),
		"trailing":         append(append([]byte(nil), raw...), []byte(" {}")...), "oversize": bytes.Repeat([]byte("x"), migrationFenceRequestMaxBytes+1),
		"inline-image": bytes.Replace(raw, []byte(`"version":1`), []byte(`"version":1,"source_image":"c2VjcmV0"`), 1),
	}
	for name, input := range cases {
		t.Run(name, func(t *testing.T) {
			if err := os.WriteFile(path, input, 0600); err != nil {
				t.Fatal(err)
			}
			c := migrationFenceCommand{action: "capture-source", service: "meta", config: filepath.Join(root, "must-not-open-admin.json"), captureRequestFile: path, evidenceFile: filepath.Join(root, "must-not-publish.json")}
			var output bytes.Buffer
			if err := c.run(t.Context(), &output); err == nil || errors.Is(err, os.ErrNotExist) {
				t.Fatalf("input not rejected before credentials or dial: %v", err)
			}
			if output.Len() != 0 {
				t.Fatal("invalid input emitted source evidence")
			}
		})
	}
	wrong := valid
	wrong.AuthorityService = "auth"
	input, _ := json.Marshal(wrong)
	if err := os.WriteFile(path, input, 0600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := readMigrationSourceCaptureRequest(t.Context(), path, "meta"); err == nil {
		t.Fatal("accepted wrong source service")
	}
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(root, "request-link.json")
	if err := os.Symlink(path, link); err != nil {
		t.Fatal(err)
	}
	if _, _, err := readMigrationSourceCaptureRequest(t.Context(), link, "meta"); err == nil {
		t.Fatal("accepted symlink request")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, _, err := readMigrationSourceCaptureRequest(ctx, filepath.Join(root, "missing.json"), "meta"); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled input: %v", err)
	}
}

func TestMigrationSourceCaptureExistingEvidenceRefusesBeforeCredentialsOrDial(t *testing.T) {
	root := t.TempDir()
	request := filepath.Join(root, "request.json")
	raw, err := authority.MarshalMigrationSourceCaptureRequest(migrationSourceCaptureRequestFixture("meta"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(request, raw, 0600); err != nil {
		t.Fatal(err)
	}
	evidence := filepath.Join(root, "evidence.json")
	original := []byte("operator-owned-original-evidence")
	if err := os.WriteFile(evidence, original, 0600); err != nil {
		t.Fatal(err)
	}
	c := migrationFenceCommand{action: "capture-source", service: "meta", config: filepath.Join(root, "must-not-open-admin.json"), server: "http://127.0.0.1:1", captureRequestFile: request, evidenceFile: evidence}
	var output bytes.Buffer
	if err := c.run(t.Context(), &output); err == nil || !strings.Contains(err.Error(), "already exists") {
		t.Fatalf("existing output not refused first: %v", err)
	}
	got, err := os.ReadFile(evidence)
	if err != nil || !bytes.Equal(got, original) || output.Len() != 0 {
		t.Fatal("refusal changed existing evidence or emitted stdout")
	}
}

// This creates a real Authority/native image for transport validation only.
// The opaque quiesce callback is explicitly a fixture, not a product owner
// drain proof, an installed migration fence or complete migration evidence.
func migrationSourceCaptureTransportFixture(t *testing.T, service string) (authority.MigrationSourceCaptureRequest, authority.MigrationSourceCapture) {
	t.Helper()
	root := t.TempDir()
	source := newPlacementPendingNode(t, root, filepath.Join(root, "namespace.db"), filepath.Join(root, "placement.db"), meta.EngineBolt, true)
	namespace, err := meta.OpenNamespace(source.ctx, source.namespace)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := namespace.Create(source.ctx, 1, "sensitive-source-image-test-marker", meta.KindFile, 0600, 1, 1); err != nil {
		t.Fatal(err)
	}
	request := migrationSourceCaptureRequestFixture(service)
	capture, err := source.authority.CaptureMigrationSource(source.ctx, request, func(_ context.Context, fn func() error) (json.RawMessage, error) {
		if err := fn(); err != nil {
			return nil, err
		}
		return json.RawMessage(`{"fixture":"opaque-local-quiesce-only"}`), nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return request, capture
}

func migrationSourceCaptureMockRPC(t *testing.T, service string, capture authority.MigrationSourceCapture) (string, string, *atomic.Int64) {
	t.Helper()
	const secret = "ssssssssssssssssssssssssssssssss"
	node := "meta"
	if service == "auth" {
		node = clusterauth.NodeID
	}
	raw, err := authority.MarshalMigrationSourceCapture(capture)
	if err != nil {
		t.Fatal(err)
	}
	calls := new(atomic.Int64)
	rpc, err := cluster.NewRPCServer(cluster.RPCServerConfig{ClusterID: capture.Live.ClusterID, NodeID: node,
		Keys: map[string]cluster.Identity{"admin-ak": {Principal: "source-operator", Roles: []string{"admin"}, SecretAccessKey: secret}}, MaxMessageBytes: 64 << 20,
		Handler: func(_ context.Context, p cluster.Principal, method string, input json.RawMessage) (any, error) {
			calls.Add(1)
			if p.ID != "source-operator" || method != authority.MethodMigrationCaptureSource {
				return nil, errors.New("wrong authenticated source capture method/principal")
			}
			if _, err := authority.DecodeMigrationSourceCaptureRequest(input); err != nil {
				return nil, err
			}
			return json.RawMessage(raw), nil
		}})
	if err != nil {
		t.Fatal(err)
	}
	httpServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		expected := "/v1/control"
		if service == "auth" {
			expected = clusterauth.ControlPath
		}
		if r.URL.Path != expected {
			http.Error(w, "wrong source control path", http.StatusNotFound)
			return
		}
		rpc.ServeHTTP(w, r)
	}))
	t.Cleanup(func() { httpServer.Close(); _ = rpc.Close(context.Background()) })
	cfg := cluster.Config{Version: cluster.ProtocolVersion, Role: "admin", ClusterID: capture.Live.ClusterID, Incarnation: "source-cli-admin", MetaNodeID: "meta", MetaServer: httpServer.URL, AccessKeyID: "admin-ak", SecretAccessKey: secret}
	config := filepath.Join(t.TempDir(), "admin.json")
	encoded, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(config, encoded, 0600); err != nil {
		t.Fatal(err)
	}
	return config, httpServer.URL, calls
}

func TestMigrationSourceCaptureAuthenticatedRPCPublishesPrivateEvidenceAndOnlySummary(t *testing.T) {
	for _, service := range []string{"meta", "auth"} {
		t.Run(service, func(t *testing.T) {
			request, capture := migrationSourceCaptureTransportFixture(t, service)
			config, endpoint, calls := migrationSourceCaptureMockRPC(t, service, capture)
			root := t.TempDir()
			requestPath, evidencePath := filepath.Join(root, "request.json"), filepath.Join(root, "evidence.json")
			raw, err := authority.MarshalMigrationSourceCaptureRequest(request)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(requestPath, raw, 0600); err != nil {
				t.Fatal(err)
			}
			c := migrationFenceCommand{action: "capture-source", service: service, config: config, server: endpoint, captureRequestFile: requestPath, evidenceFile: evidencePath}
			if service == "meta" {
				c.server = ""
			} else {
				c.server = ""
				c.gatewayOptions.Gateway = endpoint
			} // Preserve the existing service-specific fallback.
			var output bytes.Buffer
			if err := c.run(t.Context(), &output); err != nil {
				t.Fatal(err)
			}
			if calls.Load() != 1 {
				t.Fatalf("source RPC calls=%d", calls.Load())
			}
			evidence, err := os.ReadFile(evidencePath)
			if err != nil {
				t.Fatal(err)
			}
			got, err := authority.DecodeMigrationSourceCapture(evidence)
			if err != nil || got.SHA256 != capture.SHA256 || !bytes.Equal(got.SourceImage, capture.SourceImage) {
				t.Fatal("private evidence lost original image/capture digest")
			}
			info, err := os.Stat(evidencePath)
			if err != nil || info.Mode().Perm() != 0600 {
				t.Fatal("sensitive evidence permissions are not0600")
			}
			var summary migrationSourceCaptureSummary
			decoder := json.NewDecoder(bytes.NewReader(output.Bytes()))
			decoder.DisallowUnknownFields()
			if err := decoder.Decode(&summary); err != nil {
				t.Fatal(err)
			}
			if summary.AuthorityService != service || summary.SHA256 != capture.SHA256 || summary.SourceImageBytes != len(capture.SourceImage) {
				t.Fatal("stdout summary does not bind original capture")
			}
			if bytes.Contains(output.Bytes(), []byte(`"source_image":`)) || bytes.Contains(output.Bytes(), []byte(base64.StdEncoding.EncodeToString(capture.SourceImage))) {
				t.Fatal("stdout exposed sensitive source image")
			}
			if err := c.run(t.Context(), &output); err == nil || calls.Load() != 1 {
				t.Fatal("existing source evidence was recaptured or replaced")
			}
		})
	}
}

func TestMigrationSourceCaptureResponseMustMatchOriginalRequest(t *testing.T) {
	request, capture := migrationSourceCaptureTransportFixture(t, "meta")
	for _, field := range []string{"version", "service", "fence", "destination", "created-at", "membership-time", "limit", "image-sha", "image-bound"} {
		t.Run(field, func(t *testing.T) {
			changed := capture
			switch field {
			case "version":
				changed.Version++
			case "service":
				changed.AuthorityService = "auth"
			case "fence":
				changed.SourceFenceID = strings.Repeat("b", 32)
			case "destination":
				changed.Authority.Destination.Version++
			case "created-at":
				changed.Authority.CreatedAt = "2026-12-04T01:02:04Z"
			case "membership-time":
				changed.Membership.CreatedAt = "2026-12-04T01:02:04Z"
			case "limit":
				changed.MaxImageBytes--
			case "image-sha":
				changed.SourceImageSHA256 = strings.Repeat("c", 64)
			case "image-bound":
				changed.SourceImage = make([]byte, request.MaxImageBytes+1)
			}
			if err := validateMigrationSourceCaptureResponse(request, changed); err == nil {
				t.Fatalf("accepted drift in %s", field)
			}
		})
	}
	// A valid authenticated capture from a different fixed request must fail
	// before publication even though its independent codec/digest are valid.
	config, endpoint, calls := migrationSourceCaptureMockRPC(t, "meta", capture)
	root := t.TempDir()
	requestPath := filepath.Join(root, "request.json")
	evidencePath := filepath.Join(root, "evidence.json")
	request.SourceFenceID = strings.Repeat("b", 32)
	raw, err := authority.MarshalMigrationSourceCaptureRequest(request)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(requestPath, raw, 0600); err != nil {
		t.Fatal(err)
	}
	c := migrationFenceCommand{action: "capture-source", service: "meta", config: config, server: endpoint, captureRequestFile: requestPath, evidenceFile: evidencePath}
	var output bytes.Buffer
	if err := c.run(t.Context(), &output); err == nil || calls.Load() != 1 {
		t.Fatalf("authenticated request drift accepted: %v", err)
	}
	if output.Len() != 0 {
		t.Fatal("rejected response emitted a summary")
	}
	if _, err := os.Lstat(evidencePath); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("rejected response published sensitive evidence")
	}
}

func TestMigrationSourceCaptureEvidenceRetainsNoReplaceAndSyncFailures(t *testing.T) {
	root := t.TempDir()
	raw := []byte(`{"sensitive":"image-file-owned-by-operator"}`)
	path := filepath.Join(root, "capture.json")
	if err := writeMigrationSourceCaptureEvidence(t.Context(), path, raw); err != nil {
		t.Fatal(err)
	}
	if err := writeMigrationSourceCaptureEvidence(t.Context(), path, []byte("replacement")); err == nil {
		t.Fatal("replaced source capture")
	}
	got, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(got, raw) {
		t.Fatal("no-replace failure changed source capture")
	}
	failure := errors.New("injected source capture directory Sync failure")
	syncPath := filepath.Join(root, "sync-failure.json")
	if err := publishMigrationSourceCaptureEvidence(t.Context(), syncPath, raw, func(string) error { return failure }); !errors.Is(err, failure) {
		t.Fatalf("directory Sync failure hidden: %v", err)
	}
	got, err = os.ReadFile(syncPath)
	if err != nil || !bytes.Equal(got, raw) {
		t.Fatal("Sync failure removed already-published source capture")
	}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	canceledPath := filepath.Join(root, "canceled.json")
	if err := writeMigrationSourceCaptureEvidence(canceled, canceledPath, raw); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if _, err := os.Lstat(canceledPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("canceled publication created sensitive file")
	}
	after, cancelAfter := context.WithCancel(t.Context())
	defer cancelAfter()
	afterPath := filepath.Join(root, "after-publication.json")
	syncs := 0
	if err := publishMigrationSourceCaptureEvidence(after, afterPath, raw, func(string) error { syncs++; cancelAfter(); return nil }); !errors.Is(err, context.Canceled) || syncs != 1 {
		t.Fatalf("post-link cancellation skipped directory Sync: %v %d", err, syncs)
	}
	if _, err := os.Stat(afterPath); err != nil {
		t.Fatal("post-link cancellation removed source capture")
	}
	link := filepath.Join(root, "capture-link.json")
	if err := os.Symlink(path, link); err != nil {
		t.Fatal(err)
	}
	if err := writeMigrationSourceCaptureEvidence(t.Context(), link, raw); err == nil {
		t.Fatal("accepted symlink evidence")
	}
	for _, entry := range mustCaptureReadDir(t, root) {
		if strings.HasPrefix(entry.Name(), ".compactfs-source-capture-") {
			t.Fatal("source capture temporary file leaked")
		}
	}
}

// Output failure is after durable publication: it must never remove evidence
// or trigger a second capture. The writer intentionally accepts a short line.
type migrationSourceShortWriter struct{}

func (migrationSourceShortWriter) Write(p []byte) (int, error) { return len(p) - 1, nil }
func TestMigrationSourceCaptureSummaryFailureRetainsEvidence(t *testing.T) {
	request, capture := migrationSourceCaptureTransportFixture(t, "meta")
	config, endpoint, calls := migrationSourceCaptureMockRPC(t, "meta", capture)
	root := t.TempDir()
	requestPath := filepath.Join(root, "request.json")
	evidencePath := filepath.Join(root, "evidence.json")
	raw, err := authority.MarshalMigrationSourceCaptureRequest(request)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(requestPath, raw, 0600); err != nil {
		t.Fatal(err)
	}
	c := migrationFenceCommand{action: "capture-source", service: "meta", config: config, server: endpoint, captureRequestFile: requestPath, evidenceFile: evidencePath}
	if err := c.run(t.Context(), migrationSourceShortWriter{}); !errors.Is(err, io.ErrShortWrite) {
		t.Fatal(err)
	}
	if calls.Load() != 1 {
		t.Fatal("stdout failure retried source capture")
	}
	if _, err := os.Stat(evidencePath); err != nil {
		t.Fatal("stdout failure removed sensitive evidence")
	}
}
