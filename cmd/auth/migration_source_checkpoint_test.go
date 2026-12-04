package auth

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	clusterauth "github.com/lfhy/compactfs/fs/cluster/auth"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/utils/raft"
)

func TestAuthMigrationSourceCheckpointInitAndTOML(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	root := t.TempDir()
	toml := filepath.Join(root, "cli.toml")
	body := "[auth.migration_source]\ncredentials='auth.json'\ncapture_file='source.json'\nout='checkpoint.db'\ntimeout='17s'\n"
	if err := os.WriteFile(toml, []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
	command := &Command{}
	if err := command.Init("migration-source", "checkpoint", "-c", toml); err != nil {
		t.Fatal(err)
	}
	c := command.migrationSource
	if c == nil || c.action != "checkpoint" || c.config != "auth.json" || c.captureFile != "source.json" || c.out != "checkpoint.db" || c.timeout != 17*time.Second {
		t.Fatalf("wrong command/TOML binding: %#v", c)
	}
	command = &Command{}
	if err := command.Init("migration-source", "checkpoint", "-c", toml, "--cluster-config", "override-auth.json", "--timeout", "3s"); err != nil {
		t.Fatal(err)
	}
	if command.migrationSource.config != "override-auth.json" || command.migrationSource.timeout != 3*time.Second {
		t.Fatal("CLI did not override TOML")
	}
	for _, args := range [][]string{
		nil, {"unknown"}, {"checkpoint"},
		{"checkpoint", "--cluster-config", "a", "--capture-file", "b"},
		{"checkpoint", "--cluster-config", "a", "--capture-file", "b", "--out", "c", "--timeout", "0s"},
		{"checkpoint", "--cluster-config", "a", "--capture-file", "b", "--out", "c", "--timeout", "-1s"},
		{"checkpoint", "--cluster-config", "a", "--capture-file", "b", "--out", "c", "extra"},
		{"checkpoint", "--cluster-config", "a", "--capture-file", "b", "--out", "c", "--server", "http://127.0.0.1:1"},
	} {
		if err := (&authMigrationSourceCommand{}).Init(args...); err == nil {
			t.Fatalf("accepted bad arguments: %#v", args)
		}
	}
}

func TestAuthMigrationSourceCheckpointOutputRefusalPrecedesCredentialRead(t *testing.T) {
	root := t.TempDir()
	existing := filepath.Join(root, "existing.db")
	saved := []byte("user-owned-do-not-overwrite")
	if err := os.WriteFile(existing, saved, 0600); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(root, "leaf-link")
	if err := os.Symlink(existing, link); err != nil {
		t.Fatal(err)
	}
	directory := filepath.Join(root, "directory")
	if err := os.Mkdir(directory, 0700); err != nil {
		t.Fatal(err)
	}
	parentLink := filepath.Join(root, "parent-link")
	if err := os.Symlink(directory, parentLink); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{existing, link, directory, filepath.Join(root, "missing", "new.db"), filepath.Join(parentLink, "new.db")} {
		c := &authMigrationSourceCommand{action: "checkpoint", config: filepath.Join(root, "missing-config"), captureFile: filepath.Join(root, "missing-capture"), out: path, timeout: time.Second}
		var stdout bytes.Buffer
		err := c.run(context.Background(), &stdout)
		if err == nil || !strings.Contains(err.Error(), "checkpoint") || strings.Contains(err.Error(), "identity") || stdout.Len() != 0 {
			t.Fatalf("output refusal did not precede config/capture reads: err=%v stdout=%q", err, stdout.String())
		}
	}
	raw, err := os.ReadFile(existing)
	if err != nil || !bytes.Equal(raw, saved) {
		t.Fatal("existing output changed")
	}
	if _, err := os.Lstat(filepath.Join(directory, "new.db")); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("symlinked parent was followed")
	}
}

type authSourceCheckpointCLIFixture struct {
	identity                cluster.Config
	configPath, capturePath string
	capture                 cm.MigrationSourceCapture
	raw                     []byte
	expected                clusterauth.CheckpointInfo
}

// This owns a real single-voter weighted/native source, invokes the production
// Auth capture adapter directly, then CLOSES both owners before returning.
// It exercises offline CLI composition, not HMAC/TCP/three-process rollout.
func newAuthSourceCheckpointCLIFixture(t *testing.T) authSourceCheckpointCLIFixture {
	t.Helper()
	root := t.TempDir()
	identity := cluster.Config{
		Version: cluster.ProtocolVersion, Role: "auth", ClusterID: "source-checkpoint-cli", NodeID: clusterauth.NodeID,
		MultiUser: true, Namespaces: map[string]string{"": ""}, MetaNodeID: "meta", MetaServer: "http://127.0.0.1:1",
		AuthEpoch: 3, Incarnation: "source-checkpoint-cli-signing-generation",
		Identities: map[string]cluster.Identity{
			"admin-ak": {Principal: "operator", Roles: []string{"admin"}, SecretAccessKey: strings.Repeat("a", 32)},
			"meta-ak":  {Principal: "meta", Roles: []string{"meta"}, SecretAccessKey: strings.Repeat("m", 32)},
		},
		NodeKeys: map[string]cluster.NodeKeys{"data-1": {TokenKey: strings.Repeat("t", 32), SecretKey: strings.Repeat("s", 32), ReceiptKey: strings.Repeat("r", 32)}},
	}
	directory := filepath.Join(root, "authority")
	a, err := cm.Open(cm.Config{Directory: directory, ClusterID: identity.ClusterID, NodeID: "source", PeerNodeID: "raft:source", Incarnation: "different-authority-consensus-generation", Epoch: 19, Role: cm.Follower, Engine: cm.EngineWeightedRaft, EngineVersion: cm.EngineVersionV1, Weighted: true, ReplicationTimeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	native, err := clusterauth.NewServer(clusterauth.Config{Identity: identity, StatePath: filepath.Join(root, "auth.db"), Gate: a.Check})
	if err != nil {
		_ = a.Close()
		t.Fatal(err)
	}
	closed := false
	t.Cleanup(func() {
		if !closed {
			if err := a.Close(); err != nil {
				t.Error(err)
			}
			if err := native.Close(context.Background()); err != nil {
				t.Error(err)
			}
		}
	})
	if err := registerAuthAuthority(a, native); err != nil {
		t.Fatal(err)
	}
	rc := raft.Config{Directory: filepath.Join(directory, "raft"), ClusterID: identity.ClusterID, NodeID: "source", Members: []raft.Member{{ID: "source", Weight: 1, Priority: 100}}, ElectionTimeout: 100 * time.Millisecond, HeartbeatInterval: 20 * time.Millisecond, RPCTimeout: 100 * time.Millisecond}
	if err := raft.Initialize(rc); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := a.StartWeightedRaft(ctx, rc, func(ctx context.Context, _ cm.Status) error {
		seed, err := native.ReplicationSeed(ctx)
		if err != nil {
			return err
		}
		return a.Bootstrap(ctx, "auth", seed)
	}); err != nil {
		t.Fatal(err)
	}
	for !a.Status().Active {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(5 * time.Millisecond):
		}
	}
	if _, err := native.CreateNamespace(ctx, clusterauth.NamespacePolicy{Name: "cli-native-catalog", QuotaBytes: 8192}); err != nil {
		t.Fatal(err)
	}
	request := cm.MigrationSourceCaptureRequest{Version: cm.MigrationSourceCaptureVersion, AuthorityService: "auth", SourceFenceID: strings.Repeat("b", 32), Destination: cm.MigrationEngine{Engine: cm.EngineHashiCorpRaft, Version: cm.EngineVersionV1}, CreatedAt: "2026-12-04T01:02:03Z", MaxImageBytes: 1 << 20}
	requestRaw, err := cm.MarshalMigrationSourceCaptureRequest(request)
	if err != nil {
		t.Fatal(err)
	}
	value, err := authMigrationAdmin(a, func() *clusterauth.Server { return native })(ctx, cluster.Principal{ID: "operator", Roles: []string{"admin"}}, cm.MethodMigrationCaptureSource, requestRaw)
	if err != nil {
		t.Fatal(err)
	}
	capture, ok := value.(cm.MigrationSourceCapture)
	if !ok {
		t.Fatal("production adapter returned wrong capture type")
	}
	if capture.Authority.Source.Epoch == identity.AuthEpoch || capture.Authority.Source.Incarnation == identity.Incarnation {
		t.Fatal("fixture masked distinct Authority consensus and Auth signing generations")
	}
	raw, err := cm.MarshalMigrationSourceCapture(capture)
	if err != nil {
		t.Fatal(err)
	}
	digest, err := native.ReplicationDigest(ctx)
	if err != nil {
		t.Fatal(err)
	}
	sequence, err := native.AppliedSequence(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if sequence < 2 || sequence != capture.Live.DomainApplied["auth"] {
		t.Fatalf("fixture did not capture actual post-bootstrap native catalog: seq=%d", sequence)
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	if err := native.Close(ctx); err != nil {
		t.Fatal(err)
	}
	closed = true
	configRaw, err := json.Marshal(identity)
	if err != nil {
		t.Fatal(err)
	}
	configPath, capturePath := filepath.Join(root, "auth.json"), filepath.Join(root, "source.json")
	if err := os.WriteFile(configPath, configRaw, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(capturePath, raw, 0600); err != nil {
		t.Fatal(err)
	}
	return authSourceCheckpointCLIFixture{identity: identity, configPath: configPath, capturePath: capturePath, capture: capture, raw: raw, expected: clusterauth.CheckpointInfo{Sequence: sequence, Digest: digest}}
}

func (f authSourceCheckpointCLIFixture) command(out string) *authMigrationSourceCommand {
	return &authMigrationSourceCommand{action: "checkpoint", config: f.configPath, captureFile: f.capturePath, out: out, timeout: 5 * time.Second}
}

func assertAuthSourceCLISecretFree(t *testing.T, value string, identity cluster.Config) {
	t.Helper()
	for _, v := range identity.Identities {
		if strings.Contains(value, v.SecretAccessKey) {
			t.Fatal("output leaked identity credential")
		}
	}
	for _, v := range identity.NodeKeys {
		for _, secret := range []string{v.TokenKey, v.SecretKey, v.ReceiptKey} {
			if strings.Contains(value, secret) {
				t.Fatal("output leaked node key")
			}
		}
	}
	for _, key := range []string{"source_image\"", "quiesce_evidence", "secret_access_key", "identities", "node_keys"} {
		if strings.Contains(value, key) {
			t.Fatalf("output exposed secret-bearing evidence field %q", key)
		}
	}
}

func assertAuthSourceCLIOutputCheckpoint(t *testing.T, path string, f authSourceCheckpointCLIFixture) {
	t.Helper()
	st, err := os.Lstat(path)
	if err != nil {
		t.Fatal(err)
	}
	if !st.Mode().IsRegular() || st.Mode().Perm() != 0600 {
		t.Fatalf("not a regular mode-0600 checkpoint: %s", st.Mode())
	}
	actual, err := clusterauth.InspectCheckpoint(context.Background(), path, f.identity)
	if err != nil || actual != f.expected {
		t.Fatalf("independent exact-generation readback differs: got=%+v want=%+v err=%v", actual, f.expected, err)
	}
}

func TestAuthMigrationSourceCheckpointOfflineExactNativeAndSummary(t *testing.T) {
	f := newAuthSourceCheckpointCLIFixture(t)
	out := filepath.Join(t.TempDir(), "checkpoint.db")
	c := f.command(out)
	var stdout bytes.Buffer
	if err := c.run(context.Background(), &stdout); err != nil {
		t.Fatal(err)
	}
	assertAuthSourceCLIOutputCheckpoint(t, out, f)
	assertAuthSourceCLISecretFree(t, stdout.String(), f.identity)
	var summary map[string]json.RawMessage
	if err := json.Unmarshal(stdout.Bytes(), &summary); err != nil {
		t.Fatal(err)
	}
	keys := map[string]bool{}
	for key := range summary {
		keys[key] = true
	}
	if !reflect.DeepEqual(keys, map[string]bool{"version": true, "capture_sha256": true, "source_image_sha256": true, "native_applied": true, "source_cut": true}) {
		t.Fatalf("unexpected summary keys: %#v", keys)
	}
	var typed authMigrationSourceCheckpointSummary
	if err := json.Unmarshal(stdout.Bytes(), &typed); err != nil {
		t.Fatal(err)
	}
	if typed.Version != 1 || typed.CaptureSHA256 != f.capture.SHA256 || typed.SourceImageSHA256 != f.capture.SourceImageSHA256 || typed.NativeApplied != f.expected.Sequence || typed.SourceCut != f.capture.Authority.Source {
		t.Fatal("summary lost original captured identity/cut")
	}
	before, err := os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	stdout.Reset()
	if err := c.run(context.Background(), &stdout); err == nil || stdout.Len() != 0 {
		t.Fatal("second invocation overwrote a checkpoint or emitted success")
	}
	after, err := os.ReadFile(out)
	if err != nil || sha256.Sum256(after) != sha256.Sum256(before) {
		t.Fatal("no-overwrite refusal changed existing checkpoint")
	}
}

type authSourceCLIWriterFunc func([]byte) (int, error)

func (f authSourceCLIWriterFunc) Write(p []byte) (int, error) { return f(p) }

func TestAuthMigrationSourceCheckpointLateOutputFailureAndCancelRetainDB(t *testing.T) {
	f := newAuthSourceCheckpointCLIFixture(t)
	sentinel := errors.New("owned stdout failure")
	for _, mode := range []string{"error", "short", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			out := filepath.Join(t.TempDir(), "checkpoint.db")
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			writer := authSourceCLIWriterFunc(func(p []byte) (int, error) {
				assertAuthSourceCLIOutputCheckpoint(t, out, f)
				assertAuthSourceCLISecretFree(t, string(p), f.identity)
				switch mode {
				case "error":
					return 0, sentinel
				case "short":
					return len(p) - 1, nil
				default:
					cancel()
					return len(p), nil
				}
			})
			err := f.command(out).run(ctx, writer)
			expected := sentinel
			if mode == "short" {
				expected = io.ErrShortWrite
			}
			if mode == "cancel" {
				expected = context.Canceled
			}
			if !errors.Is(err, expected) {
				t.Fatalf("wrong late output/cancel error: got=%v want=%v", err, expected)
			}
			assertAuthSourceCLIOutputCheckpoint(t, out, f)
		})
	}
}

func TestAuthMigrationSourceCheckpointBadInputsAndCancellation(t *testing.T) {
	f := newAuthSourceCheckpointCLIFixture(t)
	for _, mode := range []string{"pre-canceled", "pre-deadline", "command-timeout", "capture-unknown", "capture-trailing", "capture-noncanonical", "capture-empty", "capture-service", "capture-bound", "config-secret-unknown", "config-cluster", "config-epoch", "config-incarnation", "config-role", "config-node"} {
		t.Run(mode, func(t *testing.T) {
			root := t.TempDir()
			out := filepath.Join(root, "checkpoint.db")
			c := f.command(out)
			ctx := context.Background()
			var cancel context.CancelFunc
			switch mode {
			case "pre-canceled":
				ctx, cancel = context.WithCancel(ctx)
				defer cancel()
				cancel()
			case "pre-deadline":
				ctx, cancel = context.WithDeadline(ctx, time.Now().Add(-time.Second))
				defer cancel()
			case "command-timeout":
				c.timeout = time.Nanosecond
			case "capture-unknown", "capture-trailing", "capture-noncanonical", "capture-empty", "capture-service":
				raw := append([]byte(nil), f.raw...)
				switch mode {
				case "capture-unknown":
					raw = append([]byte(`{"PRIVATE_UNKNOWN_SECRET_`+strings.Repeat("z", 32)+`":null,`), raw[1:]...)
				case "capture-trailing":
					raw = append(raw, []byte(`{}`)...)
				case "capture-noncanonical":
					raw = append(raw, '\n')
				case "capture-empty":
					raw = nil
				case "capture-service":
					// Explicit integrity-only fixture: recompute the public self SHA
					// after relabeling, so Auth refusal is not merely a hash error.
					foreign := f.capture
					foreign.AuthorityService = "meta"
					foreign.SHA256 = ""
					unsigned, err := json.Marshal(foreign)
					if err != nil {
						t.Fatal(err)
					}
					foreign.SHA256 = cm.AuthoritySnapshotImageSHA256(unsigned)
					raw, err = cm.MarshalMigrationSourceCapture(foreign)
					if err != nil {
						t.Fatal(err)
					}
				}
				c.captureFile = filepath.Join(root, "bad-source.json")
				if err := os.WriteFile(c.captureFile, raw, 0600); err != nil {
					t.Fatal(err)
				}
			case "capture-bound":
				c.captureFile = filepath.Join(root, "oversize-source.json")
				file, err := os.Create(c.captureFile)
				if err != nil {
					t.Fatal(err)
				}
				if err := file.Truncate(cm.SourceCaptureMaxJSONBytes + 1); err != nil {
					_ = file.Close()
					t.Fatal(err)
				}
				if err := file.Close(); err != nil {
					t.Fatal(err)
				}
			default:
				identity := f.identity
				switch mode {
				case "config-cluster":
					identity.ClusterID = "another-cluster"
				case "config-epoch":
					identity.AuthEpoch++
				case "config-incarnation":
					identity.Incarnation += "-another"
				case "config-role":
					identity.Role = "meta"
					identity.NodeID = identity.MetaNodeID
				case "config-node":
					identity.NodeID = "other-auth"
				}
				raw, err := json.Marshal(identity)
				if err != nil {
					t.Fatal(err)
				}
				if mode == "config-secret-unknown" {
					raw = append([]byte(`{"PRIVATE_UNKNOWN_SECRET_`+strings.Repeat("z", 32)+`":null,`), raw[1:]...)
				}
				c.config = filepath.Join(root, "bad-auth.json")
				if err := os.WriteFile(c.config, raw, 0600); err != nil {
					t.Fatal(err)
				}
			}
			var stdout bytes.Buffer
			err := c.run(ctx, &stdout)
			if err == nil || stdout.Len() != 0 {
				t.Fatalf("bad input emitted success: mode=%s err=%v", mode, err)
			}
			if strings.HasPrefix(mode, "pre-") || mode == "command-timeout" {
				if !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("lost cancellation/deadline: %v", err)
				}
			}
			assertAuthSourceCLISecretFree(t, err.Error(), f.identity)
			if strings.Contains(err.Error(), strings.Repeat("z", 32)) {
				t.Fatal("input parser leaked secret-bearing unknown JSON key")
			}
			if _, err := os.Lstat(out); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("refusal published checkpoint: %v", err)
			}
		})
	}
}

func TestAuthMigrationSourceCheckpointReaderRejectsSymlinksAndNonregular(t *testing.T) {
	root := t.TempDir()
	regular := filepath.Join(root, "regular")
	if err := os.WriteFile(regular, []byte("bounded"), 0600); err != nil {
		t.Fatal(err)
	}
	got, err := readAuthMigrationSourceRegular(context.Background(), regular, 7)
	if err != nil || string(got) != "bounded" {
		t.Fatalf("valid stable fd rejected: %q %v", got, err)
	}
	if _, err := readAuthMigrationSourceRegular(context.Background(), regular, 6); err == nil {
		t.Fatal("reader ignored size bound")
	}
	leaf := filepath.Join(root, "link")
	if err := os.Symlink(regular, leaf); err != nil {
		t.Fatal(err)
	}
	parent := filepath.Join(root, "parent")
	if err := os.Symlink(root, parent); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{leaf, filepath.Join(parent, "regular"), root} {
		if _, err := readAuthMigrationSourceRegular(context.Background(), path, 32); err == nil {
			t.Fatalf("accepted symlink/nonregular input: %q", path)
		}
	}
}
