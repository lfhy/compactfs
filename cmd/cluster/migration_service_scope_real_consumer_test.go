package clusterruntime

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// The two prior opt-in producer tests create actual native/adaptor evidence.
// This consumer passes their original bytes to the production controller gate;
// it never edits Source, fills synthetic service proofs or claims a full
// Meta/Auth/native lifecycle. No native drain proof is supplied in this test.
func TestMigrationAuthorityServiceRealEvidenceConsumer(t *testing.T) {
	root := migrationServiceScopeEvidenceRoot(t, false)
	migrationServiceScopeLogELF(t)
	paths := []string{filepath.Join(root, "meta-evidence.json"), filepath.Join(root, "auth-evidence.json")}
	records := make([]MigrationFenceEvidence, 2)
	original := make([][]byte, 2)
	for i, path := range paths {
		raw, err := readMigrationEvidenceFile(path)
		if err != nil {
			t.Fatal(err)
		}
		original[i] = raw
		if err := json.Unmarshal(raw, &records[i]); err != nil {
			t.Fatal(err)
		}
		t.Logf("unchanged %s SHA256=%x", path, sha256.Sum256(raw))
	}
	meta, auth := records[0], records[1]
	if meta.Kind != migrationEvidenceKindMeta || auth.Kind != migrationEvidenceKindAuth || meta.Response.StableCut == auth.Response.StableCut || meta.Response.StableCut.NodeID == auth.Response.StableCut.NodeID {
		t.Fatal("producer artifacts do not identify independent Meta/Auth services")
	}
	state := migrationRolloutState{FormatVersion: migrationRolloutVersion, MigrationID: meta.MigrationID, AuthorityMigrationID: meta.AuthorityMigrationID, NativeMigrationID: meta.NativeMigrationID, Destination: meta.Destination, Phase: migrationRolloutPhaseFence}
	for i, scope := range []string{"meta", "auth"} {
		t.Run(scope, func(t *testing.T) {
			kind := migrationEvidenceKindMeta
			if scope == "auth" {
				kind = migrationEvidenceKindAuth
			}
			if err := validateMigrationAdminEvidence(original[i], state, records[i].Response.StableCut, kind); err != nil {
				t.Fatalf("original own-cut %s producer response: %v", scope, err)
			}
			scoped := state
			scoped.FormatVersion = migrationRolloutScopedVersion
			scoped.AuthorityService = scope
			cfg := MigrationRolloutConfig{AuthorityService: scope}
			if scope == "meta" {
				cfg.MetaQuiesceEvidencePath = paths[0]
			} else {
				cfg.AuthQuiesceEvidencePath = paths[1]
			}
			rollout := &MigrationRollout{cfg: cfg}
			if err := rollout.validateFenceEvidence(scoped, records[i].Response.StableCut); err != nil {
				t.Fatalf("selected original %s evidence: %v", scope, err)
			}
			if err := rollout.validateFenceEvidence(scoped, records[1-i].Response.StableCut); !errors.Is(err, ErrMigrationRolloutProof) {
				t.Fatalf("cross-service cut was accepted: %v", err)
			}
			legacy := &MigrationRollout{cfg: MigrationRolloutConfig{MetaQuiesceEvidencePath: paths[0], AuthQuiesceEvidencePath: paths[1]}}
			if err := legacy.validateFenceEvidence(state, records[i].Response.StableCut); !errors.Is(err, ErrMigrationRolloutProof) {
				t.Fatalf("legacy single source accepted independent real service cuts: %v", err)
			}
		})
	}
	for i, path := range paths {
		raw, err := readMigrationEvidenceFile(path)
		if err != nil || string(raw) != string(original[i]) {
			t.Fatalf("consumer altered %s: %v", path, err)
		}
	}
}

// migrationServiceScopeEvidenceRoot accepts only an explicit, private and
// symlink-free isolated directory on the two authorized test disks. The marker
// is evidence ownership, not a serving/durability token. Each test owns only its
// own TempDir and new no-replace evidence files beneath this directory.
func migrationServiceScopeEvidenceRoot(t *testing.T, create bool) string {
	t.Helper()
	root := os.Getenv("COMPACTFS_MIGRATION_SCOPE_EVIDENCE_ROOT")
	if root == "" {
		t.Skip("set COMPACTFS_MIGRATION_SCOPE_EVIDENCE_ROOT to an owned 0700 disk2/disk4 directory; run Meta, Auth, then consumer")
	}
	if !filepath.IsAbs(root) || filepath.Clean(root) != root {
		t.Fatal("scope evidence root must be a canonical absolute path")
	}
	allowed := false
	for _, base := range []string{"/srv/compactfs-xfs/disk2", "/srv/compactfs-xfs/disk4"} {
		if strings.HasPrefix(root, base+string(filepath.Separator)) {
			allowed = true
		}
	}
	if !allowed {
		t.Fatal("scope evidence root must be an isolated directory under disk2 or disk4")
	}
	info, err := os.Lstat(root)
	if err != nil || !info.IsDir() || info.Mode().Perm() != 0700 {
		t.Fatalf("scope evidence root must be an existing private 0700 directory: %v", err)
	}
	resolved, err := filepath.EvalSymlinks(root)
	if err != nil || resolved != root {
		t.Fatalf("scope evidence root contains a symlink: %v", err)
	}
	marker := filepath.Join(root, "compactfs-migration-scope-evidence-owned-v1")
	const ownership = "compactfs-migration-scope-evidence-v1\n"
	if create {
		f, err := os.OpenFile(marker, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		if err == nil {
			if _, err := f.WriteString(ownership); err != nil {
				_ = f.Close()
				t.Fatal(err)
			}
			if err := f.Close(); err != nil {
				t.Fatal(err)
			}
		} else if !os.IsExist(err) {
			t.Fatal(err)
		}
	}
	info, err = os.Lstat(marker)
	if err != nil || !info.Mode().IsRegular() {
		t.Fatalf("scope evidence root has no regular ownership marker: %v", err)
	}
	raw, err := os.ReadFile(marker)
	if err != nil || string(raw) != ownership {
		t.Fatalf("scope evidence ownership marker differs: %v", err)
	}
	t.Setenv("TMPDIR", root)
	return root
}

func migrationServiceScopeLogELF(t *testing.T) {
	t.Helper()
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(executable)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("test producer/consumer ELF SHA256=%x", sha256.Sum256(raw))
}
