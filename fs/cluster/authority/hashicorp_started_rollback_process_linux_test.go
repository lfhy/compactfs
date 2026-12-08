//go:build linux

package authority

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/utils/hashicorpraft"
)

// TestRollbackAuthorityMigrationRejectsStartedThreeMemberSeededTarget starts a
// real three-process HashiCorp Authority cluster from three seeded migration
// roots, commits a post-cut entry through the elected leader, stops every
// member cleanly, and then runs the legacy per-directory offline rollback
// against each member.
//
// The negative case is multi-member: once any member of a prepared target has
// started and committed past the source cut, no member may be quarantined by
// the legacy rollback. A split result (one member rolled back, others refused)
// would resurrect a weighted member for a cluster that already served
// HashiCorp writes.
func TestRollbackAuthorityMigrationRejectsStartedThreeMemberSeededTarget(t *testing.T) {
	if os.Getenv(authorityHCHelperEnv) == "1" {
		t.Skip("helper process")
	}
	root := t.TempDir()
	manifest, imagePayload := seedProcessMigrationImage(t)
	imageDirectory := filepath.Join(root, "image")
	if err := os.Mkdir(imageDirectory, 0o700); err != nil {
		t.Fatal(err)
	}
	artifact, err := PublishAuthoritySnapshotImageArtifact(imageDirectory, manifest, imagePayload, time.Date(2026, 12, 8, 20, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	sourceDirectory := filepath.Join(root, "source")
	sourceFenceID := seedDurableMigrationFence(t, sourceDirectory, manifest)
	sourceMembershipPath := seedWeightedSourceMembershipEvidence(t, sourceDirectory, manifest, sourceFenceID)
	membership, err := LoadWeightedSourceMembershipEvidence(sourceMembershipPath, manifest)
	if err != nil {
		t.Fatal(err)
	}
	image, err := DecodeAuthoritySnapshotImage(imagePayload)
	if err != nil {
		t.Fatal(err)
	}
	seedHashiCorpRootSetSource(t, sourceDirectory, manifest, image)

	ids := []string{"authority-1", "authority-2", "authority-3"}
	tlsFixture := buildAuthorityHCTestTLS(t, root, ids)
	listeners := []*net.TCPListener{reserveAuthorityHCListener(t), reserveAuthorityHCListener(t), reserveAuthorityHCListener(t)}
	addresses := make([]string, len(listeners))
	for i, listener := range listeners {
		addresses[i] = listener.Addr().String()
	}
	targetMembers := make([]HashiCorpTargetMember, len(ids))
	runtimeMembers := make([]hashicorpraft.Member, len(ids))
	for i, id := range ids {
		targetMembers[i] = HashiCorpTargetMember{
			NodeID: id, Address: addresses[i], PeerNodeID: "raft:" + id,
			Incarnation: manifest.Source.Incarnation, Epoch: manifest.Source.Epoch,
			CertificateFingerprint: tlsFixture.pins[id],
		}
		runtimeMembers[i] = hashicorpraft.Member{ID: id, Address: addresses[i]}
	}
	target, err := NewHashiCorpTargetManifest(manifest, manifest.Source.ClusterID, "authority-started-rollback-group", 4, manifest.Source.Epoch, targetMembers, time.Date(2026, 12, 8, 20, 0, 1, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	nativeDomains := make([]AuthorityConversionDomain, 0, len(image.DomainApplied))
	domainNames := make([]string, 0, len(image.DomainApplied))
	for domain := range image.DomainApplied {
		domainNames = append(domainNames, domain)
	}
	sort.Strings(domainNames)
	for _, domain := range domainNames {
		nativeDomains = append(nativeDomains, AuthorityConversionDomain{Domain: domain, Applied: image.DomainApplied[domain], Bytes: 1, Mode: 0o600, SHA256: strings.Repeat("a", 64)})
	}
	fence := MigrationFence{
		Format: migrationFenceFormat, FormatVersion: migrationFenceVersion,
		MigrationID: sourceFenceID, AuthorityMigrationID: manifest.MigrationID, NativeMigrationID: strings.Repeat("b", 32),
		Destination: manifest.Destination, Source: manifest.Source,
	}
	receipt, err := NewAuthorityConversionReceipt(manifest, fence, membership, artifact, image, strings.Repeat("c", 64), nativeDomains, target, time.Date(2026, 12, 8, 20, 0, 2, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	receiptPath := filepath.Join(root, "conversion-receipt.json")
	if err := PublishAuthorityConversionReceipt(receiptPath, receipt); err != nil {
		t.Fatal(err)
	}

	memberDirectories := make(map[string]string, len(ids))
	memberRoots := make(map[string]string, len(ids))
	specs := make([]authorityHCProcessSpec, len(ids))
	for i, id := range ids {
		directory := filepath.Join(root, id)
		memberRoots[id] = directory
		memberDirectories[id] = filepath.Join(directory, hashicorpStateDirName)
		specs[i] = authorityHCProcessSpec{
			Directory: directory, ClusterID: manifest.Source.ClusterID, NodeID: id,
			PeerNodeID: "raft:" + id, Incarnation: manifest.Source.Incarnation, Epoch: manifest.Source.Epoch,
			GroupID: target.GroupID, Generation: target.Generation,
			Bind: addresses[i], Advertise: addresses[i], Members: runtimeMembers,
			CertFile: filepath.Join(root, id+".crt"), KeyFile: filepath.Join(root, id+".key"),
			CAFile: tlsFixture.caFile, Peers: tlsFixture.pins, listener: listeners[i],
		}
	}
	if err := PrepareHashiCorpAuthorityRootSet(sourceDirectory, target, memberRoots, filepath.Join(root, "root-set-quarantine")); err != nil {
		t.Fatal(err)
	}
	if err := ValidateHashiCorpAuthorityRootSet(target, manifest, memberRoots); err != nil {
		t.Fatal(err)
	}
	if _, err := PrepareHashiCorpAuthoritySeed(HashiCorpAuthoritySeedSpec{
		Authority: manifest, Target: target, SourceDirectory: sourceDirectory, SourceFenceID: sourceFenceID,
		SourceMembershipPath:  sourceMembershipPath,
		ConversionReceiptPath: receiptPath,
		ImageDir:              imageDirectory, Destinations: memberDirectories,
		Quarantine: filepath.Join(root, "quarantine"), Inventory: filepath.Join(root, "seed-inventory.json"),
	}); err != nil {
		t.Fatal(err)
	}

	// Baseline: the same offline rollback accepts a prepared destination that
	// has never been started. The refusal below is therefore the started target
	// whose journal advanced past the cut, not a structural property of these
	// roots.
	baselineDestination := filepath.Join(root, "prepared-baseline", "authority")
	if _, err := ExecuteAuthorityMigration(sourceDirectory, baselineDestination, EngineHashiCorpRaft); err != nil {
		t.Fatalf("prepare baseline destination: %v", err)
	}
	if _, err := RollbackAuthorityMigration(baselineDestination, filepath.Join(root, "prepared-baseline-quarantine")); err != nil {
		t.Fatalf("prepared destination without a started target was refused: %v", err)
	}

	processes := make(map[string]*authorityHCProcess, len(specs))
	for _, spec := range specs {
		processes[spec.NodeID] = startAuthorityHCProcess(t, spec)
	}
	leader := waitAuthorityHCLeader(t, processes, 40*time.Second)
	if head := waitAuthorityHCConverged(t, processes, manifest.Source.Applied, 40*time.Second); head == "" {
		t.Fatal("seeded cluster did not converge the imported cut")
	}
	commit := mustAuthorityHCCall(t, leader, authorityHCRequest{
		ID: 700, Op: "transact", Domain: "namespace",
		Payload: `{"key":"namespace:post-cut-rollback","value":"served"}`,
	})
	if commit.Error != "" || commit.Result == nil || commit.Result.Sequence != manifest.Source.Applied+1 {
		t.Fatalf("post-cut commit: %+v source=%+v", commit, manifest.Source)
	}
	waitAuthorityHCConverged(t, processes, commit.Result.Sequence, 40*time.Second)
	for id, process := range processes {
		status := mustAuthorityHCStatus(t, process)
		if status.Domains["namespace"] != commit.Result.Sequence {
			t.Fatalf("%s did not apply the post-cut entry: %+v", id, status.Domains)
		}
	}

	// Clean operator stop: closing stdin lets the helper return and close its
	// Authority, so the durable state is exactly what a stopped started target
	// leaves behind rather than a SIGKILL window.
	for _, id := range ids {
		shutdownAuthorityHCProcess(t, processes[id])
	}
	for i, id := range ids {
		statePath := filepath.Join(memberDirectories[id], hashicorpStoreFileName)
		if info, err := os.Lstat(statePath); err != nil || !info.Mode().IsRegular() {
			t.Fatalf("%s stopped but started target lacks %s: %v", ids[i], hashicorpStoreFileName, err)
		}
	}

	// The legacy offline rollback is per-directory. Every member must refuse
	// independently; a single acceptance would split the started target.
	for _, id := range ids {
		quarantine := filepath.Join(root, "started-rollback-quarantine", id)
		if _, err := RollbackAuthorityMigration(memberRoots[id], quarantine); !errors.Is(err, ErrMigrationMismatch) || !strings.Contains(err.Error(), "not at the source cut") {
			t.Fatalf("%s rollback did not reject the advanced cut at sequence %d: %v", id, commit.Result.Sequence, err)
		}
		if _, err := os.Lstat(quarantine); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("%s failed rollback created or mutated quarantine: %v", id, err)
		}
		if info, err := os.Lstat(filepath.Join(memberRoots[id], authorityDatabaseFileName)); err != nil || !info.Mode().IsRegular() {
			t.Fatalf("%s failed rollback removed the started destination: %v", id, err)
		}
		if _, err := os.Stat(filepath.Join(memberRoots[id], hashicorpStateDirName, hashicorpStoreFileName)); err != nil {
			t.Fatalf("%s failed rollback removed its durable Raft store: %v", id, err)
		}
	}
	t.Logf("three-member seeded target refused legacy rollback on all %d members at sequence %d", len(ids), commit.Result.Sequence)

	// The legacy per-directory rollback is not the only offline entry point.
	// Run the operator-facing root-set rollback through the real product ELF
	// against the same started roots. It must reject the whole set before the
	// first rename, leaving every authority.db and Raft store byte-identical.
	t.Run("product-cli-root-set-rollback", func(t *testing.T) {
		binary := os.Getenv("CPFS_PRODUCT_BINARY")
		if binary == "" {
			t.Skip("set CPFS_PRODUCT_BINARY to an already built current compactfs ELF")
		}
		binary, err := filepath.Abs(binary)
		if err != nil {
			t.Fatal(err)
		}
		info, err := os.Stat(binary)
		if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0o111 == 0 {
			t.Fatalf("product binary is not an executable regular file: %s %v", binary, err)
		}
		targetPath := filepath.Join(root, "root-set-cli-target.json")
		if err := PublishHashiCorpTargetManifest(targetPath, target); err != nil {
			t.Fatal(err)
		}
		destinationPath := filepath.Join(root, "root-set-cli-destinations.json")
		destinationRaw, err := json.Marshal(memberRoots)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(destinationPath, destinationRaw, 0o600); err != nil {
			t.Fatal(err)
		}
		quarantines := make(map[string]string, len(ids))
		for _, id := range ids {
			quarantines[id] = filepath.Join(root, "root-set-cli-quarantine", id)
		}
		quarantinePath := filepath.Join(root, "root-set-cli-quarantines.json")
		quarantineRaw, err := json.Marshal(quarantines)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(quarantinePath, quarantineRaw, 0o600); err != nil {
			t.Fatal(err)
		}
		emptyConfig := filepath.Join(root, "root-set-cli-empty.toml")
		if err := os.WriteFile(emptyConfig, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		before := make(map[string][2]string, len(ids))
		for _, id := range ids {
			before[id] = [2]string{
				testFileSHA256(t, filepath.Join(memberRoots[id], authorityDatabaseFileName)),
				testFileSHA256(t, filepath.Join(memberDirectories[id], hashicorpStoreFileName)),
			}
		}
		ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
		defer cancel()
		command := exec.CommandContext(ctx, binary,
			"server", "migration-authority-root-set", "rollback",
			"-c", emptyConfig,
			"--source", sourceDirectory,
			"--target-manifest", targetPath,
			"--destination-dirs", destinationPath,
			"--quarantine-dirs", quarantinePath,
		)
		output, runErr := command.CombinedOutput()
		if ctx.Err() != nil {
			t.Fatalf("product root-set rollback did not finish: %v\n%s", ctx.Err(), output)
		}
		if runErr == nil {
			t.Fatalf("product root-set rollback quarantined a started target\n%s", output)
		}
		if !strings.Contains(string(output), "fresh Authority root contains authority.db") {
			t.Fatalf("product root-set rollback failed without the started-root preflight: %v\n%s", runErr, output)
		}
		for _, id := range ids {
			if _, err := os.Lstat(quarantines[id]); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("%s product rollback created quarantine %s: %v", id, quarantines[id], err)
			}
			after := [2]string{
				testFileSHA256(t, filepath.Join(memberRoots[id], authorityDatabaseFileName)),
				testFileSHA256(t, filepath.Join(memberDirectories[id], hashicorpStoreFileName)),
			}
			if after != before[id] {
				t.Fatalf("%s product rollback changed durable evidence: before=%v after=%v", id, before[id], after)
			}
		}
		t.Logf("product root-set rollback refused the started three-member target before quarantine")
	})

	// A clean stop must not be a one-way door: the same durable member roots
	// restart, re-elect and catch up the post-cut entry. This is the normal
	// operator restart path after the rollback refusal above.
	for i, id := range ids {
		processes[id] = startAuthorityHCProcess(t, specs[i])
	}
	restartedLeader := waitAuthorityHCLeader(t, processes, 40*time.Second)
	waitAuthorityHCConverged(t, processes, commit.Result.Sequence, 40*time.Second)
	for id, process := range processes {
		status := mustAuthorityHCStatus(t, process)
		if status.Domains["namespace"] != commit.Result.Sequence {
			t.Fatalf("%s restarted without the post-cut namespace entry: %+v", id, status.Domains)
		}
	}
	t.Logf("restarted three-member target re-elected %s and caught up sequence %d", restartedLeader.spec.NodeID, commit.Result.Sequence)
	for _, id := range ids {
		shutdownAuthorityHCProcess(t, processes[id])
	}

	// Removing a member from the static set is not a restart. The target
	// manifest still binds three members, so the reduced process must fail
	// before opening Raft, never start with a two-member view of the same roots.
	reduced := specs[0]
	reduced.Members = []hashicorpraft.Member{runtimeMembers[0], runtimeMembers[1]}
	reduced.Peers = map[string]string{
		runtimeMembers[0].ID: tlsFixture.pins[runtimeMembers[0].ID],
		runtimeMembers[1].ID: tlsFixture.pins[runtimeMembers[1].ID],
	}
	runAuthorityHCMemberExpectFailure(t, reduced, "target has 3 members but runtime has 2")
}

// runAuthorityHCMemberExpectFailure starts the real helper process with a
// deliberately reduced static membership and requires it to exit before ready.
// It is a negative path only: a successful start, a timeout, or a missing
// preflight error is a test failure.
func runAuthorityHCMemberExpectFailure(t *testing.T, spec authorityHCProcessSpec, want string) {
	t.Helper()
	_ = os.Remove(filepath.Join(spec.Directory, "ready"))
	raw, err := json.Marshal(spec)
	if err != nil {
		t.Fatal(err)
	}
	specFile := filepath.Join(spec.Directory, "process-spec-reduced.json")
	if err := os.WriteFile(specFile, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestAuthorityHashiCorpProcessHelper$", "-test.count=1", "-test.timeout=25s")
	cmd.Env = append(os.Environ(), authorityHCHelperEnv+"=1", authorityHCHelperSpec+"="+specFile, "GOMAXPROCS=2", authorityHCListenerFD+"=")
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	output, runErr := cmd.CombinedOutput()
	if ctx.Err() != nil {
		t.Fatalf("reduced-membership helper did not exit: %v\n%s", ctx.Err(), output)
	}
	if runErr == nil {
		t.Fatalf("reduced-membership helper started successfully; want preflight failure")
	}
	if !strings.Contains(string(output), want) {
		t.Fatalf("reduced-membership helper failed without %q: %v\n%s", want, runErr, output)
	}
	if _, err := os.Lstat(filepath.Join(spec.Directory, "ready")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("reduced-membership helper reached ready: %v", err)
	}
}

// shutdownAuthorityHCProcess closes the helper's request pipe and requires a
// clean exit, so the durable state reflects an orderly stop rather than SIGKILL.
func shutdownAuthorityHCProcess(t *testing.T, process *authorityHCProcess) {
	t.Helper()
	process.killOnce.Do(func() {
		if process.stdin != nil {
			_ = process.stdin.Close()
		}
		select {
		case <-process.done:
		case <-time.After(30 * time.Second):
			if process.cmd != nil && process.cmd.Process != nil {
				_ = syscall.Kill(-process.cmd.Process.Pid, syscall.SIGKILL)
			}
			t.Fatalf("%s did not stop cleanly", process.spec.NodeID)
		}
		if process.waitErr != nil {
			t.Fatalf("%s stopped with an error: %v\n%s", process.spec.NodeID, process.waitErr, process.stderr.String())
		}
	})
}
