package clusterruntime

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/utils/hashicorpraft"
)

type targetRuntimeFixture struct {
	root         string
	authority    cm.AuthorityMigrationManifest
	target       cm.HashiCorpTargetManifest
	destinations map[string]string
	configPaths  map[string]string
	configs      map[string]cluster.Config
	planPath     string
	plan         hashicorpraft.MembershipPlan
}

func newTargetRuntimeFixture(t *testing.T, usePlan bool) targetRuntimeFixture {
	t.Helper()
	root := t.TempDir()
	source := filepath.Join(root, "authority-source")
	authority, err := cm.Open(cm.Config{
		Directory: source, ClusterID: "runtime-cluster", NodeID: "source-a", PeerNodeID: "source-b",
		Incarnation: "source-inc", Epoch: 1, Role: cm.Follower,
		Engine: cm.EnginePairedAuthority, EngineVersion: cm.EngineVersionV1,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := authority.Close(); err != nil {
		t.Fatal(err)
	}
	authorityManifest, err := cm.PlanAuthorityMigrationTo(source, cm.EngineHashiCorpRaft, time.Date(2026, 12, 10, 10, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}

	type memberFixture struct {
		id, address, cert, key, fingerprint string
	}
	members := make([]memberFixture, 0, 3)
	for index := 0; index < 3; index++ {
		id := fmt.Sprintf("meta-%c", 'a'+index)
		directory := filepath.Join(root, "tls-"+id)
		if err := os.MkdirAll(directory, 0o700); err != nil {
			t.Fatal(err)
		}
		certPath, keyPath, fingerprint := writeHashicorpCertificate(t, directory)
		members = append(members, memberFixture{id: id, address: fmt.Sprintf("127.0.0.1:%d", 17410+index), cert: certPath, key: keyPath, fingerprint: fingerprint})
	}
	targetMembers := make([]cm.HashiCorpTargetMember, 0, len(members))
	pins := make(map[string]string, len(members))
	staticMembers := make([]hashicorpraft.Member, 0, len(members))
	for _, member := range members {
		targetMembers = append(targetMembers, cm.HashiCorpTargetMember{
			NodeID: member.id, Address: member.address, PeerNodeID: "raft:" + member.id,
			Incarnation: "inc-" + member.id, Epoch: authorityManifest.Source.Epoch,
			CertificateFingerprint: member.fingerprint,
		})
		pins[member.id] = member.fingerprint
		staticMembers = append(staticMembers, hashicorpraft.Member{ID: member.id, Address: member.address})
	}
	target, err := cm.NewHashiCorpTargetManifest(authorityManifest, authorityManifest.Source.ClusterID, "runtime-group", 3, authorityManifest.Source.Epoch, targetMembers, time.Date(2026, 12, 10, 10, 0, 1, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}

	destinations := make(map[string]string, len(members))
	for _, member := range members {
		destination := filepath.Join(root, "authority-"+member.id)
		if err := os.MkdirAll(destination, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := cm.PublishHashiCorpTargetManifest(cm.HashiCorpTargetManifestPath(destination), target); err != nil {
			t.Fatal(err)
		}
		destinations[member.id] = destination
	}

	fixture := targetRuntimeFixture{root: root, authority: authorityManifest, target: target, destinations: destinations, configPaths: map[string]string{}, configs: map[string]cluster.Config{}}
	if usePlan {
		plan, err := hashicorpraft.BuildMembershipPlan(target.ClusterID, target.GroupID, 1, nil, staticMembers, staticMembers, pins)
		if err != nil {
			t.Fatal(err)
		}
		fixture.plan = plan
		fixture.planPath = filepath.Join(root, "membership-plan.json")
		if err := hashicorpraft.PublishMembershipPlanFile(fixture.planPath, plan); err != nil {
			t.Fatal(err)
		}
	}

	secret := strings.Repeat("s", 32)
	consensusMembers := make([]cluster.ConsensusMember, 0, len(members))
	hashicorpMembers := make([]cluster.HashicorpConsensusMember, 0, len(members))
	identities := make(map[string]cluster.Identity, len(members))
	nodeKeys := make(map[string]cluster.NodeKeys, len(members))
	for index, member := range members {
		consensusMembers = append(consensusMembers, cluster.ConsensusMember{ID: member.id, Endpoint: fmt.Sprintf("https://127.0.0.1:%d", 7410+index), Weight: 1, Priority: 1})
		hashicorpMembers = append(hashicorpMembers, cluster.HashicorpConsensusMember{ID: member.id, Address: member.address})
		identities[member.id] = cluster.Identity{Principal: member.id, SecretAccessKey: secret, Roles: []string{"meta"}}
		nodeKeys[member.id] = cluster.NodeKeys{TokenKey: strings.Repeat("t", 32), SecretKey: strings.Repeat("k", 32), ReceiptKey: strings.Repeat("r", 32)}
	}
	for index, member := range members {
		peerPins := map[string]string(nil)
		if !usePlan {
			peerPins = pins
		}
		cfg := cluster.Config{
			Version: cluster.ProtocolVersion, Role: "meta", ClusterID: target.ClusterID,
			Incarnation: "inc-" + member.id, MetaNodeID: member.id, NodeID: member.id,
			MetaServer: fmt.Sprintf("https://127.0.0.1:%d", 7410+index), AuthEpoch: target.Epoch,
			ReplicaID: member.id, ReplicaAccessKeyID: member.id, ReplicaSecretAccessKey: secret,
			Identities: identities, NodeKeys: nodeKeys,
			Consensus: &cluster.ConsensusConfig{
				Version: 1, GroupID: target.GroupID, Generation: target.Generation,
				Members: consensusMembers, Engine: "hashicorp-raft",
				Hashicorp: &cluster.HashicorpConsensusConfig{
					GroupID: target.GroupID, Generation: target.Generation,
					Bind: member.address, Advertise: member.address, Members: hashicorpMembers,
					CAFile: members[0].cert, CertificateFile: member.cert, PrivateKeyFile: member.key,
					ServerName: "meta-a", PeerCertificates: peerPins,
					MembershipPlanFile: fixture.planPath,
				},
			},
		}
		path := filepath.Join(root, "config-"+member.id+".json")
		writeTargetRuntimeConfig(t, path, cfg)
		fixture.configPaths[member.id] = path
		fixture.configs[member.id] = cfg
	}
	return fixture
}

func writeTargetRuntimeConfig(t *testing.T, path string, cfg cluster.Config) {
	t.Helper()
	if err := cfg.Validate(); err != nil {
		t.Fatalf("invalid runtime config fixture: %v", err)
	}
	raw, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
}

func cloneTargetRuntimeConfig(t *testing.T, fixture targetRuntimeFixture, nodeID, name string, edit func(*cluster.Config)) string {
	t.Helper()
	cfg := fixture.configs[nodeID]
	edit(&cfg)
	path := filepath.Join(fixture.root, "config-"+name+".json")
	writeTargetRuntimeConfig(t, path, cfg)
	return path
}

func cloneTargetRuntimeMap(source map[string]string) map[string]string {
	result := make(map[string]string, len(source))
	for key, value := range source {
		result[key] = value
	}
	return result
}

func TestHashiCorpTargetRuntimePreflightAcceptsExactProductIdentities(t *testing.T) {
	for _, usePlan := range []bool{false, true} {
		t.Run(fmt.Sprintf("plan=%t", usePlan), func(t *testing.T) {
			fixture := newTargetRuntimeFixture(t, usePlan)
			if err := validateHashiCorpTargetRuntimeConfigSet(fixture.target, fixture.destinations, fixture.planPath, fixture.configPaths, "meta"); err != nil {
				t.Fatalf("valid runtime identity rejected: %v", err)
			}
		})
	}
	fixture := newTargetRuntimeFixture(t, false)
	authPaths := make(map[string]string, len(fixture.configPaths))
	for nodeID := range fixture.configPaths {
		authPaths[nodeID] = cloneTargetRuntimeConfig(t, fixture, nodeID, "authority-auth-"+nodeID, func(cfg *cluster.Config) {
			cfg.Role, cfg.NodeID = "auth", "auth"
		})
	}
	if err := validateHashiCorpTargetRuntimeConfigSet(fixture.target, fixture.destinations, "", authPaths, "auth"); err != nil {
		t.Fatalf("valid Auth runtime identity rejected: %v", err)
	}
}

func TestHashiCorpTargetRuntimePreflightRejectsIncompleteMaps(t *testing.T) {
	fixture := newTargetRuntimeFixture(t, false)
	missingConfig := cloneTargetRuntimeMap(fixture.configPaths)
	delete(missingConfig, "meta-b")
	if err := validateHashiCorpTargetRuntimeConfigSet(fixture.target, fixture.destinations, fixture.planPath, missingConfig, "meta"); err == nil {
		t.Fatal("missing member config accepted")
	}
	extraConfig := cloneTargetRuntimeMap(fixture.configPaths)
	extraConfig["meta-z"] = extraConfig["meta-a"]
	if err := validateHashiCorpTargetRuntimeConfigSet(fixture.target, fixture.destinations, fixture.planPath, extraConfig, "meta"); err == nil {
		t.Fatal("extra member config accepted")
	}
	missingDestination := cloneTargetRuntimeMap(fixture.destinations)
	delete(missingDestination, "meta-c")
	if err := validateHashiCorpTargetRuntimeConfigSet(fixture.target, missingDestination, fixture.planPath, fixture.configPaths, "meta"); err == nil {
		t.Fatal("missing Authority destination accepted")
	}
}

func TestHashiCorpTargetRuntimePreflightRejectsIdentityDrift(t *testing.T) {
	for _, test := range []struct {
		name string
		edit func(*cluster.Config)
	}{
		{"role", func(cfg *cluster.Config) { cfg.Role, cfg.NodeID = "auth", "auth" }},
		{"replica", func(cfg *cluster.Config) {
			cfg.ReplicaID = "meta-b"
			cfg.ReplicaAccessKeyID = "meta-b"
			cfg.Consensus.Hashicorp.Advertise = "127.0.0.1:17411"
		}},
		{"cluster", func(cfg *cluster.Config) { cfg.ClusterID = "another-cluster" }},
		{"weighted", func(cfg *cluster.Config) { cfg.Consensus.Engine, cfg.Consensus.Hashicorp = "", nil }},
		{"pin", func(cfg *cluster.Config) {
			cfg.Consensus.Hashicorp.PeerCertificates = cloneTargetRuntimeMap(cfg.Consensus.Hashicorp.PeerCertificates)
			cfg.Consensus.Hashicorp.PeerCertificates["meta-a"] = strings.Repeat("d", 64)
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			fixture := newTargetRuntimeFixture(t, false)
			paths := cloneTargetRuntimeMap(fixture.configPaths)
			paths["meta-a"] = cloneTargetRuntimeConfig(t, fixture, "meta-a", "drift-"+test.name, test.edit)
			if err := validateHashiCorpTargetRuntimeConfigSet(fixture.target, fixture.destinations, fixture.planPath, paths, "meta"); err == nil {
				t.Fatalf("%s drift accepted", test.name)
			}
		})
	}
}

func TestHashiCorpTargetRuntimePreflightRejectsPlanAndRootDrift(t *testing.T) {
	fixture := newTargetRuntimeFixture(t, true)
	alternatePlan := filepath.Join(fixture.root, "alternate-plan.json")
	raw, err := os.ReadFile(fixture.planPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(alternatePlan, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	planDrift := cloneTargetRuntimeMap(fixture.configPaths)
	planDrift["meta-a"] = cloneTargetRuntimeConfig(t, fixture, "meta-a", "plan-drift", func(cfg *cluster.Config) {
		cfg.Consensus.Hashicorp.MembershipPlanFile = alternatePlan
	})
	if err := validateHashiCorpTargetRuntimeConfigSet(fixture.target, fixture.destinations, fixture.planPath, planDrift, "meta"); err == nil {
		t.Fatal("membership plan path drift accepted")
	}

	wrongDestination := filepath.Join(fixture.root, "wrong-destination")
	if err := os.MkdirAll(wrongDestination, 0o700); err != nil {
		t.Fatal(err)
	}
	wrongTarget, err := cm.NewHashiCorpTargetManifest(fixture.authority, fixture.target.ClusterID, fixture.target.GroupID, fixture.target.Generation+1, fixture.target.Epoch, []cm.HashiCorpTargetMember{fixture.target.Members[0]}, time.Date(2026, 12, 10, 11, 0, 0, 0, time.UTC))
	if err != nil {
		t.Fatal(err)
	}
	destination := fixture.destinations["meta-a"]
	if err := os.Remove(cm.HashiCorpTargetManifestPath(destination)); err != nil {
		t.Fatal(err)
	}
	if err := cm.PublishHashiCorpTargetManifest(cm.HashiCorpTargetManifestPath(destination), wrongTarget); err != nil {
		t.Fatal(err)
	}
	if err := validateHashiCorpTargetRuntimeConfigSet(fixture.target, fixture.destinations, fixture.planPath, fixture.configPaths, "meta"); err == nil {
		t.Fatal("wrong Authority destination target accepted")
	}
}

func TestAuthorityDestinationTargetMatchesImmutableSourceForWidenedRollback(t *testing.T) {
	fixture := newTargetRuntimeFixture(t, true)
	immutable := fixture.target
	widened := immutable
	widened.FormatVersion = 2
	widened.SourceTargetDigest = immutable.TargetDigest
	widened.TargetDigest = strings.Repeat("a", 64)
	widened.MembershipPlanRevision = 1
	widened.MembershipPlanDigest = fixture.plan.Digest
	if !authorityDestinationTargetMatches(immutable, widened) {
		t.Fatal("immutable source target rejected for a plan-widened rollback target")
	}
	other := immutable
	other.TargetDigest = strings.Repeat("b", 64)
	if authorityDestinationTargetMatches(other, widened) {
		t.Fatal("unrelated immutable target accepted for a plan-widened rollback target")
	}
	otherWidened := widened
	otherWidened.SourceTargetDigest = other.TargetDigest
	otherWidened.TargetDigest = strings.Repeat("c", 64)
	if authorityDestinationTargetMatches(otherWidened, widened) {
		t.Fatal("another widened target accepted through a shared source identity")
	}
}

func TestHashiCorpTargetRuntimePreflightRejectsSymlinkedConfig(t *testing.T) {
	fixture := newTargetRuntimeFixture(t, false)
	link := filepath.Join(fixture.root, "config-link.json")
	if err := os.Symlink(fixture.configPaths["meta-a"], link); err != nil {
		t.Skipf("symlink unsupported: %v", err)
	}
	paths := cloneTargetRuntimeMap(fixture.configPaths)
	paths["meta-a"] = link
	if err := validateHashiCorpTargetRuntimeConfigSet(fixture.target, fixture.destinations, fixture.planPath, paths, "meta"); err == nil {
		t.Fatal("symlinked runtime config accepted")
	}
}

func TestMigrationRolloutRequiredRuntimeGateFailsBeforeStateWrite(t *testing.T) {
	cfg := newMigrationRolloutFixture(t)
	root := filepath.Dir(cfg.StatePath)
	cfg.AuthorityService = "meta"
	cfg.AuthQuiesceEvidencePath = ""
	cfg.NativeDrainEvidencePath = ""
	cfg.HashiCorpAuthorityDestinationDirectories = map[string]string{
		"target-a": filepath.Join(root, "runtime-target-a"),
		"target-b": filepath.Join(root, "runtime-target-b"),
		"target-c": filepath.Join(root, "runtime-target-c"),
	}
	cfg.HashiCorpAuthorityQuarantineDirectories = map[string]string{
		"target-a": filepath.Join(root, "quarantine-target-a"),
		"target-b": filepath.Join(root, "quarantine-target-b"),
		"target-c": filepath.Join(root, "quarantine-target-c"),
	}
	cfg.HashiCorpTargetRuntimeConfigPaths = map[string]string{
		"target-a": filepath.Join(root, "missing-target-a.json"),
		"target-b": filepath.Join(root, "missing-target-b.json"),
		"target-c": filepath.Join(root, "missing-target-c.json"),
	}
	cfg.HashiCorpTargetRuntimeConfigsRequired = true
	rollout := &MigrationRollout{cfg: cfg}
	if _, err := rollout.Preflight(t.Context()); err == nil {
		t.Fatal("preflight accepted missing required runtime configs")
	}
	if _, err := os.Stat(cfg.StatePath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("preflight wrote rollout state: %v", err)
	}
	if done, err := rollout.Step(t.Context()); err == nil || done {
		t.Fatalf("step accepted missing required runtime configs: done=%t err=%v", done, err)
	}
	if _, err := os.Stat(cfg.StatePath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("step wrote rollout state before runtime validation: %v", err)
	}
}

func TestHashiCorpTargetRuntimeConfigBindingIsDurable(t *testing.T) {
	paths := map[string]string{"meta-a": "/srv/runtime/meta-a.json", "meta-b": "/srv/runtime/meta-b.json"}
	rollout := &MigrationRollout{cfg: MigrationRolloutConfig{HashiCorpTargetRuntimeConfigPaths: paths, HashiCorpTargetRuntimeConfigsRequired: true}}
	state := migrationRolloutState{}
	if err := rollout.bindHashiCorpTargetRuntimeState(&state); err != nil {
		t.Fatal(err)
	}
	if state.HashiCorpTargetRuntimeConfigSHA256 == "" || !state.HashiCorpTargetRuntimeConfigsRequired || state.FormatVersion != migrationRolloutTargetRuntimeConfigVersion {
		t.Fatalf("runtime config binding not recorded: %+v", state)
	}
	missing := &MigrationRollout{cfg: MigrationRolloutConfig{HashiCorpTargetRuntimeConfigsRequired: true}}
	if err := missing.bindHashiCorpTargetRuntimeState(&state); err == nil {
		t.Fatal("omitted bound runtime configs accepted")
	}
	changed := &MigrationRollout{cfg: MigrationRolloutConfig{
		HashiCorpTargetRuntimeConfigPaths:     map[string]string{"meta-a": "/srv/other/meta-a.json", "meta-b": "/srv/runtime/meta-b.json"},
		HashiCorpTargetRuntimeConfigsRequired: true,
	}}
	if err := changed.bindHashiCorpTargetRuntimeState(&state); err == nil {
		t.Fatal("changed runtime config path binding accepted")
	}
	weakened := &MigrationRollout{cfg: MigrationRolloutConfig{HashiCorpTargetRuntimeConfigPaths: paths}}
	if err := weakened.bindHashiCorpTargetRuntimeState(&state); err == nil {
		t.Fatal("runtime config required policy weakening accepted")
	}
}

func TestHashiCorpTargetRuntimeBindingUpgradesLegacyV11OnNextWrite(t *testing.T) {
	fixture, rollout := sourceCaptureFirstStartRolloutFixture(t, "meta")
	if done, err := rollout.Step(t.Context()); err != nil || done {
		t.Fatalf("prepare v11 state: done=%t err=%v", done, err)
	}
	legacy, exists, err := readMigrationRolloutState(fixture.cfg.StatePath)
	if err != nil || !exists {
		t.Fatalf("read v11 state: exists=%t err=%v", exists, err)
	}
	if legacy.FormatVersion != migrationRolloutSourceCaptureFirstStartVersion || legacy.HashiCorpTargetRuntimeConfigSHA256 != "" {
		t.Fatalf("unexpected legacy state identity: %+v", legacy)
	}
	paths := map[string]string{
		"meta-a": "/srv/runtime/meta-a.json",
		"meta-b": "/srv/runtime/meta-b.json",
		"meta-c": "/srv/runtime/meta-c.json",
	}
	upgrader := &MigrationRollout{cfg: MigrationRolloutConfig{
		HashiCorpTargetRuntimeConfigPaths:     paths,
		HashiCorpTargetRuntimeConfigsRequired: true,
	}}
	if err := upgrader.bindHashiCorpTargetRuntimeState(&legacy); err != nil {
		t.Fatal(err)
	}
	if err := writeMigrationRolloutState(fixture.cfg.StatePath, legacy); err != nil {
		t.Fatalf("write upgraded v12 state: %v", err)
	}
	upgraded, exists, err := readMigrationRolloutState(fixture.cfg.StatePath)
	if err != nil || !exists {
		t.Fatalf("read upgraded v12 state: exists=%t err=%v", exists, err)
	}
	wantDigest, err := hashicorpTargetRuntimeConfigPathsDigest(paths)
	if err != nil {
		t.Fatal(err)
	}
	if upgraded.FormatVersion != migrationRolloutTargetRuntimeConfigVersion || upgraded.HashiCorpTargetRuntimeConfigSHA256 != wantDigest || !upgraded.HashiCorpTargetRuntimeConfigsRequired {
		t.Fatalf("v11 state was not upgraded to the exact v12 binding: %+v", upgraded)
	}
}

func TestHashiCorpTargetRuntimeV12DoesNotImplyInitializationTransition(t *testing.T) {
	state := migrationRolloutState{
		Format: migrationRolloutFormat, FormatVersion: migrationRolloutTargetRuntimeConfigVersion,
		MigrationID: strings.Repeat("a", 32), AuthorityMigrationID: strings.Repeat("b", 32), NativeMigrationID: strings.Repeat("c", 32),
		Destination: cm.MigrationEngine{Engine: cm.EngineHashiCorpRaft, Version: 1}, AuthorityService: "meta",
		HashiCorpTargetID: strings.Repeat("d", 32), HashiCorpTargetDigest: strings.Repeat("e", 64),
		HashiCorpTargetRuntimeConfigSHA256: strings.Repeat("f", 64), HashiCorpTargetRuntimeConfigsRequired: true,
		Phase: migrationRolloutPhaseReady, UpdatedAt: time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC).Format(time.RFC3339),
	}
	if err := validateMigrationRolloutState(state); err != nil {
		t.Fatalf("independent v12 runtime binding was mistaken for a transition state: %v", err)
	}
	stateWithLegacyPolicy := state
	stateWithLegacyPolicy.HashiCorpFirstStartServingHold = true
	stateWithLegacyPolicy.HashiCorpFirstStartServingHistory = true
	stateWithLegacyPolicy.HashiCorpConversionReceiptRequired = true
	stateWithLegacyPolicy.HashiCorpConversionReceiptSHA256 = strings.Repeat("1", 64)
	stateWithLegacyPolicy.HashiCorpFirstStartBundleSHA256 = strings.Repeat("2", 64)
	stateWithLegacyPolicy.HashiCorpFirstStartSeedSHA256 = strings.Repeat("3", 64)
	if err := validateMigrationRolloutState(stateWithLegacyPolicy); err != nil {
		t.Fatalf("v12 legacy serving policy rejected: %v", err)
	}
	stateWithLegacyPolicy.HashiCorpFirstStartServingHistory = false
	if err := validateMigrationRolloutState(stateWithLegacyPolicy); !errors.Is(err, ErrMigrationRolloutState) {
		t.Fatalf("incomplete v12 legacy serving policy accepted: %v", err)
	}
	stateWithTransition := state
	stateWithTransition.HashiCorpInitializationTransition = &MigrationHashiCorpInitializationTransitionState{}
	if err := validateMigrationRolloutState(stateWithTransition); !errors.Is(err, ErrMigrationRolloutState) {
		t.Fatalf("transition-bearing v12 bypassed serving hold/history validation: %v", err)
	}
}
