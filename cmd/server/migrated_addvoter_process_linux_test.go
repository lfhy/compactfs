//go:build linux

package server

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterfs "github.com/lfhy/compactfs/fs/cluster/files"
	clusterstore "github.com/lfhy/compactfs/fs/cluster/placement"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/utils/hashicorpraft"
)

const (
	metaMigratedAddVoterEnv            = "COMPACTFS_META_MIGRATED_ADD_VOTER"
	metaMigratedAddVoterIDsEnv         = "COMPACTFS_META_MIGRATED_ADD_VOTERS"
	metaMigratedStartedRollbackEnv     = "COMPACTFS_META_MIGRATED_STARTED_ROLLBACK"
	metaMigratedFiveStartedRollbackEnv = "COMPACTFS_META_MIGRATED_FIVE_MEMBER_STARTED_ROLLBACK"
	metaMigratedSixStartedRollbackEnv  = "COMPACTFS_META_MIGRATED_SIX_MEMBER_STARTED_ROLLBACK"
	metaMigratedAddVoterID             = "meta-4"
	metaMigratedAddVoterFiveID         = "meta-5"
	metaMigratedAddVoterSixID          = "meta-6"
)

// TestMetaMigratedHashiCorpAddVoterColdRestartProcesses is intentionally an
// opt-in, same-host loopback process lane. It starts from the real migrated
// three-member HashiCorp target used by TestMetaFirstStartServingWeightedTo
// HashiCorpProcesses, stages a revision-1 plan that authorizes meta-4, adds the
// fourth voter through the authenticated product RPC, then cleanly restarts all
// four product processes. It is not started-rollback, cross-host, power-loss or
// formal performance evidence.
func TestMetaMigratedHashiCorpAddVoterColdRestartProcesses(t *testing.T) {
	if os.Getenv(metaMigratedAddVoterEnv) != "1" {
		t.Skip("set COMPACTFS_META_MIGRATED_ADD_VOTER=1 and COMPACTFS_META_FIRST_START_SERVING_ROOT to an owned disk2/disk4 root")
	}
	runMetaFirstStartServingWeightedToHashiCorpProcesses(t, false)
}

// TestMetaMigratedHashiCorpStartedRollbackProcesses is the opt-in, same-host
// loopback four-member started-rollback lane. It reuses the real migrated
// three-member target and the online AddVoter lane, then exercises the full
// started-rollback lifecycle over all four effective voters: fence/begin,
// target stop + proof with real SIGKILL windows, four whole-root control
// copies, four control-only processes, quarantine, End -> closed, and a full
// Meta restart from the control roots with an exact fence clear plus a
// pre-cut readback and new write. The immutable target manifest and conversion
// receipt remain three-member; only the derived rollback plan and live
// membership plan describe four. This is not cross-host or power-loss
// evidence.
func TestMetaMigratedHashiCorpStartedRollbackProcesses(t *testing.T) {
	if os.Getenv(metaMigratedStartedRollbackEnv) != "1" {
		t.Skip("set COMPACTFS_META_MIGRATED_STARTED_ROLLBACK=1, COMPACTFS_META_FIRST_START_SERVING_ROOT to an owned disk2/disk4 root and CPFS_META_ROLLOUT_PRODUCT_BINARY to a product ELF")
	}
	t.Setenv(metaMigratedAddVoterEnv, "1")
	runMetaFirstStartServingWeightedToHashiCorpProcesses(t, false)
}

// TestMetaMigratedHashiCorpFiveMemberStartedRollbackProcesses is the opt-in
// same-host process regression for a rollback target wider than four voters.
// It performs two real authenticated AddVoter calls (meta-4 then meta-5),
// cold-restarts all five processes, and then runs the same started-rollback
// lifecycle over the derived five-member effective target. The immutable
// migrated target and conversion receipt remain the original three members.
// This is not cross-host, power-loss or formal performance evidence.
func TestMetaMigratedHashiCorpFiveMemberStartedRollbackProcesses(t *testing.T) {
	if os.Getenv(metaMigratedFiveStartedRollbackEnv) != "1" {
		t.Skip("set COMPACTFS_META_MIGRATED_FIVE_MEMBER_STARTED_ROLLBACK=1, COMPACTFS_META_FIRST_START_SERVING_ROOT to an owned disk2/disk4 root and CPFS_META_ROLLOUT_PRODUCT_BINARY to a product ELF")
	}
	t.Setenv(metaMigratedAddVoterEnv, "1")
	t.Setenv(metaMigratedAddVoterIDsEnv, metaMigratedAddVoterID+","+metaMigratedAddVoterFiveID)
	t.Setenv(metaMigratedStartedRollbackEnv, "1")
	runMetaFirstStartServingWeightedToHashiCorpProcesses(t, false)
}

// TestMetaMigratedHashiCorpSixMemberStartedRollbackProcesses extends the
// ordered plan-added voter lane to three authenticated AddVoter calls. The
// immutable migrated target and receipt remain three members; the derived
// rollback plan, live Raft configuration, control copies, target proof and
// post-closed serving all carry six effective voters. It is same-host
// loopback evidence, not cross-host, power-loss or unbounded-membership proof.
func TestMetaMigratedHashiCorpSixMemberStartedRollbackProcesses(t *testing.T) {
	if os.Getenv(metaMigratedSixStartedRollbackEnv) != "1" {
		t.Skip("set COMPACTFS_META_MIGRATED_SIX_MEMBER_STARTED_ROLLBACK=1, COMPACTFS_META_FIRST_START_SERVING_ROOT to an owned disk2/disk4 root and CPFS_META_ROLLOUT_PRODUCT_BINARY to a product ELF")
	}
	t.Setenv(metaMigratedAddVoterEnv, "1")
	t.Setenv(metaMigratedAddVoterIDsEnv, metaMigratedAddVoterID+","+metaMigratedAddVoterFiveID+","+metaMigratedAddVoterSixID)
	t.Setenv(metaMigratedStartedRollbackEnv, "1")
	runMetaFirstStartServingWeightedToHashiCorpProcesses(t, false)
}

func metaMigratedAddVoterIDs(t *testing.T) []string {
	t.Helper()
	raw := strings.TrimSpace(os.Getenv(metaMigratedAddVoterIDsEnv))
	if raw == "" {
		raw = metaMigratedAddVoterID
	}
	parts := strings.Split(raw, ",")
	ids := make([]string, 0, len(parts))
	seen := make(map[string]struct{}, len(parts))
	for _, part := range parts {
		id := strings.TrimSpace(part)
		if id == "" {
			t.Fatalf("%s contains an empty member id", metaMigratedAddVoterIDsEnv)
		}
		if id == "meta-1" || id == "meta-2" || id == "meta-3" {
			t.Fatalf("%s must name plan-added voters, not immutable target member %s", metaMigratedAddVoterIDsEnv, id)
		}
		if _, ok := seen[id]; ok {
			t.Fatalf("%s contains duplicate member %s", metaMigratedAddVoterIDsEnv, id)
		}
		seen[id] = struct{}{}
		ids = append(ids, id)
	}
	return ids
}

func publishMetaMigratedAddVoterPlan(t *testing.T, configPath, planPath string, target cm.HashiCorpTargetManifest, identity cluster.Config, bootstrap, planned []cluster.HashicorpConsensusMember, pins map[string]string) hashicorpraft.MembershipPlan {
	t.Helper()
	if len(target.Members) != 3 || len(bootstrap) != 3 || len(planned) <= 3 || len(pins) != len(planned) {
		t.Fatalf("add-voter fixture requires target/bootstrap=3, planned>3 and one pin per planned member: target=%d bootstrap=%d planned=%d pins=%d", len(target.Members), len(bootstrap), len(planned), len(pins))
	}
	if err := os.MkdirAll(filepath.Dir(planPath), 0o700); err != nil {
		t.Fatal(err)
	}
	targetByID := make(map[string]cm.HashiCorpTargetMember, len(target.Members))
	for _, member := range target.Members {
		targetByID[member.NodeID] = member
	}
	identities := make([]hashicorpraft.MembershipMember, 0, len(planned))
	for _, member := range planned {
		plannedMember := hashicorpraft.MembershipMember{ID: member.ID, Address: member.Address}
		if original, ok := targetByID[member.ID]; ok {
			plannedMember.PeerNodeID = original.PeerNodeID
			plannedMember.Incarnation = original.Incarnation
			plannedMember.Epoch = original.Epoch
		} else {
			// Plan-added voters are absent from the immutable target manifest. Their
			// producer identity must be explicit and distinct from their Raft
			// server ID; the runtime config carries the same incarnation/epoch.
			plannedMember.PeerNodeID = "raft:" + member.ID
			plannedMember.Incarnation = identity.Incarnation
			plannedMember.Epoch = identity.AuthEpoch
		}
		if plannedMember.PeerNodeID == "" || plannedMember.Incarnation == "" || plannedMember.Epoch == 0 {
			t.Fatalf("planned member %s has incomplete identity: %+v", member.ID, plannedMember)
		}
		identities = append(identities, plannedMember)
	}
	sort.Slice(identities, func(i, j int) bool { return identities[i].ID < identities[j].ID })
	identitiesRaw, err := json.MarshalIndent(identities, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	identitiesPath := filepath.Join(filepath.Dir(planPath), "member-identities.json")
	if err := os.WriteFile(identitiesPath, identitiesRaw, 0o600); err != nil {
		t.Fatal(err)
	}
	ids := make([]string, 0, len(pins))
	for id := range pins {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	pinParts := make([]string, 0, len(ids))
	for _, id := range ids {
		pinParts = append(pinParts, id+"="+pins[id])
	}
	command := &membershipPlanCommand{}
	if err := command.Init("--cluster-config", configPath, "--revision", "1", "--bootstrap", hashicorpConsensusVoterSpec(bootstrap),
		"--members", hashicorpConsensusVoterSpec(planned), "--member-identities", identitiesPath,
		"--peer-certificates", strings.Join(pinParts, ","), "--out", planPath); err != nil {
		t.Fatalf("initialize product membership-plan command: %v", err)
	}
	if err := command.Run(); err != nil {
		t.Fatalf("run product membership-plan command: %v", err)
	}
	plan, err := hashicorpraft.LoadMembershipPlanFile(planPath)
	if err != nil {
		t.Fatal(err)
	}
	if plan == nil || plan.Revision != 1 || len(plan.Members) != len(planned) || len(plan.PreviousMembers) != 0 || len(plan.PeerCertificates) != len(planned) {
		t.Fatalf("published add-voter plan is not revision 1 with one pin per planned member: %+v", plan)
	}
	for _, member := range plan.Members {
		if member.PeerNodeID == "" || member.Incarnation == "" || member.Epoch == 0 {
			t.Fatalf("published plan dropped identity for %s: %+v", member.ID, member)
		}
	}
	return *plan
}

func hashicorpConsensusVoterSpec(members []cluster.HashicorpConsensusMember) string {
	parts := make([]string, 0, len(members))
	for _, member := range members {
		parts = append(parts, member.ID+"@"+member.Address)
	}
	return strings.Join(parts, ",")
}

func cloneMetaMigratedHashicorpConfig(source *cluster.HashicorpConsensusConfig) *cluster.HashicorpConsensusConfig {
	if source == nil {
		return nil
	}
	clone := *source
	clone.Members = append([]cluster.HashicorpConsensusMember(nil), source.Members...)
	clone.PeerCertificates = make(map[string]string, len(source.PeerCertificates))
	for id, pin := range source.PeerCertificates {
		clone.PeerCertificates[id] = pin
	}
	return &clone
}

func waitMetaMigratedAddVoterMember(t *testing.T, client *http.Client, process *metaFirstStartServingProcess, floor uint64) cm.Status {
	t.Helper()
	deadline := time.Now().Add(45 * time.Second)
	var last cm.Status
	var lastErr error
	for time.Now().Before(deadline) {
		process.assertAlive(t)
		status, err := metaFirstStartServingStatus(client, process.spec.Advertise)
		if err == nil {
			last, lastErr = status, nil
			if status.NodeID == process.spec.Label && status.Last >= floor && !status.Pending &&
				status.Last == status.Committed && status.Committed == status.Applied {
				return status
			}
		} else {
			lastErr = err
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("added Meta voter %s did not reach an applied floor=%d: status=%+v err=%v", process.spec.Label, floor, last, lastErr)
	return cm.Status{}
}

func metaMigratedMembershipConfig(t *testing.T, endpoint string, identity cluster.Config, want int) metaAuthorityMembershipResult {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	var last metaAuthorityMembershipResult
	var lastErr error
	for time.Now().Before(deadline) {
		rpc, err := cluster.DialRPC(t.Context(), endpoint+"/v1/control", cluster.RPCClientConfig{ClusterID: identity.ClusterID,
			NodeID: identity.MetaNodeID, AccessKeyID: "admin-ak", SecretAccessKey: identity.Identities["admin-ak"].SecretAccessKey})
		if err == nil {
			callCtx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			var result metaAuthorityMembershipResult
			lastErr = rpc.Call(callCtx, "authority.membership.config", struct{}{}, &result)
			cancel()
			_ = rpc.Close()
			if lastErr == nil {
				last = result
				if len(result.Members) == want {
					return result
				}
			}
		} else {
			lastErr = err
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("committed membership at %s = %+v err=%v, want %d voters", endpoint, last.Members, lastErr, want)
	return metaAuthorityMembershipResult{}
}

func metaMigratedAddVoter(t *testing.T, endpoint string, identity cluster.Config, id, address string) metaAuthorityMembershipResult {
	t.Helper()
	rpc, err := cluster.DialRPC(t.Context(), endpoint+"/v1/control", cluster.RPCClientConfig{ClusterID: identity.ClusterID,
		NodeID: identity.MetaNodeID, AccessKeyID: "admin-ak", SecretAccessKey: identity.Identities["admin-ak"].SecretAccessKey})
	if err != nil {
		t.Fatalf("dial add-voter control: %v", err)
	}
	defer rpc.Close()
	callCtx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	var result metaAuthorityMembershipResult
	if err := rpc.Call(callCtx, "authority.membership.add", metaAuthorityMembershipRequest{ID: id, Address: address}, &result); err != nil {
		t.Fatalf("authority.membership.add %s@%s: %v", id, address, err)
	}
	return result
}

func memberIDs(members []hashicorpraft.Member) []string {
	ids := make([]string, 0, len(members))
	for _, member := range members {
		ids = append(ids, member.ID)
	}
	sort.Strings(ids)
	return ids
}

func memberPlanIDs(members []hashicorpraft.MembershipMember) []string {
	ids := make([]string, 0, len(members))
	for _, member := range members {
		ids = append(ids, member.ID)
	}
	sort.Strings(ids)
	return ids
}

// runMetaMigratedAddVoterColdRestart owns only the actions this lane adds: one
// authenticated online AddVoter per plan-added process followed by a clean
// restart of the complete set. All original migration activation, serving
// grants and RF3 Payload I/O remain the caller's real product work.
func runMetaMigratedAddVoterColdRestart(
	t *testing.T,
	root string,
	nodes []*metaFirstStartServingProcess,
	specs []metaFirstStartServingSpec,
	addedNodes []*metaFirstStartServingProcess,
	addedSpecs []metaFirstStartServingSpec,
	ids []string,
	target cm.HashiCorpTargetManifest,
	fence cm.MigrationFence,
	planPath string,
	roots map[string]string,
	identity cluster.Config,
	httpClient *http.Client,
	leader int,
	client *clusterfs.Client,
	rollout *metaInitializationTransitionRollout,
	dataNodes []*metaFirstStartServingProcess,
	dataSpecs []metaFirstStartServingSpec,
) {
	t.Helper()
	if len(nodes) != 3 || len(specs) != 3 || len(ids) != 3 || len(addedNodes) == 0 || len(addedNodes) != len(addedSpecs) {
		t.Fatalf("migrated add-voter lane requires the original three processes plus at least one plan-added process: nodes=%d specs=%d ids=%d addedNodes=%d addedSpecs=%d", len(nodes), len(specs), len(ids), len(addedNodes), len(addedSpecs))
	}
	plan, err := hashicorpraft.LoadMembershipPlanFile(planPath)
	if err != nil || plan == nil {
		t.Fatalf("load staged add-voter plan: %v", err)
	}
	allIDs := append([]string(nil), ids...)
	allNodes := append([]*metaFirstStartServingProcess(nil), nodes...)
	for i, spec := range addedSpecs {
		if spec.Label == "" || addedNodes[i] == nil {
			t.Fatalf("plan-added process %d has incomplete spec/node", i)
		}
		allIDs = append(allIDs, spec.Label)
		allNodes = append(allNodes, addedNodes[i])
	}
	allURLs := make([]string, 0, len(allNodes))
	for _, node := range allNodes {
		allURLs = append(allURLs, node.spec.Advertise)
	}
	warmUpBefore := time.Now()
	before := metaMigratedMembershipConfig(t, specs[leader].Advertise, identity, 3)
	if got := memberIDs(before.Members); strings.Join(got, ",") != strings.Join(ids, ",") {
		t.Fatalf("initial committed membership = %v, want bootstrap %v", got, ids)
	}
	addedStatuses := make(map[string]cm.Status, len(addedSpecs))
	addedSnapshotRestarts := make(map[string]bool, len(addedSpecs))
	var added metaAuthorityMembershipResult
	for index, spec := range addedSpecs {
		added = metaMigratedAddVoter(t, specs[leader].Advertise, identity, spec.Label, spec.Config.Consensus.Hashicorp.Advertise)
		want := append([]string(nil), allIDs[:len(ids)+index+1]...)
		sort.Strings(want)
		if got := memberIDs(added.Members); strings.Join(got, ",") != strings.Join(want, ",") {
			t.Fatalf("membership after AddVoter %s = %v, want %v", spec.Label, got, want)
		}
		leaderStatus, err := metaFirstStartServingStatus(httpClient, specs[leader].Advertise)
		if err != nil {
			t.Fatal(err)
		}
		addedStatuses[spec.Label] = waitMetaMigratedAddVoterMember(t, httpClient, addedNodes[index], leaderStatus.Last)
		// An empty-root voter cannot replace its running native engines in
		// place. Its FSM must persist the exact InstallSnapshot cut, return the
		// typed restart signal and let the product supervisor reopen the
		// process; only that startup path installs the native domains. Keep the
		// product log as direct evidence instead of inferring this from applied
		// state.
		productLog, err := os.ReadFile(addedNodes[index].logPath)
		if err != nil {
			t.Fatalf("read %s product log: %v", spec.Label, err)
		}
		restarted := strings.Contains(string(productLog), "compactfs Meta runtime snapshot restart attempt=")
		if !restarted {
			t.Fatalf("%s never reported the typed runtime InstallSnapshot restart; log=%s", spec.Label, addedNodes[index].logPath)
		}
		addedSnapshotRestarts[spec.Label] = restarted
	}
	warmPayload := metaRestartPayload("migrated HashiCorp add-voter warm payload", 32<<10)
	writeMetaRestartFile(t, t.Context(), client, "migrated-add-voter.bin", warmPayload)
	readMetaRestartFile(t, t.Context(), client, "migrated-add-voter.bin", warmPayload)
	if err := client.Close(); err != nil {
		t.Fatalf("close warm add-voter client: %v", err)
	}
	warmDuration := time.Since(warmUpBefore)
	warmStatuses := make(map[string]cm.Status, len(allIDs))
	for i, id := range allIDs {
		status, err := metaFirstStartServingStatus(httpClient, allNodes[i].spec.Advertise)
		if err != nil {
			t.Fatalf("warm status %s: %v", id, err)
		}
		warmStatuses[id] = status
	}
	beforeStop := warmStatuses[ids[leader]]
	for _, id := range ids {
		loaded, err := cm.LoadHashiCorpTargetManifest(cm.HashiCorpTargetManifestPath(roots[id]))
		if err != nil || len(loaded.Members) != 3 || loaded.TargetDigest != target.TargetDigest {
			t.Fatalf("mutable target manifest after AddVoter: %s members=%d digest=%q err=%v", id, len(loaded.Members), loaded.TargetDigest, err)
		}
	}

	// Clean product stop, not SIGKILL: each helper closes stdin and requires
	// the real MetaServer.Run supervisor to return and release every listener.
	for i := len(allNodes) - 1; i >= 0; i-- {
		allNodes[i].stop(t)
	}
	restartAt := time.Now()
	coldSpecs := append([]metaFirstStartServingSpec(nil), specs...)
	for _, spec := range addedSpecs {
		// Plan-added members are outside the bootstrap set, so JoinExisting
		// must remain true on every reopen: the plan authorizes an
		// existing-data join, while a missing durable state on first start
		// simply waits for the leader. Clearing the flag would make the adapter
		// reject the non-bootstrap member before it can read its retained Raft
		// log.
		coldCfg := spec.Config
		coldHashicorp := cloneMetaMigratedHashicorpConfig(coldCfg.Consensus.Hashicorp)
		coldHashicorp.JoinExisting = true
		coldCfg.Consensus = &cluster.ConsensusConfig{Version: 1, GroupID: coldCfg.Consensus.GroupID, Generation: coldCfg.Consensus.Generation,
			Engine: "hashicorp-raft", Members: append([]cluster.ConsensusMember(nil), coldCfg.Consensus.Members...), Hashicorp: coldHashicorp}
		spec.Config = coldCfg
		coldSpecs = append(coldSpecs, spec)
	}
	coldNodes := make([]*metaFirstStartServingProcess, len(coldSpecs))
	for i, spec := range coldSpecs {
		coldNodes[i] = startMetaFirstStartServingProcess(t, root, spec)
	}
	coldLeader, coldStatus := waitMetaFirstStartServingLeader(t, httpClient, coldNodes, beforeStop.Last, true, beforeStop.Term)
	coldMembership := metaMigratedMembershipConfig(t, coldSpecs[coldLeader].Advertise, identity, len(allIDs))
	if got := memberIDs(coldMembership.Members); strings.Join(got, ",") != strings.Join(allIDs, ",") {
		t.Fatalf("cold-restarted committed membership = %v, want %v", got, allIDs)
	}
	coldAddresses := make([]string, 0, len(allURLs))
	for _, address := range allURLs {
		coldAddresses = append(coldAddresses, strings.TrimPrefix(address, "http://"))
	}
	clientIdentity := identity
	clientIdentity.AccessKeyID, clientIdentity.SecretAccessKey = "client", identity.Identities["client"].SecretAccessKey
	coldClient := dialMetaFilesClient(t, t.Context(), coldAddresses, httpClient, clientIdentity)
	coldPayload := metaRestartPayload("migrated HashiCorp add-voter cold restart", 32<<10)
	writeMetaRestartFile(t, t.Context(), coldClient, "migrated-add-voter-cold.bin", coldPayload)
	readMetaRestartFile(t, t.Context(), coldClient, "migrated-add-voter-cold.bin", coldPayload)
	readMetaRestartFile(t, t.Context(), coldClient, "migrated-add-voter.bin", warmPayload)
	if err := coldClient.Close(); err != nil {
		t.Fatalf("close cold add-voter client: %v", err)
	}
	// File mutations can leave different members at different applied cuts even
	// after the client has completed its writes. Wait for all cold members to
	// report the same quiescent application cut before stopping them and
	// opening their native databases, otherwise a follower that catches up
	// later can legitimately have a newer native watermark than the leader
	// status sampled here.
	coldLeader, coldStatus = waitMetaFirstStartServingLeader(t, httpClient, coldNodes, 0, true, 0)
	coldDuration := time.Since(restartAt)
	coldStatuses := make(map[string]cm.Status, len(allIDs))
	for i, id := range allIDs {
		status, err := metaFirstStartServingStatus(httpClient, coldSpecs[i].Advertise)
		if err != nil {
			t.Fatalf("cold status %s: %v", id, err)
		}
		coldStatuses[id] = status
		if status.NodeID != id || status.Pending || status.Last != status.Committed || status.Committed != status.Applied {
			t.Fatalf("cold member %s has unstable applied status: %+v", id, status)
		}
	}
	// Every cold member, including every plan-added voter, must have applied
	// the same three native domains. Each new member's namespace database must
	// be bound to the local placement identity and its replicated sequence must
	// equal the committed namespace watermark; this is the exact state that
	// previously made a new voter fail the first service open as leader.
	leaderApplied := coldStatuses[allIDs[coldLeader]].DomainApplied
	for id, status := range coldStatuses {
		if !reflect.DeepEqual(status.DomainApplied, leaderApplied) {
			t.Fatalf("cold member %s domain applied=%v, want leader %v", id, status.DomainApplied, leaderApplied)
		}
	}
	// Clean-stop all cold-started processes before opening their native files;
	// bbolt holds an exclusive lock while the product process lives.
	for _, node := range coldNodes {
		node.stop(t)
	}
	nativeRoots := make(map[string]string, len(allIDs))
	for _, id := range allIDs {
		nativeRoots[id] = filepath.Join(root, id, "native")
	}
	targetPlacementIdentity := ""
	for _, id := range allIDs {
		namespacePath := filepath.Join(nativeRoots[id], "namespace.db")
		placementPath := filepath.Join(nativeRoots[id], "placement.db")
		namespace, err := meta.OpenReadOnly(meta.Options{Path: namespacePath, Engine: meta.EngineBolt})
		if err != nil {
			t.Fatalf("open cold %s namespace: %v", id, err)
		}
		namespaceIdentity, identityFound, identityErr := meta.ReadBackendIdentity(t.Context(), namespace)
		namespaceApplied, sequenceErr := meta.ReadReplicatedSequence(t.Context(), namespace, "namespace")
		closeErr := namespace.Close()
		if err := errors.Join(identityErr, sequenceErr, closeErr); err != nil {
			t.Fatalf("inspect cold %s namespace: %v", id, err)
		}
		placement, err := clusterstore.CheckSnapshot(t.Context(), placementPath, metaPlacementSnapshotLimits())
		if err != nil {
			t.Fatalf("inspect cold %s placement: %v", id, err)
		}
		if !identityFound || namespaceIdentity == "" || namespaceIdentity != placement.StorageIdentity {
			t.Fatalf("cold %s namespace backend identity=%q found=%v, placement identity=%q", id, namespaceIdentity, identityFound, placement.StorageIdentity)
		}
		if targetPlacementIdentity == "" {
			targetPlacementIdentity = placement.StorageIdentity
		} else if placement.StorageIdentity != targetPlacementIdentity {
			t.Fatalf("cold %s placement identity=%q, want shared target identity %q", id, placement.StorageIdentity, targetPlacementIdentity)
		}
		if namespaceApplied != leaderApplied["namespace"] || placement.AppliedSequence != leaderApplied["placement"] {
			t.Fatalf("cold %s native namespace=%d placement=%d, want %d/%d",
				id, namespaceApplied, placement.AppliedSequence, leaderApplied["namespace"], leaderApplied["placement"])
		}
	}
	for _, id := range allIDs[len(ids):] {
		if _, err := os.Lstat(cm.HashiCorpTargetManifestPath(filepath.Join(root, id, "authority"))); !os.IsNotExist(err) {
			t.Fatalf("plan-added member %s unexpectedly acquired an immutable target manifest: %v", id, err)
		}
	}
	for _, id := range ids {
		loaded, err := cm.LoadHashiCorpTargetManifest(cm.HashiCorpTargetManifestPath(roots[id]))
		if err != nil || len(loaded.Members) != 3 || loaded.TargetDigest != target.TargetDigest {
			t.Fatalf("cold target manifest changed: %s members=%d digest=%q err=%v", id, len(loaded.Members), loaded.TargetDigest, err)
		}
	}
	warmPayloadSum := sha256.Sum256(warmPayload)
	coldPayloadSum := sha256.Sum256(coldPayload)
	evidence := struct {
		Version                int                  `json:"version"`
		Kind                   string               `json:"kind"`
		SameHostLoopback       bool                 `json:"same_host_loopback"`
		StartedRollback        bool                 `json:"started_rollback"`
		CrossHost              bool                 `json:"cross_host"`
		PowerLoss              bool                 `json:"power_loss"`
		FormalPerformance      bool                 `json:"formal_performance"`
		TargetMemberIDs        []string             `json:"target_member_ids"`
		BootstrapIDs           []string             `json:"bootstrap_ids"`
		PlanRevision           uint64               `json:"plan_revision"`
		PlanDigest             string               `json:"plan_digest"`
		PlanMemberIDs          []string             `json:"plan_member_ids"`
		InitialMembershipIDs   []string             `json:"initial_membership_ids"`
		AddedMembershipIDs     []string             `json:"added_membership_ids"`
		ColdMembershipIDs      []string             `json:"cold_membership_ids"`
		WarmPayloadSHA256      string               `json:"warm_payload_sha256"`
		ColdPayloadSHA256      string               `json:"cold_payload_sha256"`
		WarmAddDuration        string               `json:"warm_add_duration"`
		ColdRestartDuration    string               `json:"cold_restart_duration"`
		WarmStatuses           map[string]cm.Status `json:"warm_statuses"`
		ColdStatuses           map[string]cm.Status `json:"cold_statuses"`
		WarmAddedStatuses      map[string]cm.Status `json:"warm_added_statuses"`
		ColdLeader             string               `json:"cold_leader"`
		ColdLeaderStatus       cm.Status            `json:"cold_leader_status"`
		TargetManifestMembers  int                  `json:"target_manifest_members"`
		CleanStopBeforeRestart bool                 `json:"clean_stop_before_restart"`
		AddedSnapshotRestarts  map[string]bool      `json:"added_snapshot_restart_observed"`
	}{1, "meta-migrated-hashicorp-addvoter-clean-cold-restart", true, false, false, false, false,
		ids, memberIDs(bootstrapMembersForEvidence(plan)), plan.Revision, plan.Digest, memberPlanIDs(plan.Members),
		memberIDs(before.Members), memberIDs(added.Members), memberIDs(coldMembership.Members),
		hex.EncodeToString(warmPayloadSum[:]), hex.EncodeToString(coldPayloadSum[:]), warmDuration.String(), coldDuration.String(),
		warmStatuses, coldStatuses, addedStatuses, coldSpecs[coldLeader].Label, coldStatus, len(target.Members), true, addedSnapshotRestarts}
	evidenceRaw, err := json.MarshalIndent(evidence, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	evidencePath := filepath.Join(root, "migrated-addvoter-cold-restart-evidence.json")
	if err := os.WriteFile(evidencePath, evidenceRaw, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Logf("migrated HashiCorp AddVoter warm add=%s cold restart=%s plan=%s members=%v coldLeader=%s evidence=%s; same-host loopback only, not cross-host/power-loss",
		warmDuration, coldDuration, plan.Digest, allIDs, coldSpecs[coldLeader].Label, evidencePath)
	for _, node := range coldNodes {
		node.stop(t)
	}
	if os.Getenv(metaMigratedStartedRollbackEnv) == "1" {
		// The full started-rollback lane needs the same real process set running
		// again after the cold-restart proof above stopped them to inspect their
		// native files. This restart is still part of the already-required
		// AddVoter -> cold restart -> started-rollback flow.
		finalSpecs := append([]metaFirstStartServingSpec(nil), coldSpecs...)
		for i := range finalSpecs {
			finalSpecs[i].TargetStop = true
			finalSpecs[i].AuthorityDirectory = filepath.Join(root, finalSpecs[i].Label, "authority")
		}
		finalNodes := make([]*metaFirstStartServingProcess, len(finalSpecs))
		for i, spec := range finalSpecs {
			finalNodes[i] = startMetaFirstStartServingProcess(t, root, spec)
		}
		finalLeader, finalStatus := waitMetaFirstStartServingLeader(t, httpClient, finalNodes, coldStatus.Last, true, coldStatus.Term)
		runMetaMigratedStartedRollbackLifecycle(t, root, rollout, finalNodes, finalSpecs, dataNodes, dataSpecs, allIDs, roots, identity, finalLeader, finalStatus, httpClient, fence, planPath)
	}
}

// bootstrapMembersForEvidence reconstructs the original three IDs from a plan
// without claiming the plan's bootstrap hash proves a live process set.
func bootstrapMembersForEvidence(plan *hashicorpraft.MembershipPlan) []hashicorpraft.Member {
	if plan == nil {
		return nil
	}
	ids := make([]string, 0, 3)
	for _, id := range []string{"meta-1", "meta-2", "meta-3"} {
		if _, ok := plan.EffectiveMember(id); ok {
			ids = append(ids, id)
		}
	}
	members := make([]hashicorpraft.Member, 0, len(ids))
	for _, id := range ids {
		member, _ := plan.EffectiveMember(id)
		members = append(members, hashicorpraft.Member{ID: member.ID, Address: member.Address})
	}
	return members
}
