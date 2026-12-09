//go:build linux

package server

// R4 closes the last missing lifecycle link after a real started-rollback: the
// stopped HashiCorp control roots are converted back to a fresh weighted group
// with the product reverse operator, their native namespace/placement and
// writerlease domains are replayed into empty stores, the copied Data volumes
// are moved to the next authority epoch through the product gate endpoint, and
// real weighted Meta/Data processes serve the pre-cut and post-closed bytes.
// Every member prepares from its own durable Authority export, so the test also
// proves that the three stopped members describe one identical application
// journal cut. This remains same-host evidence; it is not cross-host,
// power-loss, 24-hour or formal performance qualification.

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	clusterruntime "github.com/lfhy/compactfs/cmd/cluster"
	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterfs "github.com/lfhy/compactfs/fs/cluster/files"
)

const (
	metaStartedRollbackReverseEnv = "COMPACTFS_META_STARTED_ROLLBACK_REVERSE"
	reverseLifecycleIncarnation   = "started-rollback-reverse"
	reverseLifecycleRaftGroup     = "started-rollback-reverse-raft"
	reverseLifecycleMaxDBBytes    = 512 << 20
)

func metaStartedRollbackReverseEnabled() bool {
	return os.Getenv(metaStartedRollbackReverseEnv) == "1"
}

type startedRollbackReverseReplayResult struct {
	Action              string            `json:"action"`
	Mode                string            `json:"mode"`
	AuthoritySource     string            `json:"authority_source"`
	AuthorityDirectory  string            `json:"authority_directory"`
	MetadataPath        string            `json:"metadata"`
	IndexPath           string            `json:"index"`
	ManifestSHA256      string            `json:"manifest_sha256"`
	Cut                 uint64            `json:"cut"`
	HeadHash            string            `json:"head_hash"`
	Expected            map[string]uint64 `json:"expected"`
	Native              map[string]uint64 `json:"native"`
	PersistedNamespace  uint64            `json:"persisted_namespace"`
	PersistedPlacement  uint64            `json:"persisted_placement"`
	ServingStarted      bool              `json:"serving_started"`
	DataReadbackChecked bool              `json:"data_readback_checked"`
}

func runMetaStartedRollbackReverseLifecycle(t *testing.T, root, binary string,
	post *metaStartedRollbackPostClosedProcesses, ids []string, identity cluster.Config,
	adminPath string, adminRPC cluster.RPCClientConfig, httpClient *http.Client,
	preCutReads []metaPostClosedRead) map[string]any {
	t.Helper()
	if post == nil || len(post.Nodes) != len(ids) || len(post.Specs) != len(ids) || len(post.DataNodes) == 0 {
		t.Fatalf("reverse lifecycle fixture mismatch: nodes=%d specs=%d ids=%d data=%d", len(post.Nodes), len(post.Specs), len(ids), len(post.DataNodes))
	}
	if binary == "" {
		t.Fatal("reverse lifecycle requires the product ELF")
	}
	// Stop the post-closed Data first so no object can be written while the
	// HashiCorp Meta members are drained. Both stops are graceful process
	// shutdowns; the reverse operator must then observe a closed cut.
	for _, process := range post.DataNodes {
		process.stop(t)
	}
	for _, process := range post.Nodes {
		process.stop(t)
	}

	reverseRoot := filepath.Join(root, "started-rollback-reverse")
	temp := filepath.Join(reverseRoot, "tmp")
	if err := os.MkdirAll(temp, 0o700); err != nil {
		t.Fatal(err)
	}
	emptyConfig := filepath.Join(reverseRoot, "empty.toml")
	if err := os.WriteFile(emptyConfig, nil, 0o600); err != nil {
		t.Fatal(err)
	}

	// Every member must independently describe the same stable application
	// cut. Reading each control root's own export (instead of reusing one
	// member's file) is what makes the single-chain claim meaningful.
	cuts := make([]cm.HashiCorpReverseCut, len(ids))
	controlDigests := make(map[string]string, len(ids))
	for i, id := range ids {
		authorityRoot := post.Specs[i].AuthorityDirectory
		if authorityRoot == "" {
			t.Fatalf("reverse lifecycle member %s has no control root", id)
		}
		controlDigests[id] = digestControlTree(t, authorityRoot)
		cut, err := inspectStartedRollbackReverseCut(filepath.Join(authorityRoot, "authority.db"))
		if err != nil {
			t.Fatalf("inspect stopped HashiCorp cut for %s: %v", id, err)
		}
		if cut.Last < post.Status.Last {
			t.Fatalf("stopped cut for %s went backwards: %d < live %d", id, cut.Last, post.Status.Last)
		}
		cuts[i] = cut
	}
	for i := 1; i < len(cuts); i++ {
		if cuts[i].ClusterID != cuts[0].ClusterID || cuts[i].SourceEpoch != cuts[0].SourceEpoch ||
			cuts[i].Last != cuts[0].Last || cuts[i].Applied != cuts[0].Applied ||
			cuts[i].HeadHash != cuts[0].HeadHash || cuts[i].JournalSHA256 != cuts[0].JournalSHA256 ||
			!reflect.DeepEqual(cuts[i].DomainApplied, cuts[0].DomainApplied) {
			t.Fatalf("control members disagree on the stopped cut: %s=%+v first=%+v", ids[i], cuts[i], cuts[0])
		}
	}
	if cuts[0].SourceEpoch == 0 || cuts[0].Last == 0 {
		t.Fatalf("stopped HashiCorp cut is not usable for reverse conversion: %+v", cuts[0])
	}
	newEpoch := cuts[0].SourceEpoch + 1
	members := make([]string, len(ids))
	for i, id := range ids {
		members[i] = fmt.Sprintf("%s:1:100", id)
	}
	memberSpec := strings.Join(members, ",")
	t.Logf("stopped HashiCorp control members agree at cut=%d head=%s epoch=%d domains=%v",
		cuts[0].Last, cuts[0].HeadHash, cuts[0].SourceEpoch, cuts[0].DomainApplied)

	prepared := make([]cm.HashiCorpReverseManifest, len(ids))
	prepareRoot := filepath.Join(reverseRoot, "prepare")
	for i, id := range ids {
		destination := filepath.Join(prepareRoot, id)
		result := runMetaRestartCLI(t, t.Context(), root, temp, "reverse-prepare-"+id, binary,
			"server", "migration-authority-reverse", "prepare", "-c", emptyConfig,
			"--source", filepath.Join(post.Specs[i].AuthorityDirectory, "authority.db"),
			"--destination", destination,
			"--node-id", id, "--peer-node-id", "raft:"+reverseLifecycleRaftGroup,
			"--incarnation", reverseLifecycleIncarnation, "--epoch", fmt.Sprint(newEpoch),
			"--raft-cluster-id", reverseLifecycleRaftGroup, "--members", memberSpec)
		var decoded struct {
			Action         string                      `json:"action"`
			Destination    string                      `json:"destination"`
			ManifestSHA256 string                      `json:"manifest_sha256"`
			Manifest       cm.HashiCorpReverseManifest `json:"manifest"`
		}
		if err := json.Unmarshal(result.stdout, &decoded); err != nil {
			t.Fatalf("decode reverse prepare for %s: %v raw=%s", id, err, result.stdout)
		}
		if decoded.Action != "prepare" || decoded.Manifest.Destination.NodeID != id ||
			decoded.Manifest.Destination.Epoch != newEpoch || decoded.Manifest.Destination.Incarnation != reverseLifecycleIncarnation ||
			decoded.Manifest.Destination.RaftClusterID != reverseLifecycleRaftGroup || decoded.Manifest.Destination.ClusterID != identity.ClusterID {
			t.Fatalf("reverse prepare destination drift for %s: %+v", id, decoded.Manifest.Destination)
		}
		validated, err := cm.ValidatePreparedHashiCorpReverseGenesis(destination)
		if err != nil {
			t.Fatalf("validate reverse prepared genesis for %s: %v", id, err)
		}
		prepared[i] = validated
	}
	for i := 1; i < len(prepared); i++ {
		if prepared[i].Cut.Last != prepared[0].Cut.Last || prepared[i].Cut.HeadHash != prepared[0].Cut.HeadHash ||
			prepared[i].Cut.JournalSHA256 != prepared[0].Cut.JournalSHA256 ||
			!reflect.DeepEqual(prepared[i].Cut.DomainApplied, prepared[0].Cut.DomainApplied) {
			t.Fatalf("prepared genesis cut drift for %s: %+v first=%+v", ids[i], prepared[i].Cut, prepared[0].Cut)
		}
	}

	native := make([]startedRollbackReverseReplayResult, len(ids))
	for i, id := range ids {
		state := filepath.Join(reverseRoot, "state", id)
		if err := os.MkdirAll(state, 0o700); err != nil {
			t.Fatal(err)
		}
		result := runMetaRestartCLI(t, t.Context(), root, temp, "reverse-replay-"+id, binary,
			"server", "migration-authority-reverse", "replay-native", "-c", emptyConfig,
			"--destination", filepath.Join(prepareRoot, id),
			"--authority", filepath.Join(state, "authority"),
			"--metadata", filepath.Join(state, "namespace.db"),
			"--index", filepath.Join(state, "placement.db"))
		if err := json.Unmarshal(result.stdout, &native[i]); err != nil {
			t.Fatalf("decode reverse replay for %s: %v raw=%s", id, err, result.stdout)
		}
		if native[i].Action != "replay-native" || native[i].ServingStarted || native[i].DataReadbackChecked {
			t.Fatalf("reverse replay claimed serving or readback for %s: %+v", id, native[i])
		}
		if native[i].Cut != prepared[i].Cut.Last || native[i].HeadHash != prepared[i].Cut.HeadHash ||
			native[i].ManifestSHA256 != prepared[i].Digest || !reflect.DeepEqual(native[i].Expected, prepared[i].Cut.DomainApplied) ||
			!reflect.DeepEqual(native[i].Native, prepared[i].Cut.DomainApplied) {
			t.Fatalf("reverse replay watermark drift for %s: %+v prepared=%+v", id, native[i], prepared[i].Cut)
		}
		if native[i].PersistedNamespace != prepared[i].Cut.DomainApplied["namespace"] ||
			native[i].PersistedPlacement != prepared[i].Cut.DomainApplied["placement"] {
			t.Fatalf("reverse replay did not persist deterministic native watermarks for %s: %+v", id, native[i])
		}
		if _, err := os.Stat(filepath.Join(state, "namespace.db")); err != nil {
			t.Fatalf("reverse replay for %s did not create native metadata: %v", id, err)
		}
	}

	// Copy every stopped Data root before mutating its authority gate, so the
	// post-closed bytes remain independent evidence and the original volume can
	// be re-hashed at the end.
	dataIDs := make([]string, len(post.DataNodes))
	dataDigests := make(map[string]string, len(post.DataNodes))
	copiedData := make(map[string]string, len(post.DataNodes))
	for i, process := range post.DataNodes {
		id := process.spec.Label
		if id == "" {
			t.Fatalf("post-closed Data process %d has no label", i)
		}
		source := filepath.Join(root, id)
		destination := filepath.Join(reverseRoot, "data", id)
		if err := os.MkdirAll(filepath.Dir(destination), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := copyReverseAuthorityTree(source, destination); err != nil {
			t.Fatalf("copy stopped Data %s: %v", id, err)
		}
		dataIDs[i] = id
		dataDigests[id] = digestControlTree(t, source)
		copiedData[id] = destination
	}

	metaAddresses := make([]string, len(ids))
	metaEndpoints := make([]string, len(ids))
	for i := range ids {
		metaAddresses[i] = backupFreeAddress(t)
		metaEndpoints[i] = "http://" + metaAddresses[i]
	}
	dataAddresses := make([]string, len(dataIDs))
	for i := range dataIDs {
		dataAddresses[i] = backupFreeAddress(t)
	}
	configRoot := filepath.Join(reverseRoot, "config")
	if err := os.MkdirAll(configRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	dataConfigs := make([]cluster.Config, len(dataIDs))
	for i, id := range dataIDs {
		cfg := post.DataSpecs[i].Config
		cfg.MetaServer, cfg.MetaServers = metaEndpoints[0], metaEndpoints
		body, err := clusterruntime.MarshalConfig(cfg)
		if err != nil {
			t.Fatalf("marshal reverse Data config %s: %v", id, err)
		}
		path := filepath.Join(configRoot, id+".json")
		if err := os.WriteFile(path, body, 0o600); err != nil {
			t.Fatal(err)
		}
		dataConfigs[i] = cfg
	}
	metaConfigs := make([]cluster.Config, len(ids))
	for i, id := range ids {
		cfg := post.Specs[i].Config
		cfg.AuthEpoch = newEpoch
		cfg.Incarnation = reverseLifecycleIncarnation
		cfg.MetaServer, cfg.MetaServers = metaEndpoints[0], metaEndpoints
		cfg.Consensus = &cluster.ConsensusConfig{Version: 1, GroupID: reverseLifecycleRaftGroup, Engine: "weighted-raft"}
		for j, memberID := range ids {
			cfg.Consensus.Members = append(cfg.Consensus.Members, cluster.ConsensusMember{
				ID: memberID, Endpoint: metaEndpoints[j], Weight: 1, Priority: 100,
			})
		}
		body, err := clusterruntime.MarshalConfig(cfg)
		if err != nil {
			t.Fatalf("marshal reverse Meta config %s: %v", id, err)
		}
		path := filepath.Join(configRoot, id+".json")
		if err := os.WriteFile(path, body, 0o600); err != nil {
			t.Fatal(err)
		}
		metaConfigs[i] = cfg
	}

	var processes []*metaRestartProcess
	t.Cleanup(func() {
		for i := len(processes) - 1; i >= 0; i-- {
			if processes[i] != nil {
				processes[i].terminate(t)
			}
		}
	})
	dataProcesses := make([]*metaRestartProcess, len(dataIDs))
	for i, id := range dataIDs {
		dataProcesses[i] = startMetaRestartProcess(t, root, temp, id+"-reverse", binary, []string{
			"server", "data", "-c", emptyConfig, "--cluster-config", filepath.Join(configRoot, id+".json"),
			"--listen", dataAddresses[i], "--advertise", "http://" + dataAddresses[i],
			"--directory", copiedData[id], "--heartbeat", "100ms", "--request-timeout", "30s",
			"--meta-server", metaEndpoints[0],
		})
		processes = append(processes, dataProcesses[i])
	}
	// Start the reverse weighted Meta members before Data registration can
	// complete, exactly like the copied-cut serving gate: the Data lease is
	// issued by Meta, while the authority gate still has to be advanced from
	// the pre-reverse epoch to the new weighted epoch.
	metaProcesses := make([]*metaRestartProcess, len(ids))
	metaArgs := make([][]string, len(ids))
	for i, id := range ids {
		state := filepath.Join(reverseRoot, "state", id)
		metaArgs[i] = []string{
			"server", "meta", "-c", emptyConfig, "--cluster-config", filepath.Join(configRoot, id+".json"),
			"--listen", metaAddresses[i], "--advertise", metaEndpoints[i],
			"--metadata", filepath.Join(state, "namespace.db"), "--cluster-index", filepath.Join(state, "placement.db"),
			"--authority-directory", filepath.Join(state, "authority"),
			"--cache", "", "--writeback=false", "--metadata-backup=false", "--codec", "raw", "--worker-mode", "local",
			"--chunk-size", "64KiB", "--sync-mode", "backend", "--maintenance-interval", "0", "--external-auth=false",
			"--consensus-engine", "weighted-raft",
		}
		metaProcesses[i] = startMetaRestartProcess(t, root, temp, id+"-reverse", binary, metaArgs[i])
		processes = append(processes, metaProcesses[i])
	}
	clientHTTP := &http.Client{Transport: metaRestartTransport(), Timeout: 5 * time.Second}
	defer clientHTTP.CloseIdleConnections()
	for i, id := range dataIDs {
		waitMetaRestartProcessHealth(t, t.Context(), "http://"+dataAddresses[i], dataProcesses[i])
		keys := dataConfigs[i].OwnKeys
		if keys == nil {
			t.Fatalf("reverse Data config %s has no own keys", id)
		}
		if err := cluster.InstallAuthorityGate(t.Context(), clientHTTP, "http://"+dataAddresses[i], *keys, cluster.AuthorityGateState{
			Version: cluster.ProtocolVersion, ClusterID: identity.ClusterID, NodeID: id,
			Epoch: newEpoch, Incarnation: reverseLifecycleIncarnation,
		}); err != nil {
			t.Fatalf("advance reverse Data gate for %s to epoch %d: %v", id, newEpoch, err)
		}
	}

	leader := waitMetaRuntimeLeader(t, t.Context(), metaAddresses, metaProcesses, clientHTTP)

	files := append([]metaPostClosedRead(nil), preCutReads...)
	files = append(files, metaPostClosedRead{Name: "post-closed-rollback.bin", Payload: metaRestartPayload("post-closed started rollback serving", 16384)})
	clientConfig := clusterfs.ClientConfig{
		Server: leader.endpoint, DataRoute: "direct", HTTPClient: clientHTTP,
		ClusterID: identity.ClusterID, NodeID: identity.MetaNodeID,
		AccessKeyID: "client", SecretAccessKey: identity.Identities["client"].SecretAccessKey,
	}
	client, err := clusterfs.Dial(t.Context(), clientConfig)
	if err != nil {
		t.Fatalf("dial reverse weighted cluster: %v", err)
	}
	defer func() { _ = client.Close() }()
	for _, read := range files {
		readMetaRestartFileEventually(t, t.Context(), client, read.Name, read.Payload, 45*time.Second)
	}
	reverseWriteName := "reverse-weighted-serving.bin"
	reverseWrite := metaRestartPayload("reverse weighted serving write", 16384)
	writeMetaRestartFile(t, t.Context(), client, reverseWriteName, reverseWrite)
	readMetaRestartFile(t, t.Context(), client, reverseWriteName, reverseWrite)

	// Kill the serving coordinator and require the remaining two weighted
	// voters to elect a replacement that still returns the same bytes from the
	// copied Data volumes.
	killed := leader.index
	metaProcesses[killed].killNine(t)
	replacement := startMetaRestartProcess(t, root, temp, ids[killed]+"-reverse-restart", binary, metaArgs[killed])
	processes = append(processes, replacement)
	metaProcesses[killed] = replacement
	leader = waitMetaRuntimeLeader(t, t.Context(), metaAddresses, metaProcesses, clientHTTP)
	_ = client.Close()
	clientConfig.Server = leader.endpoint
	client, err = clusterfs.Dial(t.Context(), clientConfig)
	if err != nil {
		t.Fatalf("dial reverse weighted cluster after leader SIGKILL: %v", err)
	}
	for _, read := range files {
		readMetaRestartFileEventually(t, t.Context(), client, read.Name, read.Payload, 45*time.Second)
	}
	readMetaRestartFile(t, t.Context(), client, reverseWriteName, reverseWrite)

	for id, before := range dataDigests {
		if after := digestControlTree(t, filepath.Join(root, id)); after != before {
			t.Fatalf("reverse lifecycle changed the original stopped Data root %s: %s != %s", id, after, before)
		}
	}
	for i, id := range ids {
		if after := digestControlTree(t, post.Specs[i].AuthorityDirectory); after != controlDigests[id] {
			t.Fatalf("reverse lifecycle changed the stopped HashiCorp control root %s: %s != %s", id, after, controlDigests[id])
		}
	}
	t.Logf("reverse weighted serving read %d files after leader %s SIGKILL: new leader=%s term=%d cut=%d epoch=%d",
		len(files), ids[killed], ids[leader.index], leader.status.Term, leader.status.Last, newEpoch)
	return map[string]any{
		"scope":                  "same-host real product ELF stopped HashiCorp control roots -> per-member reverse prepare -> empty-native replay -> Data gate epoch advance -> weighted Meta/Data serving -> pre-cut and post-closed readback -> leader SIGKILL",
		"source_cut":             cuts[0].Last,
		"source_head_hash":       cuts[0].HeadHash,
		"source_epoch":           cuts[0].SourceEpoch,
		"reverse_epoch":          newEpoch,
		"reverse_incarnation":    reverseLifecycleIncarnation,
		"raft_group":             reverseLifecycleRaftGroup,
		"control_members":        ids,
		"control_digests":        controlDigests,
		"data_members":           dataIDs,
		"data_digests":           dataDigests,
		"domain_applied":         cuts[0].DomainApplied,
		"native":                 native,
		"prepared_manifests":     prepared,
		"files_read":             startedRollbackReverseReadNames(files),
		"reverse_write":          reverseWriteName,
		"leader_after_kill":      ids[leader.index],
		"leader_term_after_kill": leader.status.Term,
		"applied_after_kill":     leader.status.Last,
		"source_bytes_unchanged": true,
		"data_bytes_unchanged":   true,
		"serving_started":        true,
		"data_readback_checked":  true,
	}
}

func inspectStartedRollbackReverseCut(path string) (cm.HashiCorpReverseCut, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return cm.HashiCorpReverseCut{}, err
	}
	if !info.Mode().IsRegular() || info.Size() <= 0 || info.Size() > reverseLifecycleMaxDBBytes {
		return cm.HashiCorpReverseCut{}, fmt.Errorf("authority export %s is not a bounded regular file", path)
	}
	body, err := os.ReadFile(path)
	if err != nil {
		return cm.HashiCorpReverseCut{}, err
	}
	return cm.InspectHashiCorpReverseCut(bytes.NewReader(body))
}

func startedRollbackReverseReadNames(files []metaPostClosedRead) []string {
	names := make([]string, len(files))
	for i := range files {
		names[i] = files[i].Name
	}
	return names
}
