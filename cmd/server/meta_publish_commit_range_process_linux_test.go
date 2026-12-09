//go:build linux

package server

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterfs "github.com/lfhy/compactfs/fs/cluster/files"
	weightedraft "github.com/lfhy/compactfs/utils/raft"
	bolt "go.etcd.io/bbolt"
)

// TestMetaDirectPublishCommitPendingRangeSurvivesLeaderKill closes the last
// non-external direct/session gate: a real direct writer has uploaded all three
// RF3 replicas and holds verified receipts. While both follower Meta processes
// are quorum-held, its direct.publish_commit appends a placement+namespace
// range that cannot commit. The leader is then SIGKILLed. The replacement must
// truncate the uncommitted range, reject the old session/handle/lease, keep the
// committed baseline mapping readable, and allow a fresh writer to commit.
//
// The test uses the real product ELF and three real Data processes. Blocking
// both follower relays is test-scoped quorum isolation, not a cross-host or
// power-loss qualification.
func TestMetaDirectPublishCommitPendingRangeSurvivesLeaderKill(t *testing.T) {
	binary := os.Getenv("CPFS_META_RESTART_BINARY")
	if binary == "" {
		t.Skip("set CPFS_META_RESTART_BINARY to an already built product compactfs binary")
	}
	binary, err := filepath.Abs(binary)
	if err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(binary)
	if err != nil {
		t.Fatalf("stat product binary: %v", err)
	}
	if !info.Mode().IsRegular() || info.Mode().Perm()&0o111 == 0 {
		t.Fatalf("product binary is not an executable regular file: %s", binary)
	}
	workRoot := os.Getenv("CPFS_META_RESTART_WORK_ROOT")
	if workRoot == "" {
		workRoot = "/srv/compactfs-xfs/disk4"
	}
	if err := os.MkdirAll(workRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	root, err := os.MkdirTemp(workRoot, "compactfs-pending-range-")
	if err != nil {
		t.Fatal(err)
	}
	temp := filepath.Join(root, "tmp")
	if err := os.Mkdir(temp, 0o700); err != nil {
		t.Fatal(err)
	}
	keep := os.Getenv("CPFS_META_RESTART_KEEP") == "1"
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	var processes []*metaRestartProcess
	var relays []*metaPartitionRelay
	var appendRelays []*appendFilterRelay
	t.Cleanup(func() {
		for i := len(processes) - 1; i >= 0; i-- {
			processes[i].terminate(t)
		}
		for i := len(appendRelays) - 1; i >= 0; i-- {
			appendRelays[i].Close()
		}
		for i := len(relays) - 1; i >= 0; i-- {
			relays[i].Close()
		}
		if t.Failed() {
			logMetaRestartArtifacts(t, root)
		}
		if t.Failed() || keep {
			t.Logf("retained pending-range artifacts: %s", root)
			return
		}
		if err := os.RemoveAll(root); err != nil {
			t.Errorf("remove pending-range artifacts: %v", err)
		}
	})
	start := func(name string, args ...string) *metaRestartProcess {
		t.Helper()
		process := startMetaRestartProcess(t, root, temp, name, binary, args)
		processes = append(processes, process)
		return process
	}
	reserve := func() string {
		t.Helper()
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		address := listener.Addr().String()
		if err := listener.Close(); err != nil {
			t.Fatal(err)
		}
		return address
	}

	metaInternal := []string{reserve(), reserve(), reserve()}
	dataInternal := []string{reserve(), reserve(), reserve()}
	gatewayInternal := reserve()
	metaRelays := make([]*appendFilterRelay, 3)
	metaAddresses := make([]string, 3)
	metaURLs := make([]string, 3)
	for i, backend := range metaInternal {
		metaRelays[i] = newAppendFilterRelay(t, backend)
		appendRelays = append(appendRelays, metaRelays[i])
		metaAddresses[i] = metaRelays[i].Address()
		metaURLs[i] = "http://" + metaAddresses[i]
	}
	dataRelays := make([]*metaPartitionRelay, 3)
	dataURLs := make([]string, 3)
	for i, backend := range dataInternal {
		dataRelays[i] = newMetaPartitionRelay(t, backend)
		relays = append(relays, dataRelays[i])
		dataURLs[i] = "http://" + dataRelays[i].Address()
	}
	gatewayURL := "http://" + gatewayInternal

	credentials := filepath.Join(root, "credentials")
	emptyConfig := filepath.Join(root, "empty.toml")
	if err := os.WriteFile(emptyConfig, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	specs := make([]string, 3)
	for i := range specs {
		priority := 100 - i*20
		if i == 2 {
			priority = 0
		}
		specs[i] = fmt.Sprintf("meta-%d@%s@1@%d", i+1, metaURLs[i], priority)
	}
	initResult := runMetaRestartCLI(t, ctx, root, temp, "init", binary,
		"server", "init", "--directory", credentials, "--data-nodes", "3", "--compute-nodes", "0",
		"--meta-server", metaURLs[0], "--meta-raft-members", strings.Join(specs, ","))
	t.Logf("server init: %s", strings.TrimSpace(string(initResult.stdout)))
	load := func(name string) cluster.Config {
		t.Helper()
		cfg, err := cluster.LoadConfig(filepath.Join(credentials, name+".json"))
		if err != nil {
			t.Fatal(err)
		}
		return cfg
	}
	identity := load("client")

	metaProcesses := make([]*metaRestartProcess, 3)
	for i := range metaProcesses {
		name := fmt.Sprintf("meta-%d", i+1)
		state := filepath.Join(root, name)
		metaProcesses[i] = start(name,
			"server", "meta", "-c", emptyConfig, "--cluster-config", filepath.Join(credentials, name+".json"),
			"--listen", metaInternal[i], "--advertise", metaURLs[i],
			"--metadata", filepath.Join(state, "namespace.db"),
			"--cluster-index", filepath.Join(state, "placement.db"),
			"--authority-directory", filepath.Join(state, "authority"),
			"--cache", "", "--writeback=false", "--metadata-backup=false",
			"--codec", "raw", "--worker-mode", "local", "--chunk-size", "64KiB",
			"--sync-mode", "backend", "--maintenance-interval", "0", "--external-auth=false",
			"--gw", gatewayURL)
	}
	dataProcesses := make([]*metaRestartProcess, 3)
	for i := range dataProcesses {
		name := fmt.Sprintf("data-%d", i+1)
		dataProcesses[i] = start(name,
			"server", "data", "-c", emptyConfig, "--cluster-config", filepath.Join(credentials, name+".json"),
			"--listen", dataInternal[i], "--advertise", dataURLs[i],
			"--directory", filepath.Join(root, name), "--heartbeat", "100ms", "--request-timeout", "30s",
			"--meta-server", metaURLs[0])
	}
	clientHTTP := &http.Client{Transport: metaRestartTransport(), Timeout: 2 * time.Second}
	defer clientHTTP.CloseIdleConnections()
	for i := range dataProcesses {
		waitMetaRestartProcessHealth(t, ctx, "http://"+dataInternal[i], dataProcesses[i])
	}
	leader := waitMetaRuntimeLeader(t, ctx, metaAddresses, metaProcesses, clientHTTP)
	t.Logf("initial leader meta-%d term=%d", leader.index+1, leader.status.Term)

	dial := func(endpoint string) *clusterfs.Client {
		t.Helper()
		dialCtx, stop := context.WithTimeout(ctx, 10*time.Second)
		defer stop()
		client, err := clusterfs.Dial(dialCtx, clusterfs.ClientConfig{
			Server: endpoint, DataRoute: "direct", HTTPClient: clientHTTP,
			ClusterID: identity.ClusterID, NodeID: identity.MetaNodeID,
			AccessKeyID: identity.AccessKeyID, SecretAccessKey: identity.SecretAccessKey,
		})
		if err != nil {
			t.Fatalf("dial client through %s: %v", endpoint, err)
		}
		return client
	}
	baseline := metaRestartPayload("pending-range baseline", 64<<10)
	client := dial(metaURLs[leader.index])
	writeMetaRestartFile(t, ctx, client, "pending-range-baseline.bin", baseline)
	readMetaRestartFile(t, ctx, client, "pending-range-baseline.bin", baseline)
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}

	// This helper performs direct.begin -> prepare -> three RF3 puts and stops:
	// no placement record and no namespace mapping exist yet. objectID,
	// receipts and the raw chunk hash are retained for the combined
	// direct.publish_commit range that must remain uncommitted.
	paused := preparePendingRangeWriter(t, ctx, metaURLs[leader.index], credentials, root, clientHTTP,
		"pending-range.bin", "pending-range")
	if paused.objectID == "" || paused.published.Hash == "" || len(paused.receipts) != 3 {
		t.Fatalf("paused writer lacks exact object/hash/receipts: object=%q hash=%q receipts=%d",
			paused.objectID, paused.published.Hash, len(paused.receipts))
	}
	before, err := readMetaRuntimeStatus(ctx, metaURLs[leader.index], clientHTTP)
	if err != nil {
		t.Fatalf("leader status before quorum hold: %v", err)
	}
	if before.Role != cm.Leader || !before.Active || before.Last != before.Committed {
		t.Fatalf("leader must be stable and active before quorum hold: %+v", before)
	}

	oldLeader := leader.index
	followers := make([]int, 0, 2)
	for i := range metaProcesses {
		if i != oldLeader {
			followers = append(followers, i)
		}
	}
	// Each follower relay inspects only the leader's Raft append frames. The
	// placement/namespace commands bind the chunk's raw hash, not the prepared
	// object ID. An append carrying that hash is swallowed after the leader has
	// durably persisted it locally; heartbeats and read barriers continue, so
	// neither follower leaves the leader's term before the SIGKILL.
	for _, index := range followers {
		metaRelays[index].DropObject(paused.published.Hash)
	}
	defer func() {
		for _, index := range followers {
			metaRelays[index].DropObject("")
		}
	}()

	request := paused.request
	request.ObjectID, request.Receipts = paused.objectID, paused.receipts
	// direct.publish_commit is the pre-reference form; the nonzero reference
	// belongs only to the later direct.commit/native-admission probes.
	request.Reference = chunk.Ref{}
	callCtx, stopCall := context.WithTimeout(ctx, 10*time.Second)
	defer stopCall()
	callResult := make(chan error, 1)
	go func() {
		_, err := hashicorpWriterCall(callCtx, paused.rpc, "direct.publish_commit", request)
		callResult <- err
	}()

	// Wait until a follower relay has observed and swallowed the exact append
	// that binds this object. Reaching that frame proves the batch committer has
	// already persisted the complete range locally; the follower never saw it,
	// so the range cannot commit and the followers remain in the old term until
	// the immediate SIGKILL.
	select {
	case <-metaRelays[followers[0]].RangeSeen():
	case <-metaRelays[followers[1]].RangeSeen():
	case err := <-callResult:
		t.Fatalf("publish_commit returned before the object-bound append appeared: %v; relay1=%s relay2=%s; before=%+v",
			err, metaRelays[followers[0]].Diag(), metaRelays[followers[1]].Diag(), before)
	case <-time.After(5 * time.Second):
		t.Fatalf("no object-bound Raft append reached either follower relay: relay1=%s relay2=%s; before=%+v",
			metaRelays[followers[0]].Diag(), metaRelays[followers[1]].Diag(), before)
	}

	// The range is durable only in the leader's log. Kill it before either
	// follower is allowed to acknowledge or campaign. The replacement can only
	// expose the committed prefix; the pending range must be discarded.
	metaProcesses[oldLeader].killNine(t)
	for _, index := range followers {
		metaRelays[index].DropObject("")
	}
	leaderRaftDB := filepath.Join(root, fmt.Sprintf("meta-%d", oldLeader+1), "authority", "raft", "weighted-raft.db")
	var pending []pendingRaftCommand
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		commands, inspectErr := inspectPendingRaftCommands(leaderRaftDB, before.Last)
		if inspectErr == nil && len(commands) > 0 {
			pending = commands
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if len(pending) == 0 {
		t.Fatalf("leader did not retain the uncommitted publish_commit range: before=%+v", before)
	}
	if len(pending) < 2 || len(pending) > 3 {
		t.Fatalf("pending publish_commit range has unexpected command count %d: %+v", len(pending), pending)
	}
	for i, command := range pending {
		if command.Entry.Sequence != before.Last+1+uint64(i) {
			t.Fatalf("pending range sequence %d is not contiguous from applied cut %d: %+v", command.Entry.Sequence, before.Last, pending)
		}
	}
	objectBound := false
	namespaceBound := false
	for _, command := range pending {
		if !pendingCommandBindsHash(command.Entry, paused.published.Hash) {
			continue
		}
		switch command.Entry.Domain {
		case "placement":
			objectBound = true
		case "namespace":
			namespaceBound = true
		}
	}
	if !objectBound || !namespaceBound {
		t.Fatalf("pending range does not bind both placement and namespace to uploaded hash %q: %+v", paused.published.Hash, pending)
	}
	t.Logf("publish_commit range is durable in the killed leader's Raft log but uncommitted: before=%+v pending=[%s]", before, pendingRaftSummary(pending))

	select {
	case err := <-callResult:
		if err == nil {
			t.Fatal("publish_commit unexpectedly succeeded after the leader was killed")
		}
		t.Logf("awaiting publish_commit observed leader loss: %v", err)
	case <-time.After(2 * time.Second):
		t.Log("publish_commit call is still awaiting its context after leader loss")
	}
	newLeader := waitMetaRuntimeLeaderExcept(t, ctx, metaAddresses, metaProcesses, clientHTTP, oldLeader)
	waitMetaRestartProcessHealth(t, ctx, metaURLs[newLeader.index], metaProcesses[newLeader.index])
	after, err := readMetaRuntimeStatus(ctx, metaURLs[newLeader.index], clientHTTP)
	if err != nil {
		t.Fatalf("replacement status: %v", err)
	}
	t.Logf("replacement leader meta-%d term=%d last=%d committed=%d applied=%d", newLeader.index+1, after.Term, after.Last, after.Committed, after.Applied)
	// A new term may append its activation fence, so Last/Committed/Applied can
	// advance. The committed baseline prefix must never shrink, and no new
	// command is allowed to carry the dropped publication's hash.
	if after.Last < before.Last || after.Committed < before.Committed || after.Applied < before.Applied ||
		after.Committed > after.Last || after.Applied > after.Committed {
		t.Fatalf("replacement exposed a regressed or inconsistent authority cut: before=%+v after=%+v", before, after)
	}
	replacementRaftDB := filepath.Join(root, fmt.Sprintf("meta-%d", newLeader.index+1), "authority", "raft", "weighted-raft.db")
	var replacementCommands []pendingRaftCommand
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		commands, inspectErr := inspectPendingRaftCommands(replacementRaftDB, before.Last)
		if inspectErr == nil {
			replacementCommands = commands
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if replacementCommands == nil {
		t.Fatalf("inspect replacement Raft log: no stable copy of %s", replacementRaftDB)
	}
	for _, command := range replacementCommands {
		if pendingCommandBindsHash(command.Entry, paused.published.Hash) {
			t.Fatalf("replacement retained the old uncommitted range: %+v", command)
		}
	}

	// assertOldSessionFenced first proves the committed baseline mapping is
	// still byte-identical and that the old session/handle/lease cannot publish
	// through the replacement. assertReplacement then proves a fresh writer can
	// acquire the same range before the old lease expiry and commit/read back.
	paused.assertOldSessionFenced(t, ctx, metaURLs[newLeader.index])
	paused.assertReplacement(t, ctx, metaURLs[newLeader.index])

	evidence := map[string]any{
		"old_leader": oldLeader + 1, "new_leader": newLeader.index + 1,
		"before": before, "pending_raft": pending, "replacement": after,
		"old_session": paused.record.SessionID, "old_lease": paused.record.ID,
		"object_id": paused.objectID, "chunk_hash": paused.published.Hash, "receipts": len(paused.receipts),
	}
	raw, err := json.MarshalIndent(evidence, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "pending-range-evidence.json"), append(raw, '\n'), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Logf("pending range discarded across leader kill; old session fenced, baseline preserved, replacement readback verified")
}

// preparePendingRangeWriter is the paused-writer variant for the combined
// direct.publish_commit path: it performs begin/prepare/three RF3 PUTs and
// keeps the verified receipts, but deliberately never calls direct.publish.
// The placement record therefore does not exist yet, so the later commit's
// ordered Authority range must carry placement, namespace and lease release.
func preparePendingRangeWriter(t *testing.T, ctx context.Context, endpoint, credentials, root string, httpClient *http.Client, name, label string) *hashicorpPausedWriter {
	t.Helper()
	load := func(name string) cluster.Config {
		config, err := cluster.LoadConfig(filepath.Join(credentials, name+".json"))
		if err != nil {
			t.Fatal(err)
		}
		return config
	}
	p := &hashicorpPausedWriter{identity: load("client"), admin: load("admin"), meta: load("meta-1"), http: httpClient, root: root,
		name: name, baseline: metaRestartPayload(label+"-baseline", 4096), paused: metaRestartPayload(label+"-uncommitted", 4096)}
	client := p.filesClient(t, ctx, endpoint)
	writeMetaRestartFile(t, ctx, client, p.name, p.baseline)
	entry, err := client.Lookup(ctx, 1, p.name)
	if err != nil {
		t.Fatal(err)
	}
	p.inode = entry.Inode
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	rpc, request := p.openWriter(t, ctx, endpoint)
	plan, objectID, receipts, ref := p.uploadPrepared(t, ctx, rpc, request, p.paused)
	p.published = ref
	p.rpc = rpc
	p.request = request
	p.request.Size = int64(len(p.paused))
	p.request.Lease, p.request.LeaseEpoch, p.request.LeaseFence = plan.ID, plan.LeaseEpoch, plan.LeaseFence
	p.request.Descriptor, p.request.Reference = nil, chunk.Ref{}
	p.request.ObjectID, p.request.Receipts = objectID, receipts
	p.before = p.list(t, ctx, endpoint, request.Session)
	if len(p.before.Leases) != 1 {
		t.Fatalf("pending-range writer must have exactly one durable lease: %+v", p.before)
	}
	p.record = p.before.Leases[0]
	r := p.record
	if r.ID != plan.ID || r.Epoch != plan.LeaseEpoch || r.Fence != plan.LeaseFence || p.before.Fence != r.Fence ||
		r.NamespaceID != p.identity.NamespaceID || r.FileID != p.inode || r.WriterID != "client" || r.SessionID != request.Session ||
		r.HandleID != request.Handle || r.Start != 0 || r.End != int64(len(p.paused)) || r.Exclusive || !r.Expires.Equal(plan.Expires) {
		t.Fatalf("pending-range plan and durable token disagree: plan=%+v record=%+v list=%+v", plan, r, p.before)
	}
	if time.Until(r.Expires) < 15*time.Second {
		t.Fatalf("pending-range token has insufficient time: expires=%s remaining=%v", r.Expires, time.Until(r.Expires))
	}
	p.evidence(t, "paused-writer-before.json", p.before)
	client = p.filesClient(t, ctx, endpoint)
	readMetaRestartFile(t, ctx, client, p.name, p.baseline)
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	t.Logf("pending-range writer: inode=%d record=%+v object=%s hash=%s receipts=%d; placement and namespace still absent",
		p.inode, r, objectID, ref.Hash, len(receipts))
	return p
}

// pendingRaftCommand is one Authority command that is durable in a Meta
// process's weighted Raft log but not yet part of the applied journal cut.
type pendingRaftCommand struct {
	Index uint64   `json:"index"`
	Term  uint64   `json:"term"`
	Entry cm.Entry `json:"entry"`
}

func pendingRaftSummary(pending []pendingRaftCommand) string {
	parts := make([]string, len(pending))
	for i, command := range pending {
		parts[i] = fmt.Sprintf("raft=%d seq=%d term=%d domain=%s bytes=%d",
			command.Index, command.Entry.Sequence, command.Term, command.Entry.Domain, len(command.Entry.Payload))
	}
	return strings.Join(parts, "; ")
}

// inspectPendingRaftCommands copies the live bbolt file before opening it, so
// the product process keeps its exclusive lock. bbolt writes copied pages and
// atomically flips a meta page, but a live copy can still catch a partially
// written page; callers retry rather than treating a transient parse error as
// evidence.
func inspectPendingRaftCommands(path string, after uint64) ([]pendingRaftCommand, error) {
	entries, err := readWeightedRaftLogCopy(path)
	if err != nil {
		return nil, err
	}
	var pending []pendingRaftCommand
	for _, wire := range entries {
		if wire.Kind != "command" {
			continue
		}
		var command cm.Entry
		if err := json.Unmarshal(wire.Data, &command); err != nil {
			return nil, fmt.Errorf("decode raft command index %d: %w", wire.Index, err)
		}
		if command.Sequence <= after {
			continue
		}
		pending = append(pending, pendingRaftCommand{Index: wire.Index, Term: wire.Term, Entry: command})
	}
	return pending, nil
}

// pendingCommandBindsHash checks both the placement command's plaintext
// descriptor and the namespace batch's base64-encoded operation values. The
// namespace payload never contains the raw hash as literal JSON text.
func pendingCommandBindsHash(command cm.Entry, hash string) bool {
	if hash == "" {
		return false
	}
	if bytes.Contains(command.Payload, []byte(hash)) {
		return true
	}
	var payload struct {
		Operations []struct {
			Value []byte `json:"value"`
		} `json:"operations"`
	}
	if err := json.Unmarshal(command.Payload, &payload); err != nil {
		return false
	}
	for _, operation := range payload.Operations {
		if bytes.Contains(operation.Value, []byte(hash)) {
			return true
		}
	}
	return false
}

func readWeightedRaftLogCopy(path string) ([]weightedraft.Entry, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	if len(raw) == 0 {
		return nil, fmt.Errorf("empty weighted Raft database %s", path)
	}
	copyPath := fmt.Sprintf("%s.inspect-%d", path, time.Now().UnixNano())
	if err := os.WriteFile(copyPath, raw, 0o600); err != nil {
		return nil, err
	}
	defer os.Remove(copyPath)
	db, err := bolt.Open(copyPath, 0o600, &bolt.Options{ReadOnly: true, Timeout: time.Second})
	if err != nil {
		return nil, err
	}
	defer db.Close()
	var entries []weightedraft.Entry
	err = db.View(func(tx *bolt.Tx) error {
		bucket := tx.Bucket([]byte("weighted-raft-log-v1"))
		if bucket == nil {
			return errors.New("weighted Raft command bucket is missing")
		}
		return bucket.ForEach(func(_, value []byte) error {
			var entry weightedraft.Entry
			if err := json.Unmarshal(value, &entry); err != nil {
				return err
			}
			entries = append(entries, entry)
			return nil
		})
	})
	if err != nil {
		return nil, err
	}
	return entries, nil
}

// appendFilterRelay is a real loopback TCP/HTTP relay for the product Meta
// endpoints. It can drop only weighted-Raft append requests, leaving read
// barriers and data-node registration intact. Unlike an injected transport it
// never enters the product process; both sides still speak their ordinary
// authenticated HTTP protocol to a real listener.
type appendFilterRelay struct {
	listener net.Listener
	backend  string
	dropID   atomic.Value // string chunk hash bound by the target publish range

	mu        sync.Mutex
	conns     map[net.Conn]struct{}
	closed    bool
	rangeSeen chan struct{}
	rangeOnce sync.Once

	frames       atomic.Int64
	raftFrames   atomic.Int64
	appendFrames atomic.Int64
	matched      atomic.Int64
}

func newAppendFilterRelay(t *testing.T, backend string) *appendFilterRelay {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	relay := &appendFilterRelay{listener: listener, backend: backend, conns: make(map[net.Conn]struct{}), rangeSeen: make(chan struct{})}
	go relay.acceptLoop()
	return relay
}

func (r *appendFilterRelay) Address() string { return r.listener.Addr().String() }

// DropObject makes this relay swallow the first (and every) Raft append whose
// placement or namespace command binds key. Heartbeat appends with no entries
// and all other RPC methods continue to flow, so the follower stays in the same
// term until the leader is killed.
func (r *appendFilterRelay) DropObject(key string) { r.dropID.Store(key) }

func (r *appendFilterRelay) RangeSeen() <-chan struct{} { return r.rangeSeen }

func (r *appendFilterRelay) Diag() string {
	return fmt.Sprintf("frames=%d raft=%d append=%d matched=%d",
		r.frames.Load(), r.raftFrames.Load(), r.appendFrames.Load(), r.matched.Load())
}

func (r *appendFilterRelay) Close() {
	r.mu.Lock()
	if r.closed {
		r.mu.Unlock()
		return
	}
	r.closed = true
	_ = r.listener.Close()
	for conn := range r.conns {
		_ = conn.Close()
	}
	r.conns = nil
	r.mu.Unlock()
}

func (r *appendFilterRelay) acceptLoop() {
	for {
		conn, err := r.listener.Accept()
		if err != nil {
			return
		}
		r.mu.Lock()
		if r.closed {
			r.mu.Unlock()
			_ = conn.Close()
			return
		}
		r.conns[conn] = struct{}{}
		r.mu.Unlock()
		go r.handle(conn)
	}
}

func (r *appendFilterRelay) handle(external net.Conn) {
	defer func() {
		_ = external.Close()
		r.mu.Lock()
		delete(r.conns, external)
		r.mu.Unlock()
	}()
	// The product RPC transport is a WebSocket carrying signed JSON RPC frames.
	// Parse the upgrade handshake first, then forward WebSocket frames byte for
	// byte while dropping only a raft operation=append request. That leaves the
	// read barrier, node registration and all other RPC methods untouched.
	externalReader := bufio.NewReaderSize(external, 64<<10)
	request, err := http.ReadRequest(externalReader)
	if err != nil {
		return
	}
	_ = request.Body.Close()
	internal, err := net.DialTimeout("tcp", r.backend, time.Second)
	if err != nil {
		return
	}
	outbound := request.Clone(request.Context())
	outbound.URL.Scheme, outbound.URL.Host, outbound.RequestURI = "", "", ""
	outbound.Body = http.NoBody
	outbound.ContentLength = 0
	if err := outbound.Write(internal); err != nil {
		_ = internal.Close()
		return
	}
	backendReader := bufio.NewReaderSize(internal, 64<<10)
	response, err := http.ReadResponse(backendReader, outbound)
	if err != nil {
		_ = internal.Close()
		return
	}
	if _, err := fmt.Fprintf(external, "HTTP/1.1 %s\r\n", response.Status); err != nil {
		_ = response.Body.Close()
		_ = internal.Close()
		return
	}
	if err := response.Header.Write(external); err != nil {
		_ = response.Body.Close()
		_ = internal.Close()
		return
	}
	if _, err := io.WriteString(external, "\r\n"); err != nil {
		_ = response.Body.Close()
		_ = internal.Close()
		return
	}
	if response.StatusCode != http.StatusSwitchingProtocols {
		_, _ = io.Copy(external, response.Body)
		_ = response.Body.Close()
		_ = internal.Close()
		return
	}
	serverDone := make(chan struct{})
	go func() {
		_, _ = io.Copy(external, backendReader)
		close(serverDone)
	}()
	for {
		raw, text, err := readWebSocketFrame(externalReader)
		if err != nil {
			break
		}
		r.frames.Add(1)
		if r.matchesTargetAppend(text) {
			r.rangeOnce.Do(func() { close(r.rangeSeen) })
			continue
		}
		if _, err := internal.Write(raw); err != nil {
			break
		}
	}
	_ = internal.Close()
	<-serverDone
}

type websocketRPCEnvelope struct {
	Method  string          `json:"method"`
	Payload json.RawMessage `json:"payload"`
}

func (r *appendFilterRelay) matchesTargetAppend(text []byte) bool {
	if len(text) == 0 {
		return false
	}
	target, _ := r.dropID.Load().(string)
	if target == "" {
		return false
	}
	var frame websocketRPCEnvelope
	if err := json.Unmarshal(text, &frame); err != nil || frame.Method != "authority.raft" {
		return false
	}
	r.raftFrames.Add(1)
	var request weightedraft.Request
	if err := json.Unmarshal(frame.Payload, &request); err != nil || request.Operation != "append" || len(request.Entries) == 0 {
		return false
	}
	r.appendFrames.Add(1)
	for _, wire := range request.Entries {
		if wire.Kind != "command" {
			continue
		}
		var command cm.Entry
		if err := json.Unmarshal(wire.Data, &command); err != nil {
			continue
		}
		if bytes.Contains(command.Payload, []byte(target)) {
			r.matched.Add(1)
			return true
		}
	}
	return false
}

// readWebSocketFrame returns the exact client frame bytes for forwarding and an
// unmasked copy of a complete text frame. RPC messages are single-frame text;
// fragmented messages are forwarded without inspection.
func readWebSocketFrame(reader *bufio.Reader) ([]byte, []byte, error) {
	var header [2]byte
	if _, err := io.ReadFull(reader, header[:]); err != nil {
		return nil, nil, err
	}
	fin := header[0]&0x80 != 0
	opcode := header[0] & 0x0f
	masked := header[1]&0x80 != 0
	length := uint64(header[1] & 0x7f)
	raw := append([]byte(nil), header[:]...)
	switch length {
	case 126:
		var extended [2]byte
		if _, err := io.ReadFull(reader, extended[:]); err != nil {
			return nil, nil, err
		}
		length = uint64(binary.BigEndian.Uint16(extended[:]))
		raw = append(raw, extended[:]...)
	case 127:
		var extended [8]byte
		if _, err := io.ReadFull(reader, extended[:]); err != nil {
			return nil, nil, err
		}
		length = binary.BigEndian.Uint64(extended[:])
		raw = append(raw, extended[:]...)
	}
	if length > 64<<20 {
		return nil, nil, errors.New("websocket frame exceeds relay limit")
	}
	var mask [4]byte
	if masked {
		if _, err := io.ReadFull(reader, mask[:]); err != nil {
			return nil, nil, err
		}
		raw = append(raw, mask[:]...)
	}
	payload := make([]byte, length)
	if _, err := io.ReadFull(reader, payload); err != nil {
		return nil, nil, err
	}
	raw = append(raw, payload...)
	if opcode != 0x1 || !fin {
		return raw, nil, nil
	}
	text := append([]byte(nil), payload...)
	if masked {
		for i := range text {
			text[i] ^= mask[i%4]
		}
	}
	return raw, text, nil
}
