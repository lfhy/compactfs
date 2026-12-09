//go:build linux

package server

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
	clusterfs "github.com/lfhy/compactfs/fs/cluster/files"
)

// TestMetaDeletionFenceReplicatesAcrossProcesses runs the real product Meta
// command as three OS processes behind owned TCP relays and three real Data
// processes. The leader's manual online GC begins the replicated fence while
// every Data inventory call is held open; the test reads the applied fence from
// all three Meta processes and proves a new publication cannot commit. It then
// removes the leader that owns the held sweep, proves the replacement carries
// the same fence and refuses publication, rejoins the old leader as a
// non-leader, and lets the operator end the exact fence. Finally a real online
// GC deletes a crashed writer's published-but-uncommitted RF3 object and
// descriptor on all three Data members while every committed mapping still
// reads back. This is same-host multi-process evidence, not a cross-host or
// power-loss qualification.
func TestMetaDeletionFenceReplicatesAcrossProcesses(t *testing.T) {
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
	root, err := os.MkdirTemp(workRoot, "compactfs-fence-processes-")
	if err != nil {
		t.Fatal(err)
	}
	temp := filepath.Join(root, "tmp")
	if err := os.Mkdir(temp, 0o700); err != nil {
		t.Fatal(err)
	}
	keep := os.Getenv("CPFS_META_RESTART_KEEP") == "1"
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	var processes []*metaRestartProcess
	var relays []*metaPartitionRelay
	t.Cleanup(func() {
		for i := len(processes) - 1; i >= 0; i-- {
			processes[i].terminate(t)
		}
		for i := len(relays) - 1; i >= 0; i-- {
			relays[i].Close()
		}
		if t.Failed() {
			logMetaRestartArtifacts(t, root)
		}
		if t.Failed() || keep {
			t.Logf("retained deletion-fence artifacts: %s", root)
			return
		}
		if err := os.RemoveAll(root); err != nil {
			t.Errorf("remove deletion-fence artifacts: %v", err)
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
	metaRelays := make([]*metaPartitionRelay, 3)
	metaAddresses := make([]string, 3)
	metaURLs := make([]string, 3)
	for i, backend := range metaInternal {
		metaRelays[i] = newMetaPartitionRelay(t, backend)
		relays = append(relays, metaRelays[i])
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
	admin := load("admin")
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
			"--maintenance-gc=true", "--maintenance-gc-grace", "1ms", "--placement-prepare-ttl", "100ms",
			"--gw", gatewayURL)
	}
	dataProcesses := make([]*metaRestartProcess, 3)
	for i := range dataProcesses {
		name := fmt.Sprintf("data-%d", i+1)
		dataProcesses[i] = start(name,
			"server", "data", "-c", emptyConfig, "--cluster-config", filepath.Join(credentials, name+".json"),
			"--listen", dataInternal[i], "--advertise", dataURLs[i],
			"--directory", filepath.Join(root, name), "--heartbeat", "100ms", "--request-timeout", "30s",
			"--protection-ttl", "50ms", "--min-gc-age", "1ms", "--meta-server", metaURLs[0])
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
	baseline := metaRestartPayload("deletion fence baseline", 64<<10)
	client := dial(metaURLs[leader.index])
	writeMetaRestartFile(t, ctx, client, "fence-baseline.bin", baseline)
	readMetaRestartFile(t, ctx, client, "fence-baseline.bin", baseline)
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}

	// W5 composition: a real child writer publishes an RF3 object and its
	// descriptor, leaves the namespace mapping uncommitted, fsyncs the durable
	// witness and SIGKILLs itself. The orphan must survive the whole fenced
	// leader change and then be deleted by a real online GC sweep.
	crashed := prepareHashiCorpPausedCrash(t, root, metaURLs[leader.index], credentials, clientHTTP, "fence-orphan.bin", "fence-orphan")
	orphan := crashed.crashOrphanDescriptor(t)
	dataRoots := make([]string, len(dataProcesses))
	for i := range dataProcesses {
		dataRoots[i] = filepath.Join(root, fmt.Sprintf("data-%d", i+1))
	}
	assertHashiCorpOrphanRetained(t, dataRoots, orphan)

	adminRPC := func(endpoint string) *cluster.RPCClient {
		t.Helper()
		var lastErr error
		for attempt := 0; attempt < 3; attempt++ {
			rpc, err := cluster.DialRPC(ctx, endpoint+"/v1/control", admin.RPCConfig())
			if err == nil {
				return rpc
			}
			lastErr = err
			time.Sleep(50 * time.Millisecond)
		}
		t.Fatalf("dial admin control %s: %v", endpoint, lastErr)
		return nil
	}
	status := func(endpoint string) cm.DeletionFenceAdminResult {
		t.Helper()
		rpc := adminRPC(endpoint)
		defer rpc.Close()
		var result cm.DeletionFenceAdminResult
		callCtx, stop := context.WithTimeout(ctx, 5*time.Second)
		defer stop()
		if err := rpc.Call(callCtx, cm.MethodDeletionFenceStatus, struct{}{}, &result); err != nil {
			t.Fatalf("deletion fence status %s: %v", endpoint, err)
		}
		return result
	}
	endFence := func(endpoint, id string, epoch uint64) cm.DeletionFenceAdminResult {
		t.Helper()
		rpc := adminRPC(endpoint)
		defer rpc.Close()
		var result cm.DeletionFenceAdminResult
		callCtx, stop := context.WithTimeout(ctx, 10*time.Second)
		defer stop()
		if err := rpc.Call(callCtx, cm.MethodDeletionFenceEnd, cm.DeletionFenceEndRequest{ID: id, Epoch: epoch}, &result); err != nil {
			t.Fatalf("deletion fence end %s: %v", endpoint, err)
		}
		return result
	}
	attemptPublication := func(endpoint, name string) error {
		t.Helper()
		blocked := make(chan error, 1)
		go func() {
			client, err := clusterfs.Dial(ctx, clusterfs.ClientConfig{
				Server: endpoint, DataRoute: "direct", HTTPClient: clientHTTP,
				ClusterID: identity.ClusterID, NodeID: identity.MetaNodeID,
				AccessKeyID: identity.AccessKeyID, SecretAccessKey: identity.SecretAccessKey,
			})
			if err != nil {
				blocked <- err
				return
			}
			defer client.Close()
			writeCtx, stop := context.WithTimeout(ctx, 2*time.Second)
			file, err := client.CreateData(writeCtx, 1, name, 0)
			if err != nil {
				stop()
				blocked <- err
				return
			}
			payload := metaRestartPayload(name, 4<<10)
			_, err = file.WriteAt(writeCtx, payload, 0)
			if err == nil {
				err = file.Sync(writeCtx, true)
			}
			closeErr := file.Close(writeCtx)
			stop()
			if err == nil {
				err = closeErr
			}
			blocked <- err
		}()
		select {
		case err := <-blocked:
			return err
		case <-time.After(5 * time.Second):
			t.Fatal("publication attempt did not finish within the bounded window")
			return nil
		}
	}
	for _, endpoint := range metaURLs {
		if result := status(endpoint); result.Fence != nil {
			t.Fatalf("unexpected fence before GC at %s: %+v", endpoint, result.Fence)
		}
	}

	// Stop one Data process after its baseline object is committed. The Meta GC
	// inventory TCP connection is accepted by the kernel but never answered, so
	// the sweep (and therefore the replicated fence) stays held while the test
	// inspects all three Meta processes and attempts a publication.
	if err := dataProcesses[0].cmd.Process.Signal(syscall.SIGSTOP); err != nil {
		t.Fatalf("pause data-1: %v", err)
	}
	resumed := false
	resumeData := func() {
		if resumed {
			return
		}
		resumed = true
		if err := dataProcesses[0].cmd.Process.Signal(syscall.SIGCONT); err != nil {
			t.Errorf("resume data-1: %v", err)
		}
	}
	defer resumeData()
	gcRPC := adminRPC(metaURLs[leader.index])
	defer gcRPC.Close()
	gcDone := make(chan error, 1)
	go func() {
		var reply maintenanceReply
		err := gcRPC.Call(ctx, "authority.maintenance", maintenanceRequest{Operation: "gc", MaxObjects: 4, MaxBytes: 1 << 20, MaxDuration: 20 * time.Second, Grace: time.Millisecond}, &reply)
		if err == nil && reply.Error != "" {
			err = errors.New(reply.Error)
		}
		gcDone <- err
	}()

	deadline := time.Now().Add(15 * time.Second)
	var active cm.DeletionFence
	for time.Now().Before(deadline) {
		result := status(metaURLs[leader.index])
		if result.Fence != nil {
			active = *result.Fence
			break
		}
		select {
		case err := <-gcDone:
			t.Fatalf("online GC finished before the fence was observed: %v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}
	if active.ID == "" || active.Epoch == 0 {
		t.Fatal("leader never published the deletion fence")
	}
	for _, endpoint := range metaURLs {
		var matched cm.DeletionFence
		for {
			result := status(endpoint)
			if result.Fence != nil && result.Fence.ID == active.ID && result.Fence.Epoch == active.Epoch {
				matched = *result.Fence
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s did not apply fence %s/%d: %+v", endpoint, active.ID, active.Epoch, result.Fence)
			}
			time.Sleep(20 * time.Millisecond)
		}
		if matched.ID != active.ID || matched.Epoch != active.Epoch {
			t.Fatalf("fence differs at %s: %+v want %+v", endpoint, matched, active)
		}
	}
	t.Logf("all three Meta processes applied fence id=%s epoch=%d", active.ID, active.Epoch)

	// The held sweep must stop a new publication. The write may fail at the
	// lease/Authority prepare with EBUSY or wait on the placement operation
	// gate until its own deadline; both prove it did not commit.
	if err := attemptPublication(metaURLs[leader.index], "fence-blocked.bin"); err == nil {
		t.Fatal("a new publication succeeded while the deletion fence was active")
	} else {
		t.Logf("publication refused during fence: %v", err)
	}

	// Isolate the leader that owns the running GC. SIGSTOP is used because its
	// outbound heartbeats bypass the per-endpoint relay. Resume the paused Data
	// first so the remaining quorum can become Ready, but the GC goroutine stays
	// frozen inside the stopped leader, so the replicated fence cannot end yet.
	oldLeader := leader.index
	if err := metaProcesses[oldLeader].cmd.Process.Signal(syscall.SIGSTOP); err != nil {
		t.Fatalf("pause old leader meta-%d: %v", oldLeader+1, err)
	}
	oldLeaderStopped := true
	resumeLeader := func() {
		if !oldLeaderStopped {
			return
		}
		oldLeaderStopped = false
		if err := metaProcesses[oldLeader].cmd.Process.Signal(syscall.SIGCONT); err != nil {
			t.Errorf("resume old leader meta-%d: %v", oldLeader+1, err)
		}
	}
	defer resumeLeader()
	resumeData()
	newLeader := waitMetaRuntimeLeaderExcept(t, ctx, metaAddresses, metaProcesses, clientHTTP, oldLeader)
	waitMetaRestartProcessHealth(t, ctx, metaURLs[newLeader.index], metaProcesses[newLeader.index])
	for {
		result := status(metaURLs[newLeader.index])
		if result.Fence != nil && result.Fence.ID == active.ID && result.Fence.Epoch == active.Epoch {
			break
		}
		if time.Now().After(deadline.Add(15 * time.Second)) {
			t.Fatalf("replacement leader meta-%d did not observe fence %s/%d: %+v", newLeader.index+1, active.ID, active.Epoch, result.Fence)
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Logf("replacement leader meta-%d observes the same fence", newLeader.index+1)
	if err := attemptPublication(metaURLs[newLeader.index], "fence-replacement-blocked.bin"); err == nil {
		t.Fatal("a publication succeeded through the replacement leader while the fence was active")
	} else {
		t.Logf("replacement leader refused publication during fence: %v", err)
	}

	// Rejoin the old leader and require it to catch up to the replacement's
	// applied cut. It owns the original GC goroutine, which will now fail to End
	// because it is no longer leader; the fence must stay applied for the
	// operator instead of being silently cleared by a stale process.
	resumeLeader()
	want := newLeader.status
	if current, err := readMetaRuntimeStatus(ctx, metaURLs[newLeader.index], clientHTTP); err == nil {
		want = current
	}
	rejoined := waitMetaRuntimeFollowerApplied(t, ctx, metaURLs[oldLeader], metaProcesses[oldLeader], want, clientHTTP)
	if rejoined.Role == cm.Leader {
		t.Fatalf("old leader meta-%d still reports leader after rejoining the replacement's term %d", oldLeader+1, rejoined.Term)
	}
	if result := status(metaURLs[oldLeader]); result.Fence == nil || result.Fence.ID != active.ID || result.Fence.Epoch != active.Epoch {
		t.Fatalf("rejoined old leader did not retain fence %s/%d: %+v", active.ID, active.Epoch, result.Fence)
	}
	select {
	case err := <-gcDone:
		t.Logf("original GC ended after leader loss (expected to report the active fence): %v", err)
	case <-time.After(10 * time.Second):
		t.Logf("original GC goroutine remains parked after leader loss")
	}

	if result := endFence(metaURLs[newLeader.index], active.ID, active.Epoch); result.Fence != nil {
		t.Fatalf("operator end returned an active fence: %+v", result.Fence)
	}
	for _, endpoint := range metaURLs {
		for {
			result := status(endpoint)
			if result.Fence == nil {
				break
			}
			if time.Now().After(deadline.Add(25 * time.Second)) {
				t.Fatalf("fence remained active at %s: %+v", endpoint, result.Fence)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	after := metaRestartPayload("publication after exact end", 64<<10)
	client = dial(metaURLs[newLeader.index])
	writeMetaRestartFile(t, ctx, client, "fence-after.bin", after)
	readMetaRestartFile(t, ctx, client, "fence-after.bin", after)
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	t.Logf("writes resumed after the exact end at all three Meta processes")

	// W5: the crash orphan survived publication, the held sweep, the leader
	// change and the operator end. Now run a real online GC on the replacement.
	// Its replicated fence must delete the unreferenced RF3 object and
	// descriptor on all three Data members while every committed mapping still
	// reads back.
	assertHashiCorpOrphanRetained(t, dataRoots, orphan)
	var swept int
	var lastErr error
	for attempt := 0; attempt < 3; attempt++ {
		// The replacement leadership can move again when the old leader
		// rejoins. Resolve the current leader and open a fresh control
		// connection for every sweep rather than pinning the first result.
		current := waitMetaRuntimeLeader(t, ctx, metaAddresses, metaProcesses, clientHTTP)
		gcReply := adminRPC(metaURLs[current.index])
		var reply maintenanceReply
		callCtx, stop := context.WithTimeout(ctx, 30*time.Second)
		err := gcReply.Call(callCtx, "authority.maintenance", maintenanceRequest{
			Operation: "gc", MaxObjects: 128, MaxBytes: 4 << 20, MaxDuration: 20 * time.Second, Grace: time.Millisecond,
		}, &reply)
		stop()
		_ = gcReply.Close()
		if err != nil {
			lastErr = err
			time.Sleep(100 * time.Millisecond)
			continue
		}
		if reply.Error != "" {
			lastErr = errors.New(reply.Error)
			time.Sleep(100 * time.Millisecond)
			continue
		}
		lastErr = nil
		if reply.GC != nil {
			swept += reply.GC.Deleted
		}
		if _, err := os.Lstat(filepath.Join(dataRoots[0], "objects", filepath.FromSlash(clusterdata.ObjectKey(orphan)))); errors.Is(err, os.ErrNotExist) {
			break
		}
	}
	if lastErr != nil {
		t.Fatalf("online GC did not complete: %v", lastErr)
	}
	assertHashiCorpOrphanRemoved(t, dataRoots, orphan)
	// The operator end and the GC's own end are committed on the leader;
	// followers can still be a few apply cycles behind when the RPC returns.
	// Require every member to converge, but do not turn normal replication
	// lag into a fence-stuck failure.
	clearDeadline := time.Now().Add(25 * time.Second)
	for _, endpoint := range metaURLs {
		for {
			result := status(endpoint)
			if result.Fence == nil {
				break
			}
			if time.Now().After(clearDeadline) {
				t.Fatalf("online GC left the fence active at %s: %+v", endpoint, result.Fence)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	currentLeader := waitMetaRuntimeLeader(t, ctx, metaAddresses, metaProcesses, clientHTTP)
	client = dial(metaURLs[currentLeader.index])
	readMetaRestartFile(t, ctx, client, "fence-baseline.bin", baseline)
	readMetaRestartFile(t, ctx, client, "fence-after.bin", after)
	readMetaRestartFile(t, ctx, client, crashed.name, crashed.baseline)
	post := metaRestartPayload("publication after online GC", 64<<10)
	writeMetaRestartFile(t, ctx, client, "fence-after-gc.bin", post)
	readMetaRestartFile(t, ctx, client, "fence-after-gc.bin", post)
	if err := client.Close(); err != nil {
		t.Fatal(err)
	}
	t.Logf("online GC deleted the crash orphan on all Data members (%d object(s)); committed mappings and new writes still read back", swept)
}
