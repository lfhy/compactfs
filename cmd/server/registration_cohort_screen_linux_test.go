//go:build linux

package server

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hashicorp/raft"
	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/cluster"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	"github.com/lfhy/compactfs/utils/raftstore"
)

const registrationScreenCalls = 240
const registrationScreenWarmup = 48

type registrationScreenSample struct {
	Worker      int
	Ordinal     int
	NodeID      string
	Started     string
	Ended       string
	Reply       cluster.NodeRegistration
	Nanoseconds int64
	Expires     string
	Error       string
}

type registrationScreenCell struct {
	Concurrency        int
	Calls              int
	Warmup             int
	WarmupACKs         int
	ACKs               int
	Failures           int
	Started            string
	Ended              string
	ElapsedNanoseconds int64
	UTCNanoseconds     int64
	OpsPerSecond       float64
	P50Nanoseconds     int64
	P95Nanoseconds     int64
	P99Nanoseconds     int64
	Before             cm.Status
	After              cm.Status
	StatusSamples      []cm.Status
	Samples            []registrationScreenSample
}

type registrationScreenLog struct {
	Index      uint64
	Term       uint64
	Type       uint8
	AppendedAt string
	DataSHA256 string
}

type registrationScreenWAL struct {
	NodeID            string
	StorePath         string
	ObservationSHA256 string
	Records           uint64
	Bytes             uint64
	Logs              int
	Barriers          int
	TimedBarriers     []int
	LogSummaryPath    string
	LogSummarySHA256  string
}

type registrationScreenResult struct {
	Version                  int
	Scope                    string
	Variant                  string
	Parent                   string
	Root                     string
	Voters                   int
	ComputeIdentities        int
	DataProcesses            int
	AutomaticHeartbeat       bool
	RegistryLeaseNanoseconds int64
	ActivationRetryIncluded  bool
	AppendedAtDiagnosticOnly bool
	Passed                   bool
	Cells                    []registrationScreenCell
	WAL                      []registrationScreenWAL
	MetadataSamples          []cm.Status
	MetaServicesStarted      int
	MetaServicesJoined       int
	PortChecks               map[string]bool
	Errors                   []string
}

type registrationScreenService struct {
	cancel context.CancelFunc
	done   chan error
}

// This is a controlled authenticated-RPC diagnostic of the actual Meta Run
// registration wiring. Three Meta Run instances share one test process and
// use real mTLS HashiCorp voters. Compute identities are real offline roles;
// no Data process, file throughput, RF3 or active product service is qualified.
// Missing storage deliberately leaves Active=false. The normal activation
// retries remain enabled, and ALL their LogBarrier entries remain counted.
// This identical test source builds on parent 6139639f and the candidate.
func TestRegistrationCohortRPCScreen(t *testing.T) {
	if os.Getenv("CPFS_REGISTRATION_SCREEN") != "1" {
		t.Skip("opt-in controlled registration diagnostic")
	}
	root := os.Getenv("CPFS_REGISTRATION_SCREEN_ROOT")
	output := os.Getenv("CPFS_REGISTRATION_SCREEN_RESULT")
	if !registrationScreenOwnedPath(root) || !registrationScreenOwnedPath(output) {
		t.Fatal("screen root and result must be explicit isolated disk2/disk4 paths")
	}
	if err := os.Mkdir(root, 0700); err != nil {
		t.Fatal(err)
	}
	result := registrationScreenResult{
		Version: 1, Scope: "same-process-three-voter-real-meta-bootstrap-compute-heartbeat-diagnostic",
		Variant: os.Getenv("CPFS_REGISTRATION_SCREEN_VARIANT"), Parent: "6139639f",
		Root: root, Voters: 3, ComputeIdentities: 3, DataProcesses: 0,
		AutomaticHeartbeat: false, RegistryLeaseNanoseconds: int64(30 * time.Second),
		ActivationRetryIncluded: true, AppendedAtDiagnosticOnly: true,
		PortChecks: make(map[string]bool),
	}
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	var services []*registrationScreenService
	var clients []*cluster.RPCClient
	var ports []string
	var gateway *httptest.Server
	transport := metaRestartTransport()
	httpClient := &http.Client{Transport: transport, Timeout: 500 * time.Millisecond}
	var closeOnce sync.Once
	closeOwned := func() {
		closeOnce.Do(func() {
			for _, c := range clients {
				if err := c.Close(); err != nil {
					result.Errors = append(result.Errors, "close RPC: "+err.Error())
					t.Errorf("close screen RPC: %v", err)
				}
			}
			// Cancel every owned Run before joining any one voter. This avoids
			// creating a new leader during a serial graceful stop.
			cancel()
			for _, s := range services {
				s.cancel()
			}
			for _, s := range services {
				select {
				case err := <-s.done:
					result.MetaServicesJoined++
					if err != nil && !errors.Is(err, context.Canceled) {
						result.Errors = append(result.Errors, "Meta Run close: "+err.Error())
						t.Errorf("screen Meta close: %v", err)
					}
				case <-time.After(10 * time.Second):
					result.Errors = append(result.Errors, "Meta Run did not join")
					t.Error("screen Meta Run did not join")
				}
			}
			transport.CloseIdleConnections()
			if gateway != nil {
				gateway.Close()
			}
		})
	}
	// Install cleanup/evidence ownership before any later constructor fails.
	defer func() {
		closeOwned()
		for _, address := range ports {
			listener, err := net.Listen("tcp", address)
			result.PortChecks[address] = err == nil
			if err != nil {
				result.Errors = append(result.Errors, "port not released: "+address+": "+err.Error())
				t.Errorf("screen port remains owned %s: %v", address, err)
			} else if err := listener.Close(); err != nil {
				result.PortChecks[address] = false
				result.Errors = append(result.Errors, "close port audit: "+err.Error())
				t.Error(err)
			}
		}
		if result.MetaServicesJoined == 3 {
			for i := 0; i < 3; i++ {
				node := fmt.Sprintf("meta-%d", i+1)
				record, err := registrationScreenObserveWAL(context.Background(), root, node, result.Cells)
				if err != nil {
					result.Errors = append(result.Errors, "offline WAL "+node+": "+err.Error())
					t.Errorf("screen offline WAL %s: %v", node, err)
				} else {
					result.WAL = append(result.WAL, record)
				}
			}
		}
		result.Passed = !t.Failed() && len(result.Cells) == 3 && len(result.WAL) == 3 && result.MetaServicesJoined == 3
		raw, err := json.MarshalIndent(result, "", "  ")
		if err == nil {
			err = os.WriteFile(output, append(raw, '\n'), 0600)
		}
		if err != nil {
			t.Errorf("write screen evidence: %v", err)
		}
		t.Logf("controlled registration evidence retained: %s", output)
	}()

	roles := filepath.Join(root, "roles")
	httpAddresses := make([]string, 3)
	raftAddresses := make([]string, 3)
	// Reuse the existing unique endpoint allocator. A bind collision is a hard
	// setup failure, retained as such; it never turns into a performance result.
	for i := 0; i < 3; i++ {
		httpAddresses[i] = backupFreeAddress(t)
		raftAddresses[i] = backupFreeAddress(t)
	}
	ports = append(ports, httpAddresses...)
	ports = append(ports, raftAddresses...)
	metaSpecs := make([]string, 3)
	for i, a := range httpAddresses {
		metaSpecs[i] = fmt.Sprintf("meta-%d@http://%s@1@%d", i+1, a, 100-i)
	}
	var initialize Command
	if err := initialize.Init("init", "--directory", roles, "--data-nodes", "3", "--compute-nodes", "3", "--meta-server", "http://"+httpAddresses[0], "--meta-raft-members", strings.Join(metaSpecs, ",")); err != nil {
		t.Fatal(err)
	}
	if err := initialize.Run(); err != nil {
		t.Fatal(err)
	}
	load := func(name string) cluster.Config {
		t.Helper()
		cfg, err := cluster.LoadConfig(filepath.Join(roles, name+".json"))
		if err != nil {
			t.Fatal(err)
		}
		return cfg
	}
	gateway = httptest.NewServer(http.NotFoundHandler())
	gatewayAddress := strings.TrimPrefix(gateway.URL, "http://")
	ports = append(ports, gatewayAddress)
	tlsFixture := writeMetaHashiCorpTLS(t, filepath.Join(root, "tls"), []string{"meta-1", "meta-2", "meta-3"})
	toml := filepath.Join(root, "empty.toml")
	if err := os.WriteFile(toml, nil, 0600); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		name := fmt.Sprintf("meta-%d", i+1)
		cfg := load(name)
		members := make([]cluster.HashicorpConsensusMember, 3)
		for j, address := range raftAddresses {
			members[j] = cluster.HashicorpConsensusMember{ID: fmt.Sprintf("meta-%d", j+1), Address: address}
		}
		pins := make(map[string]string, len(tlsFixture.pins))
		for id, pin := range tlsFixture.pins {
			pins[id] = pin
		}
		cfg.Consensus.Engine = "hashicorp-raft"
		cfg.Consensus.Hashicorp = &cluster.HashicorpConsensusConfig{
			GroupID: cfg.Consensus.GroupID, Generation: cfg.Consensus.Generation,
			Bind: raftAddresses[i], Advertise: raftAddresses[i], Members: members,
			CAFile: tlsFixture.caFile, CertificateFile: tlsFixture.certFiles[i], PrivateKeyFile: tlsFixture.keyFiles[i],
			ServerName: "127.0.0.1", PeerCertificates: pins,
		}
		if err := cfg.Validate(); err != nil {
			t.Fatal(err)
		}
		command := backupMetaCommand(t, toml, filepath.Join(roles, name+".json"), httpAddresses[i], filepath.Join(root, name))
		command.externalAuth = false
		command.maintenanceInterval = 0
		command.gatewayOptions = conf.GatewayOptions{Gateway: gateway.URL, Explicit: true}
		if command.lease != 30*time.Second {
			t.Fatalf("screen changed original registry lease: %v", command.lease)
		}
		life, stop := context.WithCancel(ctx)
		s := &registrationScreenService{cancel: stop, done: make(chan error, 1)}
		services = append(services, s)
		result.MetaServicesStarted++
		go func(c *Command, cfg cluster.Config, s *registrationScreenService) {
			s.done <- (&MetaServer{command: c, Identity: cfg}).Run(life)
		}(command, cfg, s)
	}
	var initial cm.Status
	leader := -1
	readyDeadline := time.Now().Add(25 * time.Second)
	for time.Now().Before(readyDeadline) && ctx.Err() == nil {
		for i, a := range httpAddresses {
			state, err := readMetaRuntimeStatus(ctx, "http://"+a, httpClient)
			if err == nil && state.Role == cm.Leader && state.Ready && state.Term > 0 && !state.Active {
				leader = i
				initial = state
				break
			}
		}
		if leader >= 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if leader < 0 {
		t.Fatal("no RaftReady non-active Meta leader for controlled screen")
	}
	result.MetadataSamples = append(result.MetadataSamples, initial)
	checkStatus := func() (cm.Status, error) {
		state, err := readMetaRuntimeStatus(ctx, "http://"+httpAddresses[leader], httpClient)
		if err != nil {
			return state, err
		}
		if state.Version != initial.Version || state.ClusterID != initial.ClusterID || state.NodeID != initial.NodeID ||
			state.PeerNodeID != initial.PeerNodeID || state.Consensus != initial.Consensus || !reflect.DeepEqual(state.DomainApplied, initial.DomainApplied) ||
			state.Role != cm.Leader || !state.Ready || state.Active || state.Activation != initial.Activation ||
			state.Term != initial.Term || state.LeaderID != initial.LeaderID || state.Last != initial.Last ||
			state.Committed != initial.Committed || state.Applied != initial.Applied || state.HeadHash != initial.HeadHash ||
			state.Incarnation != initial.Incarnation || state.Epoch != initial.Epoch || state.Pending {
			return state, fmt.Errorf("bootstrap leader/application changed: initial=%+v now=%+v", initial, state)
		}
		return state, nil
	}
	compute := []cluster.Config{load("compute-1"), load("compute-2"), load("compute-3")}
	registrations := make([]cluster.NodeRegistration, 16)
	for i := 0; i < 16; i++ {
		cfg := compute[i%len(compute)]
		registration := cluster.NodeRegistration{NodeID: cfg.NodeID, StorageIncarnation: "registration-screen-" + cfg.NodeID,
			Endpoints: []string{gateway.URL}, Capabilities: []string{"compute"}, AuthorityEpoch: initial.Epoch, AuthorityIncarnation: initial.Incarnation}
		// Same-generation heartbeat is a legal node RPC and retains the
		// original Registry validation, without fabricating a Data gate ACK.
		rpc, err := cluster.DialRPC(ctx, "http://"+httpAddresses[leader]+"/v1/control", cfg.RPCConfig())
		if err != nil {
			t.Fatal(err)
		}
		clients = append(clients, rpc)
		registrations[i] = registration
	}
	call := func(worker, ordinal int) registrationScreenSample {
		began := time.Now()
		one, stop := context.WithTimeout(ctx, 5*time.Second)
		var reply cluster.NodeRegistration
		err := clients[worker].Call(one, "node.heartbeat", registrations[worker], &reply)
		stop()
		ended := time.Now()
		if err == nil && (reply.NodeID != registrations[worker].NodeID || reply.StorageIncarnation != registrations[worker].StorageIncarnation ||
			!ended.Before(reply.Expires) || reply.Expires.After(ended.Add(32*time.Second)) ||
			reply.AuthorityEpoch != initial.Epoch || reply.AuthorityIncarnation != initial.Incarnation) {
			err = fmt.Errorf("invalid exact node lease response: node=%s expires=%s", reply.NodeID, reply.Expires)
		}
		sample := registrationScreenSample{Worker: worker, Ordinal: ordinal, NodeID: registrations[worker].NodeID, Started: began.UTC().Format(time.RFC3339Nano), Ended: ended.UTC().Format(time.RFC3339Nano), Reply: reply, Nanoseconds: ended.Sub(began).Nanoseconds(), Expires: reply.Expires.UTC().Format(time.RFC3339Nano)}
		if err != nil {
			sample.Error = err.Error()
		}
		return sample
	}
	for _, concurrency := range []int{1, 3, 16} {
		cell := registrationScreenCell{Concurrency: concurrency, Calls: registrationScreenCalls, Warmup: registrationScreenWarmup}
		for i := 0; i < registrationScreenWarmup; i++ {
			sample := call(i%concurrency, i)
			if sample.Error != "" {
				result.Cells = append(result.Cells, cell)
				t.Fatalf("screen warmup failed C=%d: %s", concurrency, sample.Error)
			}
			cell.WarmupACKs++
		}
		before, err := checkStatus()
		if err != nil {
			result.Cells = append(result.Cells, cell)
			t.Fatal(err)
		}
		cell.Before = before
		// No test-controlled barrier pause, linger, timed coalescing or
		// per-request start fence. Each worker simply issues serial RPCs.
		samples := make([][]registrationScreenSample, concurrency)
		start := make(chan struct{})
		var workers sync.WaitGroup
		for worker := 0; worker < concurrency; worker++ {
			workers.Add(1)
			go func(worker int) {
				defer workers.Done()
				<-start
				for j := 0; j < registrationScreenCalls/concurrency; j++ {
					samples[worker] = append(samples[worker], call(worker, j))
				}
			}(worker)
		}
		monitorCtx, stopMonitor := context.WithCancel(ctx)
		monitorDone := make(chan struct{})
		var sampled []cm.Status
		var monitorErr error
		go func() {
			defer close(monitorDone)
			ticker := time.NewTicker(20 * time.Millisecond)
			defer ticker.Stop()
			for {
				select {
				case <-monitorCtx.Done():
					return
				case <-ticker.C:
					state, err := checkStatus()
					sampled = append(sampled, state)
					if err != nil {
						monitorErr = err
						return
					}
				}
			}
		}()
		began := time.Now()
		cell.Started = began.UTC().Format(time.RFC3339Nano)
		close(start)
		workers.Wait()
		ended := time.Now()
		cell.Ended = ended.UTC().Format(time.RFC3339Nano)
		cell.ElapsedNanoseconds = ended.Sub(began).Nanoseconds()
		cell.UTCNanoseconds = ended.UTC().Sub(began.UTC()).Nanoseconds()
		stopMonitor()
		<-monitorDone
		cell.StatusSamples = sampled
		var durations []int64
		for _, batch := range samples {
			for _, sample := range batch {
				cell.Samples = append(cell.Samples, sample)
				if sample.Error != "" {
					cell.Failures++
				} else {
					cell.ACKs++
				}
				durations = append(durations, sample.Nanoseconds)
			}
		}
		sort.Slice(durations, func(i, j int) bool { return durations[i] < durations[j] })
		if len(durations) > 0 {
			cell.P50Nanoseconds = durations[(len(durations)-1)*50/100]
			cell.P95Nanoseconds = durations[(len(durations)-1)*95/100]
			cell.P99Nanoseconds = durations[(len(durations)-1)*99/100]
		}
		if cell.ElapsedNanoseconds > 0 {
			cell.OpsPerSecond = float64(cell.ACKs) * 1e9 / float64(cell.ElapsedNanoseconds)
		}
		after, afterErr := checkStatus()
		cell.After = after
		result.Cells = append(result.Cells, cell)
		if monitorErr != nil {
			t.Fatal(monitorErr)
		}
		if afterErr != nil {
			t.Fatal(afterErr)
		}
		clockDifference := cell.ElapsedNanoseconds - cell.UTCNanoseconds
		if clockDifference < 0 {
			clockDifference = -clockDifference
		}
		if clockDifference > int64(time.Millisecond) {
			t.Fatalf("wall clock shifted during diagnostic window: mono=%d utc=%d", cell.ElapsedNanoseconds, cell.UTCNanoseconds)
		}
		if cell.ACKs != registrationScreenCalls || cell.Failures != 0 || len(cell.Samples) != registrationScreenCalls {
			t.Fatalf("screen C=%d incomplete ACK matrix: ack=%d fail=%d samples=%d", concurrency, cell.ACKs, cell.Failures, len(cell.Samples))
		}
		t.Logf("controlled C=%d ACKs=%d ops/s=%.3f p50ns=%d p95ns=%d scope=bootstrap Active=false", concurrency, cell.ACKs, cell.OpsPerSecond, cell.P50Nanoseconds, cell.P95Nanoseconds)
	}
}

func registrationScreenOwnedPath(path string) bool {
	if path == "" || !filepath.IsAbs(path) || filepath.Clean(path) != path {
		return false
	}
	for _, base := range []string{"/srv/compactfs-xfs/disk2/", "/srv/compactfs-xfs/disk4/"} {
		if strings.HasPrefix(path, base) && len(path) > len(base) {
			return true
		}
	}
	return false
}

func registrationScreenObserveWAL(ctx context.Context, root, node string, cells []registrationScreenCell) (registrationScreenWAL, error) {
	var result registrationScreenWAL
	path := filepath.Join(root, node, "authority", "hashicorp", "raft.db")
	store, err := raftstore.OpenReadOnly(path)
	if err != nil {
		return result, err
	}
	observation, err := store.Observe(ctx, raftstore.ObservationLimits{Records: 32768, Bytes: 64 << 20})
	closeErr := store.Close()
	if err != nil {
		return result, err
	}
	if closeErr != nil {
		return result, closeErr
	}
	result = registrationScreenWAL{NodeID: node, StorePath: path, ObservationSHA256: observation.SHA256, Records: observation.Records, Bytes: observation.Bytes, Logs: len(observation.Logs), TimedBarriers: make([]int, len(cells))}
	var logs []registrationScreenLog
	for _, entry := range observation.Logs {
		dataSum := sha256.Sum256(entry.Data)
		logs = append(logs, registrationScreenLog{Index: entry.Index, Term: entry.Term, Type: uint8(entry.Type), AppendedAt: entry.AppendedAt.UTC().Format(time.RFC3339Nano), DataSHA256: hex.EncodeToString(dataSum[:])})
		if entry.Type != raft.LogBarrier {
			continue
		}
		result.Barriers++
		for i, cell := range cells {
			begin, beginErr := time.Parse(time.RFC3339Nano, cell.Started)
			end, endErr := time.Parse(time.RFC3339Nano, cell.Ended)
			if beginErr != nil || endErr != nil {
				continue
			}
			if !entry.AppendedAt.Before(begin) && entry.AppendedAt.Before(end) {
				result.TimedBarriers[i]++
			}
		}
	}
	raw, err := json.MarshalIndent(logs, "", "  ")
	if err != nil {
		return result, err
	}
	raw = append(raw, '\n')
	result.LogSummaryPath = filepath.Join(root, node+"-offline-raft-log-summary.json")
	if err := os.WriteFile(result.LogSummaryPath, raw, 0600); err != nil {
		return result, err
	}
	sum := sha256.Sum256(raw)
	result.LogSummarySHA256 = hex.EncodeToString(sum[:])
	return result, nil
}
