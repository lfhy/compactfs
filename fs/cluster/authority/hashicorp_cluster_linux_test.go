//go:build linux

package authority

import (
	"bufio"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	hclog "github.com/hashicorp/go-hclog"
	"github.com/lfhy/compactfs/utils/hashicorpraft"
)

const (
	authorityHCHelperEnv  = "COMPACTFS_AUTHORITY_HC_HELPER"
	authorityHCHelperSpec = "COMPACTFS_AUTHORITY_HC_SPEC"
	authorityHCListenerFD = "COMPACTFS_AUTHORITY_HC_LISTENER_FD"
)

type authorityHCProcessSpec struct {
	Directory, ClusterID, NodeID, PeerNodeID, Incarnation string
	Epoch                                                 uint64
	GroupID                                               string
	Generation                                            uint64
	Bind, Advertise                                       string
	NetNS, ServerName                                     string
	Members                                               []hashicorpraft.Member
	CertFile, KeyFile, CAFile                             string
	Peers                                                 map[string]string
	// Zero keeps the original fixture timers. Longer values are test-only and
	// let a partitioned leader be observed before its lease expires.
	Heartbeat, Election, LeaderLease time.Duration
	TrailingLogs                     uint64
	HoldInbound                      bool

	// The parent retains this socket across helper restarts. It is never serialized.
	listener *net.TCPListener
}

type authorityHCRequest struct {
	ID           int                 `json:"id"`
	Op           string              `json:"op"`
	Domain       string              `json:"domain,omitempty"`
	Payload      string              `json:"payload,omitempty"`
	ExpectedTerm uint64              `json:"expected_term,omitempty"`
	Timeout      time.Duration       `json:"timeout_ns,omitempty"`
	Fence        *MigrationFence     `json:"fence,omitempty"`
	MigrationID  string              `json:"migration_id,omitempty"`
	Token        string              `json:"token,omitempty"`
	Operation    *MigrationOperation `json:"operation,omitempty"`
}

type authorityHCResponse struct {
	ID               int                  `json:"id"`
	Op               string               `json:"op"`
	Error            string               `json:"error,omitempty"`
	NotLeader        bool                 `json:"not_leader,omitempty"`
	NotReady         bool                 `json:"not_ready,omitempty"`
	Indeterminate    bool                 `json:"indeterminate,omitempty"`
	RaftError        string               `json:"raft_error,omitempty"`
	PoisonError      string               `json:"poison_error,omitempty"`
	Status           Status               `json:"status"`
	HashiCorp        hashicorpraft.Status `json:"hashicorp_status"`
	Result           *Result              `json:"result,omitempty"`
	Domains          map[string]uint64    `json:"domains,omitempty"`
	Restores         map[string]uint64    `json:"restores,omitempty"`
	Values           map[string]string    `json:"values,omitempty"`
	EntryStatus      Status               `json:"entry_status"`
	EntryHashiCorp   hashicorpraft.Status `json:"entry_hashicorp_status"`
	ViewCallbacks    int                  `json:"view_callbacks"`
	ViewStatus       *Status              `json:"view_status,omitempty"`
	DeadlineExceeded bool                 `json:"deadline_exceeded,omitempty"`
	FenceBefore      *MigrationFence      `json:"fence_before,omitempty"`
	FenceAfter       *MigrationFence      `json:"fence_after,omitempty"`
	Operation        *MigrationOperation  `json:"operation,omitempty"`
}

type authorityHCDomain struct {
	mu       sync.Mutex
	applied  uint64
	values   map[string]string
	file     string
	restores uint64
}

type authorityHCDomainImage struct {
	Applied uint64            `json:"applied"`
	Values  map[string]string `json:"values"`
}

type authorityHCValue struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

func newAuthorityHCDomain(directory, name string) (*authorityHCDomain, error) {
	d := &authorityHCDomain{values: make(map[string]string), file: filepath.Join(directory, "domain-"+name+".json")}
	raw, err := os.ReadFile(d.file)
	if errors.Is(err, os.ErrNotExist) {
		return d, nil
	}
	if err != nil {
		return nil, err
	}
	var image authorityHCDomainImage
	if err = json.Unmarshal(raw, &image); err != nil || image.Values == nil {
		return nil, fmt.Errorf("decode durable test domain %s: %w", name, err)
	}
	d.applied, d.values = image.Applied, image.Values
	return d, nil
}

func (d *authorityHCDomain) apply(_ context.Context, seq uint64, payload []byte) error {
	value, err := decodeAuthorityHCValue(payload)
	if err != nil {
		return err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if seq <= d.applied {
		return nil
	}
	values := make(map[string]string, len(d.values)+1)
	for key, stored := range d.values {
		values[key] = stored
	}
	values[value.Key] = value.Value
	if err := d.persistLocked(authorityHCDomainImage{Applied: seq, Values: values}); err != nil {
		return err
	}
	d.applied, d.values = seq, values
	return nil
}

func decodeAuthorityHCValue(payload []byte) (authorityHCValue, error) {
	var value authorityHCValue
	if err := json.Unmarshal(payload, &value); err != nil || value.Key == "" {
		return authorityHCValue{}, errors.New("invalid deterministic Authority test value")
	}
	return value, nil
}

func (d *authorityHCDomain) persistLocked(image authorityHCDomainImage) error {
	raw, err := json.Marshal(image)
	if err != nil {
		return err
	}
	temp, err := os.CreateTemp(filepath.Dir(d.file), ".domain-state.tmp-")
	if err != nil {
		return err
	}
	tempName := temp.Name()
	defer func() { _ = os.Remove(tempName) }()
	if err = temp.Chmod(0o600); err == nil {
		_, err = temp.Write(raw)
	}
	if err == nil {
		err = temp.Sync()
	}
	err = errors.Join(err, temp.Close())
	if err != nil {
		return err
	}
	if err = os.Rename(tempName, d.file); err != nil {
		return err
	}
	return nil
}

func (d *authorityHCDomain) watermark(context.Context) (uint64, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.applied, nil
}

func (d *authorityHCDomain) participant() SnapshotParticipant {
	return SnapshotParticipant{
		Capture: func(_ context.Context, cut SnapshotDomain) ([]byte, error) {
			d.mu.Lock()
			defer d.mu.Unlock()
			if cut.Applied != d.applied {
				return nil, fmt.Errorf("capture applied=%d domain=%d", cut.Applied, d.applied)
			}
			values := make(map[string]string, len(d.values))
			for key, value := range d.values {
				values[key] = value
			}
			return json.Marshal(authorityHCDomainImage{Applied: d.applied, Values: values})
		},
		Restore: func(ctx context.Context, image SnapshotDomain) error {
			var decoded authorityHCDomainImage
			if err := json.Unmarshal(image.Payload, &decoded); err != nil {
				return err
			}
			if decoded.Applied != image.Applied || decoded.Values == nil {
				return errors.New("invalid deterministic Authority test snapshot")
			}
			proof, scoped, err := SnapshotStartupReplay(ctx, image)
			if err != nil {
				return err
			}
			d.mu.Lock()
			defer d.mu.Unlock()
			if scoped {
				// This toy native domain follows the production participant
				// contract: reconstruct all contents from the exact owner-bound
				// image and tail, then retain the independently verified current
				// durable state. Watermark equality alone is insufficient.
				if err := d.verifyStartupReplayLocked(ctx, image, decoded, proof); err != nil {
					return err
				}
				d.restores++
				return nil
			}
			if err := d.persistLocked(decoded); err != nil {
				return err
			}
			d.applied = decoded.Applied
			d.values = decoded.Values
			d.restores++
			return nil
		},
	}
}

func (d *authorityHCDomain) verifyStartupReplayLocked(ctx context.Context, image SnapshotDomain, expected authorityHCDomainImage, proof SnapshotStartupReplayProof) error {
	if proof.Version != 1 || proof.Applied < image.Applied || proof.Applied != d.applied {
		return errors.New("invalid deterministic Authority startup replay cut")
	}
	for _, entry := range proof.Entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		if entry.Domain != image.Domain || entry.Decision != "commit" || entry.Sequence <= expected.Applied || entry.Sequence > proof.Applied {
			return errors.New("invalid deterministic Authority startup replay entry")
		}
		value, err := decodeAuthorityHCValue(entry.Payload)
		if err != nil {
			return err
		}
		expected.Values[value.Key] = value.Value
		expected.Applied = entry.Sequence
	}
	if expected.Applied != proof.Applied || !reflect.DeepEqual(expected.Values, d.values) {
		return errors.New("deterministic Authority startup native contents differ from snapshot and tail")
	}
	raw, err := os.ReadFile(d.file)
	if errors.Is(err, os.ErrNotExist) && d.applied == 0 && len(d.values) == 0 {
		return ctx.Err()
	}
	if err != nil {
		return err
	}
	var actual authorityHCDomainImage
	if err := decodeHashiCorpObservedJSON(raw, &actual); err != nil {
		return err
	}
	if actual.Applied != d.applied || !reflect.DeepEqual(actual.Values, d.values) {
		return errors.New("deterministic Authority startup durable contents differ from RAM")
	}
	return ctx.Err()
}

func TestAuthorityHashiCorpProcessHelper(t *testing.T) {
	if os.Getenv(authorityHCHelperEnv) != "1" {
		return
	}
	raw, err := os.ReadFile(os.Getenv(authorityHCHelperSpec))
	if err != nil {
		t.Fatal(err)
	}
	var spec authorityHCProcessSpec
	if err = json.Unmarshal(raw, &spec); err != nil {
		t.Fatal(err)
	}
	transport, err := loadAuthorityHCTransport(spec)
	if err != nil {
		t.Fatal(err)
	}
	if inherited := os.Getenv(authorityHCListenerFD); inherited != "" {
		if inherited != "3" || spec.NetNS != "" {
			t.Fatal("invalid inherited loopback listener")
		}
		file := os.NewFile(3, "authority-hashicorp-listener")
		listener, listenErr := net.FileListener(file)
		_ = file.Close()
		if listenErr != nil {
			t.Fatal(listenErr)
		}
		t.Cleanup(func() { _ = listener.Close() })
		if listener.Addr().String() != spec.Bind {
			t.Fatalf("inherited listener %s does not match bind %s", listener.Addr(), spec.Bind)
		}
		used := false
		transport.Listen = func(network, address string) (net.Listener, error) {
			if used || network != "tcp" || address != spec.Bind {
				return nil, fmt.Errorf("invalid inherited listener request: %s %s (used=%t)", network, address, used)
			}
			used = true
			return listener, nil
		}
	}
	var inbound *authorityHCHeldListener
	if spec.HoldInbound {
		listen := transport.Listen
		if listen == nil {
			listen = net.Listen
		}
		transport.Listen = func(network, address string) (net.Listener, error) {
			listener, err := listen(network, address)
			if err != nil {
				return nil, err
			}
			inbound = &authorityHCHeldListener{Listener: listener, resume: make(chan struct{}), closed: make(chan struct{})}
			return inbound, nil
		}
	}
	heartbeat, election, leaderLease := 150*time.Millisecond, 250*time.Millisecond, 100*time.Millisecond
	if spec.Heartbeat != 0 {
		heartbeat = spec.Heartbeat
	}
	if spec.Election != 0 {
		election = spec.Election
	}
	if spec.LeaderLease != 0 {
		leaderLease = spec.LeaderLease
	}
	trailingLogs := uint64(10240)
	if spec.TrailingLogs != 0 {
		trailingLogs = spec.TrailingLogs
	}
	a, err := Open(Config{
		Directory: spec.Directory, ClusterID: spec.ClusterID, NodeID: spec.NodeID,
		PeerNodeID: spec.PeerNodeID, Incarnation: spec.Incarnation, Epoch: spec.Epoch,
		Role: Follower, ReplicationTimeout: 5 * time.Second,
		Engine: EngineHashiCorpRaft, EngineVersion: EngineVersionV1,
		Hashicorp: &HashicorpConfig{
			GroupID: spec.GroupID, Generation: spec.Generation, Bind: spec.Bind, Advertise: spec.Advertise,
			Members: spec.Members, Transport: transport, Timeout: 3 * time.Second,
			Heartbeat: heartbeat, Election: election,
			Commit: 10 * time.Millisecond, LeaderLease: leaderLease,
			SnapshotThreshold: 1 << 20, SnapshotInterval: time.Hour, TrailingLogs: trailingLogs,
			RetainSnapshots: 3, MaxSnapshotBytes: 8 << 20,
			Logger: hclog.New(&hclog.LoggerOptions{Name: "authority-hashicorp-test", Level: hclog.Error, Output: os.Stderr}),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = a.Close() }()
	domains := map[string]*authorityHCDomain{}
	for _, domain := range []string{"namespace", "inode-attributes", "writer-lease"} {
		state, domainErr := newAuthorityHCDomain(spec.Directory, domain)
		if domainErr != nil {
			t.Fatal(domainErr)
		}
		domains[domain] = state
		if err = a.Register(domain, state.apply); err != nil {
			t.Fatal(err)
		}
		if err = a.RegisterWatermark(domain, state.watermark); err != nil {
			t.Fatal(err)
		}
		if err = a.RegisterSnapshotParticipant(domain, state.participant()); err != nil {
			t.Fatal(err)
		}
	}
	life, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err = a.StartHashiCorpRaft(life, func(context.Context, Status) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(filepath.Join(spec.Directory, "ready"), []byte("ready\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	scanner := bufio.NewScanner(os.Stdin)
	encoder := json.NewEncoder(os.Stdout)
	for scanner.Scan() {
		var request authorityHCRequest
		if err := json.Unmarshal(scanner.Bytes(), &request); err != nil {
			t.Fatal(err)
		}
		var response authorityHCResponse
		if request.Op == "resume-inbound" && inbound != nil {
			inbound.resumeOnce.Do(func() { close(inbound.resume) })
			request.Op = "status"
			response = authorityHCHandle(a, domains, request)
		} else {
			response = authorityHCHandle(a, domains, request)
		}
		if err := encoder.Encode(response); err != nil {
			t.Fatal(err)
		}
	}
}

func authorityHCHandle(a *Authority, domains map[string]*authorityHCDomain, request authorityHCRequest) authorityHCResponse {
	response := authorityHCResponse{ID: request.ID, Op: request.Op}
	var err error
	response.EntryStatus = a.Status()
	response.EntryHashiCorp, _ = a.HashiCorpStatus()
	if fence, ok := a.MigrationFence(); ok {
		response.FenceBefore = &fence
	}
	timeout := 10 * time.Second
	if request.Timeout > 0 {
		timeout = request.Timeout
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	switch request.Op {
	case "status":
	case "check":
		err = a.Check(ctx)
	case "capability-barrier":
		r, runtimeErr := a.hashicorpRuntime()
		if runtimeErr != nil {
			err = runtimeErr
			break
		}
		hashicorpStatus, statusErr := a.HashiCorpStatus()
		if statusErr != nil {
			err = statusErr
			break
		}
		wanted := append(append(append([]hashicorpraft.Capability(nil), hashicorpCrossEngineFenceCapabilities...),
			hashicorpraft.Capability{Name: "compactfs.authority.migration-operation-hold", Version: 1}),
			hashicorpServingDrainV2Capability)
		err = r.node.AllVoterCapabilityBarrier(ctx, hashicorpStatus.Term, wanted)
	case "view":
		err = a.ViewBarrier(ctx, func(status Status) error {
			response.ViewCallbacks++
			response.ViewStatus = &status
			return nil
		})
	case "leader-barrier":
		err = a.LeaderBarrier(ctx)
	case "install-fence":
		if request.Fence == nil {
			err = errors.New("test migration fence required")
		} else {
			err = a.InstallMigrationFence(ctx, *request.Fence)
		}
	case "clear-fence":
		err = a.ClearMigrationFence(ctx, request.MigrationID)
	case "operation-begin":
		var operation MigrationOperation
		operation, err = a.BeginMigrationOperation(ctx, request.MigrationID, request.Token)
		if err == nil {
			response.Operation = &operation
		}
	case "operation-end":
		if request.Operation == nil {
			err = errors.New("test migration operation required")
		} else {
			err = a.EndMigrationOperation(ctx, *request.Operation)
		}
	case "transact":
		var result Result
		result, err = a.Transact(ctx, request.Domain, func(context.Context, uint64) ([]byte, error) {
			return []byte(request.Payload), nil
		})
		if err == nil {
			response.Result = &result
		}
	case "stale-term-enforced":
		var result Result
		result, err = authorityHCStaleTermTransact(ctx, a, request.Domain, request.Payload, request.ExpectedTerm, false)
		if err == nil {
			response.Result = &result
		}
	case "stale-term-bypass":
		var result Result
		result, err = authorityHCStaleTermTransact(ctx, a, request.Domain, request.Payload, request.ExpectedTerm, true)
		if err == nil {
			response.Result = &result
		}
	case "snapshot":
		err = a.CreateHashiCorpSnapshot(ctx)
	case "deactivate":
		err = a.Deactivate(ctx)
	case "poison":
		r, runtimeErr := a.hashicorpRuntime()
		if runtimeErr != nil {
			err = runtimeErr
			break
		}
		_, err = r.node.Propose(ctx, []byte("deliberately-invalid-authority-command"))
		if err != nil {
			err = mapHashicorpProposalError(err)
		}
	default:
		err = fmt.Errorf("unknown operation %q", request.Op)
	}
	response.Status = a.Status()
	if fence, ok := a.MigrationFence(); ok {
		response.FenceAfter = &fence
	}
	response.RaftError = a.RaftStatus().Error
	a.mu.RLock()
	if runtime := a.hashicorp; runtime != nil {
		if poison := runtime.poisoned(); poison != nil {
			response.PoisonError = poison.Error()
		}
	}
	a.mu.RUnlock()
	response.Domains = make(map[string]uint64, len(domains))
	response.Restores = make(map[string]uint64, len(domains))
	response.Values = make(map[string]string)
	for domain, state := range domains {
		state.mu.Lock()
		applied, restores := state.applied, state.restores
		for key, value := range state.values {
			response.Values[domain+"/"+key] = value
		}
		state.mu.Unlock()
		response.Domains[domain] = applied
		response.Restores[domain] = restores
	}
	if hc, hcErr := a.HashiCorpStatus(); hcErr == nil {
		response.HashiCorp = hc
	}
	if err != nil {
		response.Error = err.Error()
		response.NotLeader = errors.Is(err, ErrNotLeader)
		response.NotReady = errors.Is(err, ErrNotReady)
		response.Indeterminate = errors.Is(err, ErrIndeterminate)
		response.DeadlineExceeded = errors.Is(err, context.DeadlineExceeded)
	}
	return response
}

// authorityHCStaleTermTransact is test-only control flow. enforce uses the
// same explicit-term gate as production; bypass hands the same stale term to
// Node.Propose, which deliberately has no caller-term check.
func authorityHCStaleTermTransact(ctx context.Context, a *Authority, domain, payload string, expectedTerm uint64, bypass bool) (Result, error) {
	r, err := a.hashicorpRuntime()
	if err != nil {
		return Result{}, err
	}
	s := a.Status()
	if s.Role != Leader || s.Term == 0 {
		return Result{}, ErrNotLeader
	}
	if !bypass && expectedTerm != s.Term {
		return Result{}, fmt.Errorf("%w: expected %d, current %d", ErrNotLeader, expectedTerm, s.Term)
	}
	if !s.Active {
		return Result{}, ErrNotReady
	}
	entry := Entry{Sequence: s.Last + 1, Epoch: s.Epoch, Incarnation: s.Incarnation, Domain: domain, Payload: []byte(payload), Previous: s.HeadHash}
	entry.Hash = entryHash(entry)
	data, err := EncodeCommand(entry)
	if err != nil {
		return Result{}, err
	}
	var proposal hashicorpraft.Proposal
	if bypass {
		proposal, err = r.node.Propose(ctx, data)
	} else {
		proposal, err = r.node.ProposeInTerm(ctx, expectedTerm, data)
	}
	if err != nil {
		return Result{}, err
	}
	if proposal.Index == 0 {
		return Result{}, ErrIndeterminate
	}
	return Result{Sequence: entry.Sequence, Epoch: entry.Epoch, Incarnation: entry.Incarnation}, nil
}

type authorityHCProcess struct {
	t        *testing.T
	spec     authorityHCProcessSpec
	cmd      *exec.Cmd
	stdin    io.WriteCloser
	lines    chan string
	stderr   lockedAuthorityHCBuffer
	done     chan struct{}
	waitErr  error
	killOnce sync.Once
	logMu    sync.Mutex
	logs     strings.Builder
}

type lockedAuthorityHCBuffer struct {
	mu sync.Mutex
	b  strings.Builder
}

func (b *lockedAuthorityHCBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.Write(p)
}

func (b *lockedAuthorityHCBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.String()
}

func startAuthorityHCProcess(t *testing.T, spec authorityHCProcessSpec) *authorityHCProcess {
	t.Helper()
	_ = os.Remove(filepath.Join(spec.Directory, "ready"))
	raw, err := json.Marshal(spec)
	if err != nil {
		t.Fatal(err)
	}
	specFile := filepath.Join(spec.Directory, "process-spec.json")
	if err = os.WriteFile(specFile, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	processName := os.Args[0]
	processArgs := []string{"-test.run=^TestAuthorityHashiCorpProcessHelper$", "-test.count=1", "-test.timeout=180s"}
	if spec.NetNS != "" {
		ipPath, lookErr := exec.LookPath("ip")
		if lookErr != nil {
			t.Fatalf("network namespace %s requires iproute2: %v", spec.NetNS, lookErr)
		}
		processName = ipPath
		processArgs = append([]string{"netns", "exec", spec.NetNS, os.Args[0]}, processArgs...)
	}
	cmd := exec.Command(processName, processArgs...)
	cmd.Env = append(os.Environ(), authorityHCHelperEnv+"=1", authorityHCHelperSpec+"="+specFile, "GOMAXPROCS=2")
	// Never inherit a listener selection accidentally from a parent helper.
	cmd.Env = append(cmd.Env, authorityHCListenerFD+"=")
	if spec.listener != nil {
		if spec.NetNS != "" || spec.listener.Addr().String() != spec.Bind {
			t.Fatal("reserved listener must match the helper's host-loopback bind")
		}
		file, fileErr := spec.listener.File()
		if fileErr != nil {
			t.Fatal(fileErr)
		}
		defer file.Close()
		cmd.ExtraFiles = []*os.File{file}
		cmd.Env = append(cmd.Env, authorityHCListenerFD+"=3")
	}
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	process := &authorityHCProcess{t: t, spec: spec, cmd: cmd, stdin: stdin, lines: make(chan string, 64), done: make(chan struct{})}
	cmd.Stderr = &process.stderr
	if err = cmd.Start(); err != nil {
		t.Fatalf("start %s: %v", spec.NodeID, err)
	}
	t.Cleanup(func() { process.kill() })
	go func() {
		scanner := bufio.NewScanner(stdout)
		for scanner.Scan() {
			process.logMu.Lock()
			process.logs.WriteString(scanner.Text())
			process.logs.WriteByte('\n')
			process.logMu.Unlock()
			process.lines <- scanner.Text()
		}
		close(process.lines)
	}()
	go func() {
		process.waitErr = cmd.Wait()
		close(process.done)
	}()
	deadline := time.NewTimer(20 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-process.done:
			t.Fatalf("%s exited before ready: %v\nstdout:\n%s\nstderr:\n%s", spec.NodeID, process.waitErr, process.output(), process.stderr.String())
		case <-ticker.C:
			if ready, readErr := os.ReadFile(filepath.Join(spec.Directory, "ready")); readErr == nil && string(ready) == "ready\n" {
				return process
			}
		case <-deadline.C:
			process.kill()
			t.Fatalf("%s readiness timeout\nstdout:\n%s\nstderr:\n%s", spec.NodeID, process.output(), process.stderr.String())
		}
	}
}

func (p *authorityHCProcess) output() string {
	p.logMu.Lock()
	defer p.logMu.Unlock()
	return p.logs.String()
}

func (p *authorityHCProcess) call(request authorityHCRequest) (authorityHCResponse, error) {
	raw, err := json.Marshal(request)
	if err != nil {
		return authorityHCResponse{}, err
	}
	if _, err = p.stdin.Write(append(raw, '\n')); err != nil {
		return authorityHCResponse{}, err
	}
	timer := time.NewTimer(15 * time.Second)
	defer timer.Stop()
	for {
		select {
		case line, ok := <-p.lines:
			if !ok {
				return authorityHCResponse{}, fmt.Errorf("process %s closed stdout: %v", p.spec.NodeID, p.waitErr)
			}
			var response authorityHCResponse
			if json.Unmarshal([]byte(line), &response) != nil || response.ID != request.ID || response.Status.NodeID == "" {
				continue
			}
			return response, nil
		case <-timer.C:
			return authorityHCResponse{}, fmt.Errorf("process %s request %d timed out: %s", p.spec.NodeID, request.ID, p.stderr.String())
		case <-p.done:
			return authorityHCResponse{}, fmt.Errorf("process %s exited: %v: %s", p.spec.NodeID, p.waitErr, p.stderr.String())
		}
	}
}

func (p *authorityHCProcess) kill() {
	if p == nil {
		return
	}
	p.killOnce.Do(func() {
		exitedBeforeStop := false
		select {
		case <-p.done:
			exitedBeforeStop = true
		default:
		}
		if p.stdin != nil {
			_ = p.stdin.Close()
		}
		if !exitedBeforeStop && p.cmd != nil && p.cmd.Process != nil {
			_ = syscall.Kill(-p.cmd.Process.Pid, syscall.SIGKILL)
		}
		select {
		case <-p.done:
			if exitedBeforeStop {
				p.t.Errorf("%s child exited before intentional shutdown: %v\nstdout:\n%s\nstderr:\n%s", p.spec.NodeID, p.waitErr, p.output(), p.stderr.String())
			}
			if strings.Contains(p.stderr.String(), "WARNING: DATA RACE") {
				p.t.Errorf("%s child reported a data race:\n%s", p.spec.NodeID, p.stderr.String())
			}
			if p.waitErr != nil {
				var exit *exec.ExitError
				killed := false
				if errors.As(p.waitErr, &exit) {
					status, ok := exit.Sys().(syscall.WaitStatus)
					killed = ok && status.Signaled() && status.Signal() == syscall.SIGKILL
				}
				if !killed {
					p.t.Errorf("%s child exited unexpectedly: %v\nstdout:\n%s\nstderr:\n%s", p.spec.NodeID, p.waitErr, p.output(), p.stderr.String())
				}
			}
		case <-time.After(10 * time.Second):
			p.t.Errorf("%s did not exit after SIGKILL", p.spec.NodeID)
		}
	})
}

type authorityHCTestTLS struct {
	caFile string
	ca     *x509.Certificate
	key    *ecdsa.PrivateKey
	pins   map[string]string
}

func buildAuthorityHCTestTLS(t *testing.T, root string, ids []string) authorityHCTestTLS {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber: serial, Subject: pkix.Name{CommonName: "authority-hashicorp-test-ca"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(24 * time.Hour),
		IsCA: true, BasicConstraintsValid: true,
		KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageCRLSign | x509.KeyUsageDigitalSignature,
	}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	ca, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	caFile := filepath.Join(root, "ca.pem")
	if err = os.WriteFile(caFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	fixture := authorityHCTestTLS{caFile: caFile, ca: ca, key: key, pins: make(map[string]string)}
	for _, id := range ids {
		leaf, fingerprint := issueAuthorityHCLeaf(t, ca, key, id)
		fixture.pins[id] = fingerprint
		leafKey := leaf.PrivateKey.(*ecdsa.PrivateKey)
		keyDER, err := x509.MarshalECPrivateKey(leafKey)
		if err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(filepath.Join(root, id+".crt"), pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leaf.Certificate[0]}), 0o600); err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(filepath.Join(root, id+".key"), pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return fixture
}

func issueAuthorityHCLeaf(t *testing.T, ca *x509.Certificate, caKey *ecdsa.PrivateKey, id string) (tls.Certificate, string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber: serial, Subject: pkix.Name{CommonName: id},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(24 * time.Hour),
		KeyUsage:    x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		IPAddresses: []net.IP{net.ParseIP("127.0.0.1")}, DNSNames: []string{"localhost", "authority-hashicorp-test"},
	}
	der, err := x509.CreateCertificate(rand.Reader, template, ca, &key.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := tls.X509KeyPair(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}))
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(der)
	return leaf, hex.EncodeToString(sum[:])
}

func loadAuthorityHCTransport(spec authorityHCProcessSpec) (*hashicorpraft.SecureTransport, error) {
	cert, err := tls.LoadX509KeyPair(spec.CertFile, spec.KeyFile)
	if err != nil {
		return nil, err
	}
	caPEM, err := os.ReadFile(spec.CAFile)
	if err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caPEM) {
		return nil, errors.New("CA file has no certificates")
	}
	serverName := spec.ServerName
	if serverName == "" {
		serverName = "127.0.0.1"
	}
	return &hashicorpraft.SecureTransport{
		Certificate: cert, RootCAs: pool, ServerName: serverName,
		PeerCertificates: spec.Peers, HandshakeTimeout: 3 * time.Second,
	}, nil
}

// reserveAuthorityHCListener keeps the port bound from allocation through every
// helper restart. The parent never accepts; children inherit a duplicated FD and
// the ordinary mTLS transport owns each child copy. During a killed helper's
// absence TCP connects may queue in the kernel backlog, but no Raft request can
// be accepted or acknowledged until a helper is running again.
func reserveAuthorityHCListener(t *testing.T) *net.TCPListener {
	t.Helper()
	listener, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.ParseIP("127.0.0.1")})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	return listener
}

func TestAuthorityHashiCorpThreeProcessFailoverSnapshot(t *testing.T) {
	if os.Getenv(authorityHCHelperEnv) == "1" {
		t.Skip("helper process")
	}
	root := t.TempDir()
	ids := []string{"authority-1", "authority-2", "authority-3"}
	tlsFixture := buildAuthorityHCTestTLS(t, root, ids)
	listeners := []*net.TCPListener{reserveAuthorityHCListener(t), reserveAuthorityHCListener(t), reserveAuthorityHCListener(t)}
	addresses := make([]string, len(listeners))
	for i, listener := range listeners {
		addresses[i] = listener.Addr().String()
	}
	members := make([]hashicorpraft.Member, len(ids))
	for i := range ids {
		members[i] = hashicorpraft.Member{ID: ids[i], Address: addresses[i]}
	}
	specs := make([]authorityHCProcessSpec, len(ids))
	for i := range ids {
		specs[i] = authorityHCProcessSpec{
			Directory: filepath.Join(root, ids[i]), ClusterID: "authority-hashicorp-process",
			NodeID: ids[i], PeerNodeID: "raft:authority-hashicorp-process", Incarnation: "process-generation",
			Epoch: 9, GroupID: "authority-hashicorp-group", Generation: 4,
			Bind: addresses[i], Advertise: addresses[i], Members: members,
			listener: listeners[i],
			CertFile: filepath.Join(root, ids[i]+".crt"), KeyFile: filepath.Join(root, ids[i]+".key"),
			CAFile: tlsFixture.caFile, Peers: tlsFixture.pins,
		}
		if err := os.Mkdir(specs[i].Directory, 0o700); err != nil {
			t.Fatal(err)
		}
	}
	processes := make(map[string]*authorityHCProcess, len(ids))
	for i := range specs {
		processes[specs[i].NodeID] = startAuthorityHCProcess(t, specs[i])
	}
	leader := waitAuthorityHCLeader(t, processes, 40*time.Second)
	capability := mustAuthorityHCCall(t, leader, authorityHCRequest{ID: 90, Op: "capability-barrier", Timeout: 10 * time.Second})
	if capability.Error != "" {
		t.Fatalf("all-voter capability barrier: %+v", capability)
	}
	leaderStatus := mustAuthorityHCStatus(t, leader)
	if leaderStatus.Status.Last != 0 {
		t.Fatalf("fresh leader has committed entries: %+v", leaderStatus.Status)
	}
	for id, process := range processes {
		if process == leader {
			continue
		}
		response := mustAuthorityHCCall(t, process, authorityHCRequest{Op: "transact", Domain: "namespace", Payload: `{"key":"forbidden","value":"follower"}`})
		if !response.NotLeader {
			t.Fatalf("follower %s accepted write: %+v", id, response)
		}
	}

	commands := []authorityHCRequest{
		{Op: "transact", Domain: "namespace", Payload: `{"key":"namespace:root","value":"created"}`},
		{Op: "transact", Domain: "inode-attributes", Payload: `{"key":"inode:1","value":"mode=0644,size=0,generation=1"}`},
		{Op: "transact", Domain: "writer-lease", Payload: `{"key":"writer:lease-1","value":"epoch=9,fence=7,ttl=30s"}`},
	}
	for i := range commands {
		commands[i].ID = 100 + i
		response := mustAuthorityHCCall(t, leader, commands[i])
		if response.Error != "" || response.Result == nil || response.Result.Sequence != uint64(i+1) {
			t.Fatalf("command %d failed: %+v", i, response)
		}
	}
	head := waitAuthorityHCConverged(t, processes, 3, 30*time.Second)
	if err := mustAuthorityHCCall(t, leader, authorityHCRequest{ID: 200, Op: "snapshot"}).Error; err != "" {
		t.Fatalf("snapshot: %s", err)
	}
	postSnapshot := mustAuthorityHCCall(t, leader, authorityHCRequest{ID: 201, Op: "transact", Domain: "writer-lease", Payload: `{"key":"writer:lease-1","value":"epoch=9,fence=7,ttl=30s,renewed=true"}`})
	if postSnapshot.Error != "" || postSnapshot.Result == nil || postSnapshot.Result.Sequence != 4 {
		t.Fatalf("post-snapshot command: %+v", postSnapshot)
	}
	head = waitAuthorityHCConverged(t, processes, 4, 30*time.Second)
	leaderStatus = mustAuthorityHCStatus(t, leader)
	oldTerm, oldLeaderID := leaderStatus.HashiCorp.Term, leader.spec.NodeID
	leader.kill()
	delete(processes, oldLeaderID)
	newLeader := waitAuthorityHCLeader(t, processes, 50*time.Second)
	newLeaderStatus := mustAuthorityHCStatus(t, newLeader)
	if newLeaderStatus.HashiCorp.Term <= oldTerm {
		t.Fatalf("new leader term %d did not advance past %d", newLeaderStatus.HashiCorp.Term, oldTerm)
	}
	afterFailover := mustAuthorityHCCall(t, newLeader, authorityHCRequest{ID: 300, Op: "transact", Domain: "namespace", Payload: `{"key":"namespace:after-failover","value":"created"}`})
	if afterFailover.Error != "" || afterFailover.Result == nil || afterFailover.Result.Sequence != 5 {
		t.Fatalf("post-failover command: %+v", afterFailover)
	}
	head = waitAuthorityHCConverged(t, processes, 5, 30*time.Second)
	oldLeaderSpec := specs[indexOfAuthorityHC(specs, oldLeaderID)]
	removeAuthorityHCDomainState(t, oldLeaderSpec.Directory)
	restarted := startAuthorityHCProcess(t, oldLeaderSpec)
	processes[oldLeaderID] = restarted
	waitAuthorityHCConverged(t, processes, 5, 40*time.Second)
	if restartedStatus := mustAuthorityHCStatus(t, restarted); restartedStatus.Status.HeadHash != head {
		t.Fatalf("restarted leader head=%s want=%s", restartedStatus.Status.HeadHash, head)
	}
	assertAuthorityHCDomains(t, restarted, 5, map[string]uint64{
		"namespace": 5, "inode-attributes": 2, "writer-lease": 4,
	}, true)
	if restarted.spec.Directory != oldLeaderSpec.Directory {
		t.Fatalf("restart changed directory: %s != %s", restarted.spec.Directory, oldLeaderSpec.Directory)
	}

	// Repeating the restart from the same snapshot and log tail must be
	// idempotent: the durable Authority watermark is ahead of the snapshot,
	// yet the verified prefix is replayed and converges to the same cut.
	restarted.kill()
	removeAuthorityHCDomainState(t, oldLeaderSpec.Directory)
	restartedAgain := startAuthorityHCProcess(t, oldLeaderSpec)
	processes[oldLeaderID] = restartedAgain
	if head = waitAuthorityHCConverged(t, processes, 5, 40*time.Second); head == "" {
		t.Fatal("second idempotent restart did not converge")
	}
	assertAuthorityHCDomains(t, restartedAgain, 5, map[string]uint64{
		"namespace": 5, "inode-attributes": 2, "writer-lease": 4,
	}, true)
	if values := mustAuthorityHCStatus(t, restartedAgain).Values; values["namespace/namespace:root"] != "created" ||
		values["writer-lease/writer:lease-1"] != "epoch=9,fence=7,ttl=30s,renewed=true" {
		t.Fatalf("restart did not reconstruct domain values: %+v", values)
	}

	// The restarted node must restore its own durable snapshot and replay only
	// the unapplied tail. A fresh command must use exactly the next sequence.
	if err := mustAuthorityHCCall(t, newLeader, authorityHCRequest{ID: 400, Op: "snapshot"}).Error; err != "" {
		t.Fatalf("second snapshot: %s", err)
	}
	postSnapshotTail := mustAuthorityHCCall(t, newLeader, authorityHCRequest{ID: 401, Op: "transact", Domain: "writer-lease", Payload: `{"key":"writer:lease-1","value":"epoch=9,fence=7,ttl=30s,renewed=2"}`})
	if postSnapshotTail.Error != "" || postSnapshotTail.Result == nil || postSnapshotTail.Result.Sequence != 6 {
		t.Fatalf("snapshot tail command: %+v", postSnapshotTail)
	}
	if head = waitAuthorityHCConverged(t, processes, 6, 30*time.Second); head == "" {
		t.Fatal("snapshot tail did not converge")
	}
	newLeader.kill()
	delete(processes, newLeader.spec.NodeID)
	snapshotLeaderSpec := specs[indexOfAuthorityHC(specs, newLeader.spec.NodeID)]
	removeAuthorityHCDomainState(t, snapshotLeaderSpec.Directory)
	snapshotRestarted := startAuthorityHCProcess(t, snapshotLeaderSpec)
	processes[newLeader.spec.NodeID] = snapshotRestarted
	if head = waitAuthorityHCConverged(t, processes, 6, 40*time.Second); head == "" {
		t.Fatal("restarted snapshot node did not catch up")
	}
	snapshotRestartedStatus := mustAuthorityHCStatus(t, snapshotRestarted)
	if snapshotRestartedStatus.Status.Last != 6 {
		t.Fatalf("snapshot/log replay did not retain the applied tail: %+v", snapshotRestartedStatus.Status)
	}
	assertAuthorityHCDomains(t, snapshotRestarted, 6, map[string]uint64{
		"namespace": 5, "inode-attributes": 2, "writer-lease": 6,
	}, true)
	if values := snapshotRestartedStatus.Values; values["writer-lease/writer:lease-1"] != "epoch=9,fence=7,ttl=30s,renewed=2" {
		t.Fatalf("snapshot plus tail did not replay the latest writer lease: %+v", values)
	}
	if !authorityHCAllDomainsRestored(snapshotRestartedStatus.Restores, []string{"namespace", "inode-attributes", "writer-lease"}) {
		t.Fatalf("restart did not execute the durable snapshot restore: %+v", snapshotRestartedStatus)
	}
	recoveredLeader := waitAuthorityHCLeader(t, processes, 50*time.Second)
	preNegative := mustAuthorityHCStatus(t, recoveredLeader)
	stale := mustAuthorityHCCall(t, recoveredLeader, authorityHCRequest{ID: 500, Op: "stale-term-enforced", Domain: "inode-attributes", ExpectedTerm: oldTerm, Payload: `{"key":"inode:1","value":"stale-writer"}`})
	if !stale.NotLeader || stale.Error == "" {
		t.Fatalf("stale expected term was not rejected: %+v", stale)
	}
	if after := mustAuthorityHCStatus(t, recoveredLeader); after.Status.HeadHash != preNegative.Status.HeadHash || after.Status.Last != preNegative.Status.Last {
		t.Fatalf("rejected stale term changed state: before=%+v after=%+v", preNegative.Status, after.Status)
	}
	bypass := mustAuthorityHCCall(t, recoveredLeader, authorityHCRequest{ID: 501, Op: "stale-term-bypass", Domain: "inode-attributes", ExpectedTerm: oldTerm, Payload: `{"key":"inode:1","value":"stale-writer-bypass-committed"}`})
	if bypass.Error != "" || bypass.Result == nil || bypass.Result.Sequence != preNegative.Status.Last+1 {
		t.Fatalf("term-check bypass did not commit: %+v", bypass)
	}
	head = waitAuthorityHCConverged(t, processes, preNegative.Status.Last+1, 30*time.Second)
	_ = head

	// A deliberately malformed committed command must poison every Authority
	// FSM and prevent any later write from being acknowledged.
	poison := mustAuthorityHCCall(t, recoveredLeader, authorityHCRequest{ID: 600, Op: "poison"})
	if !poison.Indeterminate || poison.Error == "" {
		t.Fatalf("invalid command did not report committed/indeterminate: %+v", poison)
	}
	waitAuthorityHCPoisoned(t, processes, 20*time.Second)
	postPoison := mustAuthorityHCCall(t, recoveredLeader, authorityHCRequest{ID: 601, Op: "transact", Domain: "namespace", Payload: `{"key":"after-poison","value":"forbidden"}`})
	if !postPoison.NotReady || postPoison.PoisonError == "" {
		t.Fatalf("poisoned Authority did not fail closed: %+v", postPoison)
	}
}

func TestAuthorityHashiCorpThreeProcessMigrationOperationHold(t *testing.T) {
	if os.Getenv(authorityHCHelperEnv) == "1" {
		t.Skip("helper process")
	}
	root := t.TempDir()
	ids := []string{"authority-op-1", "authority-op-2", "authority-op-3"}
	tlsFixture := buildAuthorityHCTestTLS(t, root, ids)
	listeners := []*net.TCPListener{reserveAuthorityHCListener(t), reserveAuthorityHCListener(t), reserveAuthorityHCListener(t)}
	addresses := make([]string, len(listeners))
	for i, listener := range listeners {
		addresses[i] = listener.Addr().String()
	}
	members := make([]hashicorpraft.Member, len(ids))
	for i := range ids {
		members[i] = hashicorpraft.Member{ID: ids[i], Address: addresses[i]}
	}
	processes := make(map[string]*authorityHCProcess, len(ids))
	specs := make([]authorityHCProcessSpec, len(ids))
	for i := range ids {
		specs[i] = authorityHCProcessSpec{
			Directory: filepath.Join(root, ids[i]), ClusterID: "authority-operation-process",
			NodeID: ids[i], PeerNodeID: "raft:authority-operation-process", Incarnation: "operation-generation",
			Epoch: 9, GroupID: "authority-operation-group", Generation: 4,
			Bind: addresses[i], Advertise: addresses[i], Members: members, listener: listeners[i],
			CertFile: filepath.Join(root, ids[i]+".crt"), KeyFile: filepath.Join(root, ids[i]+".key"),
			CAFile: tlsFixture.caFile, Peers: tlsFixture.pins,
		}
		if err := os.Mkdir(specs[i].Directory, 0o700); err != nil {
			t.Fatal(err)
		}
		processes[ids[i]] = startAuthorityHCProcess(t, specs[i])
	}
	leader := waitAuthorityHCLeader(t, processes, 40*time.Second)
	write := mustAuthorityHCCall(t, leader, authorityHCRequest{ID: 701, Op: "transact", Domain: "namespace", Payload: `{"key":"operation","value":"held"}`})
	if write.Error != "" || write.Result == nil || write.Result.Sequence != 1 {
		t.Fatalf("seed write: %+v", write)
	}
	status := mustAuthorityHCStatus(t, leader).Status
	fence := &MigrationFence{
		Format: migrationFenceFormat, FormatVersion: migrationFenceVersion,
		MigrationID: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", AuthorityMigrationID: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", NativeMigrationID: "cccccccccccccccccccccccccccccccc",
		Destination: MigrationEngine{Engine: EngineHashiCorpRaft, Version: EngineVersionV1},
		Source:      MigrationCut{Engine: EngineHashiCorpRaft, EngineVersion: EngineVersionV1, ClusterID: status.ClusterID, NodeID: status.NodeID, Incarnation: status.Incarnation, Epoch: status.Epoch, Last: status.Last, Committed: status.Committed, Applied: status.Applied, HeadHash: status.HeadHash},
	}
	if response := mustAuthorityHCCall(t, leader, authorityHCRequest{ID: 702, Op: "install-fence", Fence: fence}); response.Error != "" {
		t.Fatalf("install fence: %+v", response)
	}
	token := "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	begin := mustAuthorityHCCall(t, leader, authorityHCRequest{ID: 703, Op: "operation-begin", MigrationID: fence.MigrationID, Token: token})
	if begin.Error != "" || begin.Operation == nil || begin.Operation.Token != token {
		t.Fatalf("begin operation: %+v", begin)
	}
	deadline := time.Now().Add(10 * time.Second)
	for id, process := range processes {
		for {
			status := mustAuthorityHCStatus(t, process)
			if status.FenceAfter != nil && status.FenceAfter.OperationToken == token {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("member %s did not retain operation token: %+v", id, status)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	blocked := mustAuthorityHCCall(t, leader, authorityHCRequest{ID: 704, Op: "clear-fence", MigrationID: fence.MigrationID})
	if blocked.Error == "" || !strings.Contains(blocked.Error, "operation hold is active") {
		t.Fatalf("clear bypassed operation hold: %+v", blocked)
	}
	ended := mustAuthorityHCCall(t, leader, authorityHCRequest{ID: 705, Op: "operation-end", Operation: begin.Operation})
	if ended.Error != "" {
		t.Fatalf("end operation: %+v", ended)
	}
	cleared := mustAuthorityHCCall(t, leader, authorityHCRequest{ID: 706, Op: "clear-fence", MigrationID: fence.MigrationID})
	if cleared.Error != "" {
		t.Fatalf("clear after operation: %+v", cleared)
	}
}

func removeAuthorityHCDomainState(t *testing.T, directory string) {
	t.Helper()
	for _, domain := range []string{"namespace", "inode-attributes", "writer-lease"} {
		path := filepath.Join(directory, "domain-"+domain+".json")
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("remove %s: %v", path, err)
		}
	}
}

func assertAuthorityHCDomains(t *testing.T, process *authorityHCProcess, sequence uint64, want map[string]uint64, requireRestore bool) {
	t.Helper()
	response := mustAuthorityHCStatus(t, process)
	if response.Status.Last != sequence || response.Status.Committed != sequence || response.Status.Applied != sequence {
		t.Fatalf("%s cut=%d/%d/%d, want %d: %+v", process.spec.NodeID,
			response.Status.Last, response.Status.Committed, response.Status.Applied, sequence, response.Status)
	}
	for domain, applied := range want {
		if response.Domains[domain] != applied {
			t.Fatalf("%s domain %s applied=%d, want %d: %+v", process.spec.NodeID,
				domain, response.Domains[domain], applied, response.Domains)
		}
	}
	if requireRestore {
		domains := make([]string, 0, len(want))
		for domain := range want {
			domains = append(domains, domain)
		}
		if !authorityHCAllDomainsRestored(response.Restores, domains) {
			t.Fatalf("%s did not execute a durable snapshot participant restore: %+v", process.spec.NodeID, response.Restores)
		}
	}
}

func authorityHCAllDomainsRestored(counts map[string]uint64, domains []string) bool {
	for _, domain := range domains {
		if counts[domain] == 0 {
			return false
		}
	}
	return true
}

func indexOfAuthorityHC(specs []authorityHCProcessSpec, id string) int {
	for i := range specs {
		if specs[i].NodeID == id {
			return i
		}
	}
	return -1
}

func mustAuthorityHCCall(t *testing.T, process *authorityHCProcess, request authorityHCRequest) authorityHCResponse {
	t.Helper()
	response, err := process.call(request)
	if err != nil {
		t.Fatalf("%s: %v\n%s", process.spec.NodeID, err, process.stderr.String())
	}
	return response
}

func mustAuthorityHCStatus(t *testing.T, process *authorityHCProcess) authorityHCResponse {
	t.Helper()
	return mustAuthorityHCCall(t, process, authorityHCRequest{ID: int(time.Now().UnixNano() & 0x7fffffff), Op: "status"})
}

func waitAuthorityHCLeader(t *testing.T, processes map[string]*authorityHCProcess, timeout time.Duration) *authorityHCProcess {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		var active []*authorityHCProcess
		for _, process := range processes {
			response, err := process.call(authorityHCRequest{ID: int(time.Now().UnixNano() & 0x7fffffff), Op: "status"})
			if err != nil {
				continue
			}
			if response.HashiCorp.State == "Leader" && response.Status.Active {
				active = append(active, process)
			}
		}
		if len(active) == 1 {
			return active[0]
		}
		if len(active) > 1 {
			t.Fatalf("multiple active HashiCorp Authority leaders: %s", authorityHCDiagnostics(processes))
		}
		time.Sleep(50 * time.Millisecond)
	}
	for id, process := range processes {
		response, err := process.call(authorityHCRequest{ID: 1, Op: "status"})
		t.Logf("leader wait %s: response=%+v err=%v stderr=%s", id, response, err, process.stderr.String())
	}
	t.Fatalf("no active HashiCorp Authority leader within %s", timeout)
	return nil
}

func waitAuthorityHCConverged(t *testing.T, processes map[string]*authorityHCProcess, sequence uint64, timeout time.Duration) string {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var head string
	for time.Now().Before(deadline) {
		all := true
		head = ""
		for _, process := range processes {
			response, err := process.call(authorityHCRequest{ID: int(time.Now().UnixNano() & 0x7fffffff), Op: "status"})
			if err != nil {
				all = false
				break
			}
			if response.Status.Last != sequence || response.Status.Applied != sequence || response.Status.Committed != sequence {
				all = false
				break
			}
			if head == "" {
				head = response.Status.HeadHash
			} else if head != response.Status.HeadHash {
				all = false
				break
			}
		}
		if all && head != "" {
			return head
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("cluster did not converge to sequence %d: %s", sequence, authorityHCDiagnostics(processes))
	return ""
}

func waitAuthorityHCPoisoned(t *testing.T, processes map[string]*authorityHCProcess, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		all := true
		for _, process := range processes {
			response, err := process.call(authorityHCRequest{ID: int(time.Now().UnixNano() & 0x7fffffff), Op: "status"})
			if err != nil || response.Status.Active || response.Status.Ready || response.PoisonError == "" {
				all = false
				break
			}
		}
		if all {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("not every process poisoned: %s", authorityHCDiagnostics(processes))
}

func authorityHCDiagnostics(processes map[string]*authorityHCProcess) string {
	var lines []string
	for id, process := range processes {
		response, err := process.call(authorityHCRequest{ID: 1, Op: "status"})
		lines = append(lines, fmt.Sprintf("%s: status=%+v hc=%+v domains=%+v err=%v stderr=%s", id, response.Status, response.HashiCorp, response.Domains, err, process.stderr.String()))
	}
	return strings.Join(lines, "\n")
}
