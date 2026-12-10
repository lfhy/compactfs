//go:build linux

package files

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
	cm "github.com/lfhy/compactfs/fs/cluster/authority"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
	"github.com/lfhy/compactfs/fs/cluster/placement"
	"github.com/lfhy/compactfs/fs/cluster/writerlease"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/lfhy/compactfs/fs/replica"
	"github.com/lfhy/compactfs/utils"
	"github.com/lfhy/compactfs/utils/raft"
	"github.com/zeebo/xxh3"
	bolt "go.etcd.io/bbolt"
)

const (
	wholeFileCrashRootEnv     = "COMPACTFS_FILES_NATIVE_CRASH_ROOT"
	wholeFileCrashStageEnv    = "COMPACTFS_FILES_NATIVE_CRASH_STAGE"
	wholeFileCrashRangeEnv    = "COMPACTFS_FILES_NATIVE_CRASH_RANGE"
	wholeFileCrashFusedEnv    = "COMPACTFS_FILES_NATIVE_CRASH_FUSED"
	wholeFileCrashCoalesceEnv = "COMPACTFS_FILES_NATIVE_CRASH_SCALAR_COALESCE"
	wholeFileCrashCount       = 8
)

type wholeFileCrashCommand struct {
	Domain        string `json:"domain"`
	Payload       []byte `json:"payload"`
	PayloadSHA256 string `json:"payload_sha256"`
}

type wholeFileCrashWitness struct {
	PID                  int                     `json:"pid"`
	Stage                string                  `json:"stage"`
	NativeRange          bool                    `json:"native_range"`
	FusedRelease         bool                    `json:"fused_release"`
	ScalarCoalesce       bool                    `json:"scalar_coalesce"`
	CoalesceAuto         bool                    `json:"coalesce_auto"`
	CoalesceBatches      uint64                  `json:"coalesce_batches"`
	CoalesceMaxGroup     int64                   `json:"coalesce_max_group"`
	First                uint64                  `json:"first"`
	Last                 uint64                  `json:"last"`
	Before               cm.Status               `json:"before"`
	BeforePlacement      uint64                  `json:"before_placement"`
	BeforeNamespace      uint64                  `json:"before_namespace"`
	Commands             []wholeFileCrashCommand `json:"commands"`
	Records              []placement.Record      `json:"records"`
	Observed             cm.Status               `json:"observed"`
	Raft                 raft.Status             `json:"raft"`
	Placement            uint64                  `json:"placement"`
	Namespace            uint64                  `json:"namespace"`
	WriterLease          uint64                  `json:"writer_lease"`
	ProofAccepted        bool                    `json:"proof_accepted"`
	DurableClosedReplies int                     `json:"durable_closed_replies"`
}

func wholeFileCrashNamespaceSequence(w wholeFileCrashWitness) uint64 {
	if w.FusedRelease {
		return w.Last - 1
	}
	return w.Last
}

func wholeFileCrashPlacementSequence(w wholeFileCrashWitness) uint64 {
	if w.FusedRelease {
		return w.Last - 2
	}
	return w.Last - 1
}

func wholeFileCrashItems() []WholeFileWriteItem {
	items := make([]WholeFileWriteItem, wholeFileCrashCount)
	for index := range items {
		items[index] = WholeFileWriteItem{Name: fmt.Sprintf("crash-native-%d", index), Body: bytes.Repeat([]byte{byte('a' + index)}, 4096)}
	}
	return items
}

func wholeFileCrashFusedOptions(t *testing.T, fused bool, fixture **cdcConsensusFixture) (cdcConsensusNodeHooks, func(*ServerConfig)) {
	hooks := cdcConsensusNodeHooks{}
	if !fused {
		return hooks, nil
	}
	hooks.AfterLeaseRegistration = func(id string, n *cdcConsensusNode) {
		if err := n.a.RegisterNativeRangeWALSuffix([]string{"placement", "namespace"}, writerlease.Domain); err != nil {
			t.Fatalf("%s fused release range registration: %v", id, err)
		}
	}
	return hooks, func(cfg *ServerConfig) {
		cfg.FusedRelease = func(ctx context.Context, record writerlease.Record) ([]byte, bool) {
			if *fixture == nil || (*fixture).nodes["a"] == nil || !(*fixture).nodes["a"].a.RelocatableReleaseReady(ctx) {
				return nil, false
			}
			payload, err := writerlease.RelocatableReleasePayload(record)
			if err != nil {
				return nil, false
			}
			return payload, true
		}
		cfg.FusedReleaseBatch = func(ctx context.Context, records []writerlease.Record) ([]byte, bool) {
			if *fixture == nil || (*fixture).nodes["a"] == nil || !(*fixture).nodes["a"].a.RelocatableReleaseBatchReady(ctx) {
				return nil, false
			}
			payload, err := writerlease.RelocatableReleaseBatchPayload(records)
			if err != nil {
				return nil, false
			}
			return payload, true
		}
	}
}

// All three authenticated network voters and three Local Data HTTP services
// run inside the killed child. This covers whole-process loss and cold native
// recovery of the actual Files assembly; it is not three product processes,
// cross-host evidence, physical power loss, or the private native Tx/Sync gap.
func TestCreateDataWriteCloseBatchNativeSIGKILLReopens(t *testing.T) {
	for _, nativeRange := range []bool{false, true} {
		fusedValues := []bool{false}
		if nativeRange {
			fusedValues = []bool{false, true}
		}
		for _, fused := range fusedValues {
			for _, stage := range []string{"before-native", "after-native-sync", "after-proof-confirm", "after-durable-closed"} {
				t.Run(fmt.Sprintf("range-%t/fused-%t/%s", nativeRange, fused, stage), func(t *testing.T) {
					runWholeFileNativeCrashCase(t, nativeRange, fused, "", stage)
				})
			}
		}
	}
}

func TestScalarPublishCloseCoalescedNativeSIGKILLReopens(t *testing.T) {
	for _, fused := range []bool{false, true} {
		for _, stage := range []string{"before-native", "after-native-sync", "after-proof-confirm", "after-durable-closed"} {
			t.Run(fmt.Sprintf("fused-%t/%s", fused, stage), func(t *testing.T) {
				runWholeFileNativeCrashCase(t, true, fused, "explicit", stage)
			})
		}
	}
}

// TestScalarPublishCloseAutoNativeSIGKILLReopens covers the adaptive
// coalescing mode on the same eight-caller crash cuts. Auto mode must form one
// K=8 range only after overlapping admitted callers appear, then preserve the
// identical lease/fence/CAS, RF3 receipt, native Sync and durable-closed
// boundary at every SIGKILL point.
func TestScalarPublishCloseAutoNativeSIGKILLReopens(t *testing.T) {
	for _, fused := range []bool{false, true} {
		for _, stage := range []string{"before-native", "after-native-sync", "after-proof-confirm", "after-durable-closed"} {
			t.Run(fmt.Sprintf("fused-%t/%s", fused, stage), func(t *testing.T) {
				runWholeFileNativeCrashCase(t, true, fused, "auto", stage)
			})
		}
	}
}

func runWholeFileNativeCrashCase(t *testing.T, nativeRange, fused bool, coalesceMode, stage string) {
	t.Helper()
	scalarCoalesce, coalesceAuto := coalesceMode != "", coalesceMode == "auto"
	if coalesceMode != "" && coalesceMode != "explicit" && coalesceMode != "auto" {
		t.Fatalf("unknown coalesce mode %q", coalesceMode)
	}
	root := t.TempDir()
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	childTMP := filepath.Join(root, "child-tmp")
	if err := os.Mkdir(childTMP, 0700); err != nil {
		t.Fatal(err)
	}
	command := exec.Command(executable, "-test.run=^TestWholeFileNativeCrashHelper$", "-test.count=1", "-test.timeout=30s")
	command.Env = append(os.Environ(), wholeFileCrashRootEnv+"="+root, wholeFileCrashStageEnv+"="+stage, fmt.Sprintf("%s=%t", wholeFileCrashRangeEnv, nativeRange), fmt.Sprintf("%s=%t", wholeFileCrashFusedEnv, fused), wholeFileCrashCoalesceEnv+"="+coalesceMode, "TMPDIR="+childTMP, "GORACE=halt_on_error=1")
	var output bytes.Buffer
	command.Stdout, command.Stderr = &output, &output
	if err := command.Start(); err != nil {
		t.Fatal(err)
	}
	wait := make(chan error, 1)
	go func() { wait <- command.Wait() }()
	joined := false
	t.Cleanup(func() {
		if !joined {
			_ = command.Process.Kill()
			<-wait
		}
	})
	deadline := time.NewTimer(20 * time.Second)
	defer deadline.Stop()
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
	var witness wholeFileCrashWitness
	for witness.PID == 0 {
		data, readErr := os.ReadFile(filepath.Join(root, "crash-boundary.json"))
		if readErr == nil {
			if err := json.Unmarshal(data, &witness); err != nil {
				t.Fatal(err)
			}
		} else if !errors.Is(readErr, os.ErrNotExist) {
			t.Fatal(readErr)
		}
		if witness.PID != 0 {
			break
		}
		select {
		case err := <-wait:
			joined = true
			t.Fatalf("helper exited before %s: %v\n%s", stage, err, output.String())
		case <-deadline.C:
			t.Fatalf("helper did not reach %s", stage)
		case <-tick.C:
		}
	}
	if witness.PID != command.Process.Pid || witness.Stage != stage || witness.NativeRange != nativeRange || witness.FusedRelease != fused || witness.ScalarCoalesce != scalarCoalesce || witness.CoalesceAuto != coalesceAuto {
		t.Fatalf("wrong owned child boundary: %+v", witness)
	}
	if err := command.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	err = <-wait
	joined = true
	var exit *exec.ExitError
	if !errors.As(err, &exit) {
		t.Fatalf("child was not killed: %v\n%s", err, output.String())
	}
	status, ok := exit.Sys().(syscall.WaitStatus)
	if !ok || !status.Signaled() || status.Signal() != syscall.SIGKILL {
		t.Fatalf("wrong exit: %v", exit.Sys())
	}
	// A killed race-enabled child never reaches testing's normal race exit
	// check. Reject any report even if SIGKILL won that exit race.
	if bytes.Contains(output.Bytes(), []byte("WARNING: DATA RACE")) {
		t.Fatalf("race in killed helper:\n%s", output.String())
	}
	checkWholeFileCrashWitness(t, witness)
	cold := readWholeFileCrashColdCut(t, root, witness)
	t.Logf("SIGKILL nativeRange=%t fused=%t coalesce=%s stage=%s PID=%d range=%d..%d group=%d batches=%d cold Last/Applied=%d/%d placement/namespace=%d/%d", nativeRange, fused, coalesceMode, stage, witness.PID, witness.First, witness.Last, witness.CoalesceMaxGroup, witness.CoalesceBatches, cold.status.Last, cold.status.Applied, cold.placement, cold.namespace)

	// No Close runs in the child. This constructor reopens those exact files,
	// with fresh RAM, HTTP endpoints and client sessions; it may FenceAll after
	// activation but must never Initialize the old WAL.
	var reopened *cdcConsensusFixture
	reopenHooks, reopenConfig := wholeFileCrashFusedOptions(t, fused, &reopened)
	f := newConsensusFixtureAtRootWithNativeRange(t, root, false, false, true, true, true, nativeRange, reopenHooks, reopenConfig)
	reopened = f
	for id, node := range f.nodes {
		original := cold.nodes[id]
		// A follower may have died before it journaled this range; fresh
		// catch-up can legitimately use its native batch. Only the already
		// journaled original range must replay scalarly.
		if original.Last >= witness.Last-1 {
			if node.nativeBatches.Load() != 0 || node.nativeApplies.Load() < wholeFileCrashCount || node.objects.Load() != wholeFileCrashCount {
				t.Fatalf("%s journaled pending/old range did not perform original scalar replay: cold=%+v batches=%d applies=%d originalObjects=%d", id, original, node.nativeBatches.Load(), node.nativeApplies.Load(), node.objects.Load())
			}
		}
	}
	checkWholeFileCrashRecovery(t, f, witness)
	checkWholeFileCrashRecoveredJournal(t, f, witness)
	client, _ := newWholeFileClient(t, f.files, false, nil)
	body := []byte("new writer after native process crash")
	result, err := client.CreateDataWriteClose(f.ctx, 1, "after-crash-new-writer", body)
	if err != nil || !result.Closed || result.Outcome != WholeFileCloseDurableClosed {
		t.Fatalf("new write after recovery: %+v err=%v", result, err)
	}
	publishCommitReadback(t, f.files, result.File.Inode(), body)
	checkWholeFileCrashWatermarks(t, f, witness.Last)
}

type wholeFileCrashProofEngine struct {
	*replica.Engine
	after func()
}

func (e *wholeFileCrashProofEngine) ConfirmPostCommitRange(ctx context.Context, proof meta.PostCommitRangeProof, sequence uint64) (bool, error) {
	used, err := e.Engine.ConfirmPostCommitRange(ctx, proof, sequence)
	if used && err == nil {
		e.after()
	}
	return used, err
}

func TestWholeFileNativeCrashHelper(t *testing.T) {
	root, stage := os.Getenv(wholeFileCrashRootEnv), os.Getenv(wholeFileCrashStageEnv)
	if root == "" {
		return
	}
	switch stage {
	case "before-native", "after-native-sync", "after-proof-confirm", "after-durable-closed":
	default:
		t.Fatalf("unknown crash stage %q", stage)
	}
	rangeValue := os.Getenv(wholeFileCrashRangeEnv)
	if rangeValue != "" && rangeValue != "false" && rangeValue != "true" {
		t.Fatalf("invalid native range selection %q", rangeValue)
	}
	nativeRange := rangeValue == "true"
	fusedValue := os.Getenv(wholeFileCrashFusedEnv)
	if fusedValue != "" && fusedValue != "false" && fusedValue != "true" {
		t.Fatalf("invalid fused release selection %q", fusedValue)
	}
	fused := fusedValue == "true"
	if fused && !nativeRange {
		t.Fatal("fused batch release requires the native range lane")
	}
	coalesceValue := os.Getenv(wholeFileCrashCoalesceEnv)
	if coalesceValue != "" && coalesceValue != "false" && coalesceValue != "true" && coalesceValue != "explicit" && coalesceValue != "auto" {
		t.Fatalf("invalid scalar coalesce selection %q", coalesceValue)
	}
	scalarCoalesce := coalesceValue != "" && coalesceValue != "false"
	coalesceAuto := coalesceValue == "auto"
	if scalarCoalesce && !nativeRange {
		t.Fatal("scalar publish-close coalescing requires the native range lane")
	}
	var mu sync.Mutex
	witness := wholeFileCrashWitness{PID: os.Getpid(), Stage: stage, NativeRange: nativeRange, FusedRelease: fused, ScalarCoalesce: scalarCoalesce, CoalesceAuto: coalesceAuto}
	var f *cdcConsensusFixture
	stop := func(n *cdcConsensusNode) {
		mu.Lock()
		copy := witness
		mu.Unlock()
		copy.Observed, copy.Raft = n.a.Status(), n.a.RaftStatus()
		var err error
		copy.Placement, err = n.store.AppliedSequence(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		copy.Namespace, err = meta.ReadReplicatedSequence(context.Background(), n.engine.Base(), "namespace")
		if err != nil {
			t.Fatal(err)
		}
		copy.WriterLease, err = n.leases.AppliedSequence(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if f != nil && f.files != nil && f.files.server != nil && f.files.server.publishClose != nil {
			copy.CoalesceBatches = f.files.server.publishClose.batches.Load()
			copy.CoalesceMaxGroup = f.files.server.publishClose.maxGroup.Load()
		}
		if t.Failed() {
			t.Fatal("helper failed before its owned crash boundary")
		}
		data, err := json.Marshal(copy)
		if err != nil {
			t.Fatal(err)
		}
		marker := filepath.Join(root, "crash-boundary.json")
		file, err := os.OpenFile(marker+".tmp", os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		if err != nil {
			t.Fatal(err)
		}
		if _, err = file.Write(data); err != nil {
			_ = file.Close()
			t.Fatal(err)
		}
		if err = file.Sync(); err != nil {
			_ = file.Close()
			t.Fatal(err)
		}
		if err = file.Close(); err != nil {
			t.Fatal(err)
		}
		if err = os.Rename(marker+".tmp", marker); err != nil {
			t.Fatal(err)
		}
		if err = utils.SyncDir(root); err != nil {
			t.Fatal(err)
		}
		<-make(chan struct{}) // Parent SIGKILL; no fixture or owner Close.
	}
	nativeHook := func(want string) func(string, *cdcConsensusNode, []cm.BatchCommand) {
		return func(id string, n *cdcConsensusNode, commands []cm.BatchCommand) {
			mu.Lock()
			first := witness.First
			mu.Unlock()
			if stage == want && id == "a" && first != 0 && len(commands) == wholeFileCrashCount && commands[0].Sequence == first && commands[len(commands)-1].Sequence+1 == first+wholeFileCrashCount {
				stop(n)
			}
		}
	}
	hooks := cdcConsensusNodeHooks{
		BeforeNativeBatch: nativeHook("before-native"), AfterNativeBatch: nativeHook("after-native-sync"),
	}
	if fused {
		hooks.AfterLeaseRegistration = func(id string, n *cdcConsensusNode) {
			if err := n.a.RegisterNativeRangeWALSuffix([]string{"placement", "namespace"}, writerlease.Domain); err != nil {
				t.Fatalf("%s fused release range registration: %v", id, err)
			}
		}
	}
	f = newConsensusFixtureAtRootWithNativeRange(t, root, true, false, true, true, true, nativeRange, hooks, func(cfg *ServerConfig) {
		if scalarCoalesce {
			if coalesceAuto {
				cfg.PublishCloseCoalesceAuto = true
				// Auto mode intentionally dispatches a lone caller without
				// waiting. Hold the local worker until all eight admitted
				// callers own queue slots so the test exercises the real
				// overlap path rather than eight sequential scalar lanes.
				var admitted atomic.Int32
				allAdmitted := make(chan struct{})
				cfg.publishCloseAdmitted = func() {
					if admitted.Add(1) == wholeFileCrashCount {
						close(allAdmitted)
					}
				}
				cfg.publishCloseWorkerStart = func() {
					select {
					case <-allAdmitted:
					case <-time.After(10 * time.Second):
					}
				}
			} else {
				cfg.PublishCloseCoalesceWindow = 5 * time.Millisecond
				// The -race re-exec child schedules eight HTTP handlers more
				// slowly than the production five-millisecond window. Hold every
				// admitted caller at the coalescer boundary until the whole
				// maximum group has arrived, then let the real queue/window
				// scheduler form the group. This seam is nil in production.
				var arrivals atomic.Int32
				allArrived := make(chan struct{})
				cfg.publishCloseArrival = func() {
					if arrivals.Add(1) == wholeFileCrashCount {
						close(allArrived)
					}
					select {
					case <-allArrived:
					case <-time.After(10 * time.Second):
					}
				}
			}
		}
		if fused {
			cfg.FusedRelease = func(ctx context.Context, record writerlease.Record) ([]byte, bool) {
				if f == nil || f.nodes["a"] == nil || !f.nodes["a"].a.RelocatableReleaseReady(ctx) {
					return nil, false
				}
				payload, err := writerlease.RelocatableReleasePayload(record)
				if err != nil {
					return nil, false
				}
				return payload, true
			}
			cfg.FusedReleaseBatch = func(ctx context.Context, records []writerlease.Record) ([]byte, bool) {
				if f == nil || f.nodes["a"] == nil || !f.nodes["a"].a.RelocatableReleaseBatchReady(ctx) {
					return nil, false
				}
				payload, err := writerlease.RelocatableReleaseBatchPayload(records)
				if err != nil {
					return nil, false
				}
				return payload, true
			}
		}
		cfg.Store.SetBatchWithProofCommitter(func(ctx context.Context, prepare func(context.Context, uint64) ([]cm.DomainPayload, error)) (*cm.PostCommitProof, error) {
			n := f.nodes["a"]
			if state := n.a.Status(); state.Role != cm.Leader || !state.Active {
				return nil, fmt.Errorf("crash helper requires active leader a: %+v", state)
			}
			before := n.a.Status()
			beforePlacement, err := n.store.AppliedSequence(ctx)
			if err != nil {
				return nil, err
			}
			beforeNamespace, err := meta.ReadReplicatedSequence(ctx, n.engine.Base(), "namespace")
			if err != nil {
				return nil, err
			}
			_, proof, err := n.a.TransactBatchWithPostCommitProof(ctx, func(call context.Context, first uint64) ([]cm.DomainPayload, error) {
				commands, err := prepare(call, first)
				if err != nil {
					return nil, err
				}
				wantRangeCommands := wholeFileCrashCount + 1
				if fused {
					wantRangeCommands++
				}
				if len(commands) != wantRangeCommands {
					return nil, fmt.Errorf("crash range command count=%d", len(commands))
				}
				mu.Lock()
				defer mu.Unlock()
				witness.First, witness.Last, witness.Before = first, first+uint64(len(commands))-1, before
				witness.BeforePlacement, witness.BeforeNamespace = beforePlacement, beforeNamespace
				for index, command := range commands {
					digest := sha256.Sum256(command.Payload)
					witness.Commands = append(witness.Commands, wholeFileCrashCommand{Domain: command.Domain, Payload: append([]byte(nil), command.Payload...), PayloadSHA256: hex.EncodeToString(digest[:])})
					if index < wholeFileCrashCount {
						var mutation struct {
							Record *placement.Record `json:"record"`
						}
						if err := json.Unmarshal(command.Payload, &mutation); err != nil || mutation.Record == nil {
							return nil, fmt.Errorf("missing original placement record %d: %v", index, err)
						}
						witness.Records = append(witness.Records, *mutation.Record)
					}
				}
				return commands, nil
			})
			if err != nil {
				proof.Revoke()
				return nil, err
			}
			if proof == nil {
				return nil, errors.New("real native range did not mint exact proof")
			}
			return proof, nil
		})
	})
	f.namespace.Store().Engine = &wholeFileCrashProofEngine{Engine: f.nodes["a"].engine, after: func() {
		mu.Lock()
		witness.ProofAccepted = true
		mu.Unlock()
		if stage == "after-proof-confirm" {
			stop(f.nodes["a"])
		}
	}}
	if scalarCoalesce {
		items := wholeFileCrashItems()
		clients := make([]*Client, len(items))
		files := make([]*File, len(items))
		prepared := make([]preparedWholeFile, len(items))
		for index, item := range items {
			clients[index], _ = newWholeFileClient(t, f.files, false, nil)
			files[index], prepared[index] = wholeFilePrepare(t, clients[index], item.Name, item.Body)
		}
		arrivals := make(chan struct{}, len(items))
		release := make(chan struct{})
		outcomes := make(chan error, len(items))
		for index := range items {
			fileForFinal := files[index]
			preparedForFinal := prepared[index]
			go func() {
				arrivals <- struct{}{}
				<-release
				ack, err := fileForFinal.call(f.ctx, "direct.publish_commit_close", request{
					Lease: preparedForFinal.plan.ID, ObjectID: preparedForFinal.object.ID, Receipts: preparedForFinal.receipts,
				})
				if err != nil {
					outcomes <- fmt.Errorf("coalesced final: %w", err)
					return
				}
				if ack.WholeFileStatus != wholeFileDurableClosed || ack.Object == nil || ack.Object.ID != preparedForFinal.object.ID {
					outcomes <- fmt.Errorf("coalesced final ACK=%+v", ack)
					return
				}
				outcomes <- nil
			}()
		}
		for index := 0; index < len(items); index++ {
			select {
			case <-arrivals:
			case <-time.After(10 * time.Second):
				t.Fatal("coalesced final did not start")
			}
		}
		close(release)
		if stage != "after-durable-closed" {
			select {
			case <-f.ctx.Done():
				t.Fatal("requested crash boundary was never reached")
			}
		} else {
			for index := 0; index < len(items); index++ {
				select {
				case err := <-outcomes:
					if err != nil {
						t.Fatal(err)
					}
				case <-time.After(10 * time.Second):
					t.Fatal("coalesced final did not acknowledge")
				}
			}
			if co := f.files.server.publishClose; co == nil || co.batches.Load() < 1 || co.maxGroup.Load() < int64(len(items)) {
				t.Fatalf("coalesced final did not produce a group of %d", len(items))
			}
			mu.Lock()
			witness.DurableClosedReplies = len(items)
			mu.Unlock()
		}
	} else {
		client, calls := newWholeFileClient(t, f.files, false, nil)
		results, err := client.CreateDataWriteCloseBatch(f.ctx, 1, wholeFileCrashItems())
		if err != nil || len(results) != wholeFileCrashCount {
			t.Fatalf("batch did not complete: results=%d err=%v", len(results), err)
		}
		for index, result := range results {
			if !result.Closed || result.Outcome != WholeFileCloseDurableClosed || result.Path != WholeFileClosePathCombined || result.File == nil || result.Object == nil {
				t.Fatalf("SDK ACK %d did not confirm combined durable close: %+v", index, result)
			}
		}
		if calls.count(publishCloseBatchMethod) != 1 {
			t.Fatalf("final batch calls=%d", calls.count(publishCloseBatchMethod))
		}
		if stage != "after-durable-closed" {
			t.Fatal("requested crash boundary was never reached")
		}
		mu.Lock()
		witness.DurableClosedReplies = len(results)
		mu.Unlock()
	}
	// Deliberately no flushLeaseCleanup, Sync, Close, or cut-equality wait:
	// additional durability here would conceal a premature durable_closed ACK.
	stop(f.nodes["a"])
}

func checkWholeFileCrashWitness(t *testing.T, w wholeFileCrashWitness) {
	t.Helper()
	if w.ScalarCoalesce && (w.CoalesceBatches < 1 || w.CoalesceMaxGroup < int64(wholeFileCrashCount)) {
		t.Fatalf("scalar final did not enter one K=%d coalesced batch: %+v", wholeFileCrashCount, w)
	}
	wantCommands := wholeFileCrashCount + 1
	if w.FusedRelease {
		wantCommands++
	}
	wantNamespace := w.Last
	if w.FusedRelease {
		wantNamespace = w.Last - 1
	}
	if len(w.Commands) != wantCommands || len(w.Records) != wholeFileCrashCount || w.First == 0 || w.Last != w.First+uint64(wantCommands)-1 || w.Before.Last+1 != w.First || w.Raft.Commit < uint64(len(w.Commands)) {
		t.Fatalf("invalid native crash witness: %+v", w)
	}
	for index, command := range w.Commands {
		digest := sha256.Sum256(command.Payload)
		domain := "placement"
		switch index {
		case wholeFileCrashCount:
			domain = "namespace"
		case wholeFileCrashCount + 1:
			domain = writerlease.Domain
		}
		if command.Domain != domain || len(command.Payload) == 0 || command.PayloadSHA256 != hex.EncodeToString(digest[:]) {
			t.Fatalf("command %d is not the original hashed %s payload", index, domain)
		}
	}
	if w.FusedRelease {
		var event struct {
			Version int               `json:"version"`
			Epoch   uint64            `json:"epoch"`
			Fence   uint64            `json:"fence"`
			Targets []json.RawMessage `json:"targets"`
		}
		if err := json.Unmarshal(w.Commands[len(w.Commands)-1].Payload, &event); err != nil || event.Version != 4 || event.Epoch != 0 || event.Fence == 0 || len(event.Targets) != wholeFileCrashCount {
			t.Fatalf("fused release witness is not one v4 batch: %+v err=%v", event, err)
		}
	}
	s := w.Observed
	if w.Namespace != w.BeforeNamespace && w.Namespace != wantNamespace || (w.Stage != "after-durable-closed" && w.WriterLease != s.DomainApplied[writerlease.Domain]) {
		t.Fatalf("witness domain watermarks disagree: %+v", w)
	}
	switch w.Stage {
	case "before-native", "after-native-sync":
		wantPlacement := w.BeforePlacement
		if w.Stage == "after-native-sync" {
			wantPlacement = wholeFileCrashPlacementSequence(w)
		}
		if w.NativeRange {
			if s.Last != w.Last || s.Committed != w.Last || s.Applied != w.First-1 || !s.Pending || w.Placement != wantPlacement || w.Namespace != w.BeforeNamespace || w.ProofAccepted || w.DurableClosedReplies != 0 {
				t.Fatalf("wrong full committed native-range callback boundary: %+v", w)
			}
		} else {
			if s.Last != w.Last-1 || s.Committed != s.Last || s.Applied != w.First-1 || !s.Pending || w.Placement != wantPlacement || w.Namespace != w.BeforeNamespace || w.ProofAccepted || w.DurableClosedReplies != 0 {
				t.Fatalf("wrong public native callback boundary: %+v", w)
			}
		}
	case "after-proof-confirm", "after-durable-closed":
		if s.Last < w.Last || s.Applied < w.Last || w.Placement != wholeFileCrashPlacementSequence(w) || w.Namespace != wantNamespace || !w.ProofAccepted {
			t.Fatalf("confirmed range lacks native/Authority durability: %+v", w)
		}
		if w.Stage == "after-proof-confirm" && (s.Last != w.Last || s.Applied != w.Last || s.Pending || w.DurableClosedReplies != 0) {
			t.Fatalf("proof boundary was not exact: %+v", w)
		}
		if w.Stage == "after-durable-closed" && w.DurableClosedReplies != wholeFileCrashCount {
			t.Fatalf("missing SDK durable_closed replies: %+v", w)
		}
	default:
		t.Fatalf("unknown stage %q", w.Stage)
	}
}

type wholeFileCrashColdCut struct {
	status               cm.Status
	placement, namespace uint64
	nodes                map[string]cm.Status
}

func readWholeFileCrashColdCut(t *testing.T, root string, w wholeFileCrashWitness) wholeFileCrashColdCut {
	t.Helper()
	var cut wholeFileCrashColdCut
	read := func(name string, fn func(*bolt.Tx) error) {
		db, err := bolt.Open(filepath.Join(root, "a", name), 0600, &bolt.Options{ReadOnly: true, Timeout: time.Second})
		if err != nil {
			t.Fatal(err)
		}
		err = db.View(fn)
		closeErr := db.Close()
		if err != nil || closeErr != nil {
			t.Fatalf("cold %s read: %v close: %v", name, err, closeErr)
		}
	}
	read("authority.db", func(tx *bolt.Tx) error {
		var err error
		cut.status, err = readWholeFileCrashJournalTx(tx, w)
		return err
	})
	marker := func(tx *bolt.Tx, bucket, key string) (uint64, error) {
		b := tx.Bucket([]byte(bucket))
		if b == nil {
			return 0, fmt.Errorf("missing native bucket %s", bucket)
		}
		raw := b.Get([]byte(key))
		if len(raw) == 0 {
			return 0, nil
		}
		if len(raw) != 8 {
			return 0, fmt.Errorf("invalid native marker %s/%s", bucket, key)
		}
		return binary.BigEndian.Uint64(raw), nil
	}
	read("placement.db", func(tx *bolt.Tx) error {
		var err error
		cut.placement, err = marker(tx, "format", "authority-sequence")
		return err
	})
	read("native.db", func(tx *bolt.Tx) error {
		var err error
		cut.namespace, err = marker(tx, "clustermeta_applied_v1", "namespace")
		return err
	})
	read("raft/weighted-raft.db", func(tx *bolt.Tx) error { return readWholeFileCrashRaftTx(tx, w) })
	cut.nodes = map[string]cm.Status{"a": cut.status}
	for _, id := range []string{"b", "c"} {
		db, err := bolt.Open(filepath.Join(root, id, "authority.db"), 0600, &bolt.Options{ReadOnly: true, Timeout: time.Second})
		if err != nil {
			t.Fatal(err)
		}
		var state cm.Status
		err = db.View(func(tx *bolt.Tx) error {
			// A follower may not have journaled the final range yet. Validate
			// its entire actual chain and every present original payload, without
			// claiming the leader's complete range is already present there.
			actualPrefix := w
			actualPrefix.NativeRange = false
			var err error
			state, err = readWholeFileCrashJournalTx(tx, actualPrefix)
			return err
		})
		closeErr := db.Close()
		if err != nil || closeErr != nil {
			t.Fatalf("cold %s Authority cut: read=%v close=%v", id, err, closeErr)
		}
		cut.nodes[id] = state
	}
	if w.Stage != "after-durable-closed" {
		if cut.status.Last != w.Observed.Last || cut.status.Applied != w.Observed.Applied || cut.status.Pending != w.Observed.Pending || cut.placement != w.Placement || cut.namespace != w.Namespace {
			t.Fatalf("cold cut differs from stopped callback: cold=%+v witness=%+v", cut, w)
		}
	} else if cut.status.Last < w.Last || cut.status.Applied < w.Last || cut.placement != wholeFileCrashPlacementSequence(w) || cut.namespace != wholeFileCrashNamespaceSequence(w) {
		t.Fatalf("SDK acknowledged range absent after SIGKILL: cold=%+v witness=%+v", cut, w)
	}
	return cut
}

// Exact copy of the persisted weighted hard-state v1 field order is necessary
// to independently verify its existing xxh3 checksum; this is read-only evidence.
type wholeFileCrashRaftHard struct {
	VotingReady bool   `json:"voting_ready"`
	Version     int    `json:"version"`
	ClusterID   string `json:"cluster_id"`
	NodeID      string `json:"node_id"`
	ConfigHash  string `json:"config_hash"`
	Term        uint64 `json:"term"`
	VotedFor    string `json:"voted_for,omitempty"`
	Commit      uint64 `json:"commit"`
	Checksum    string `json:"checksum"`
}

func readWholeFileCrashRaftTx(tx *bolt.Tx, w wholeFileCrashWitness) error {
	state, log := tx.Bucket([]byte("weighted-raft-state-v1")), tx.Bucket([]byte("weighted-raft-log-v1"))
	if state == nil || log == nil {
		return errors.New("missing original weighted Raft buckets")
	}
	var hard wholeFileCrashRaftHard
	if err := json.Unmarshal(state.Get([]byte("hard")), &hard); err != nil {
		return err
	}
	checksum := hard.Checksum
	hard.Checksum = ""
	encoded, err := json.Marshal(hard)
	if err != nil {
		return err
	}
	digest := xxh3.Hash128(encoded).Bytes()
	if checksum != hex.EncodeToString(digest[:]) || hard.ClusterID != "cdc-raft" || hard.NodeID != "a" || hard.ConfigHash != w.Raft.ConfigHash || hard.Term < w.Raft.Term {
		return errors.New("cold Raft hard state identity/checksum mismatch")
	}
	var lastIndex, firstRangeIndex uint64
	matched, previous := 0, w.Before.HeadHash
	err = log.ForEach(func(key, value []byte) error {
		var raw raft.Entry
		if len(key) != 8 || json.Unmarshal(value, &raw) != nil {
			return errors.New("malformed original Raft record")
		}
		checksum := raw.Checksum
		copy := raw
		copy.Checksum = ""
		encoded, err := json.Marshal(copy)
		if err != nil {
			return err
		}
		digest := xxh3.Hash128(encoded).Bytes()
		if raw.Index != lastIndex+1 || binary.BigEndian.Uint64(key) != raw.Index || raw.Term > hard.Term || checksum != hex.EncodeToString(digest[:]) {
			return fmt.Errorf("invalid original Raft log at %d", raw.Index)
		}
		lastIndex = raw.Index
		if raw.Kind != "command" {
			return nil
		}
		var entry cm.Entry
		if err := json.Unmarshal(raw.Data, &entry); err != nil {
			return err
		}
		if entry.Sequence < w.First || entry.Sequence > w.Last {
			return nil
		}
		if matched == 0 {
			firstRangeIndex = raw.Index
		}
		if matched >= len(w.Commands) {
			return errors.New("duplicated original Raft command")
		}
		command := w.Commands[matched]
		copyEntry := entry
		copyEntry.Hash, copyEntry.Decision = "", ""
		encoded, err = json.Marshal(copyEntry)
		if err != nil {
			return err
		}
		digest = xxh3.Hash128(encoded).Bytes()
		if raw.Index != firstRangeIndex+uint64(matched) || raw.Index > hard.Commit || entry.Sequence != w.First+uint64(matched) || entry.Domain != command.Domain || !bytes.Equal(entry.Payload, command.Payload) || entry.Previous != previous || entry.Hash != hex.EncodeToString(digest[:]) || entry.Decision != "" || entry.Epoch != w.Before.Epoch || entry.Incarnation != w.Before.Incarnation {
			return fmt.Errorf("cold Raft did not retain exact committed original range at %d/%d", raw.Index, entry.Sequence)
		}
		previous = entry.Hash
		matched++
		return nil
	})
	if err != nil {
		return err
	}
	if matched != len(w.Commands) || hard.Commit > lastIndex || hard.Commit < firstRangeIndex+uint64(len(w.Commands))-1 {
		return fmt.Errorf("cold Raft lost original namespace tail: matched=%d want=%d commit=%d last=%d", matched, len(w.Commands), hard.Commit, lastIndex)
	}
	return nil
}

// readWholeFileCrashJournalTx validates the complete retained hash chain, then
// binds every present original final command to the exact pre-proposal payload.
func readWholeFileCrashJournalTx(tx *bolt.Tx, w wholeFileCrashWitness) (cm.Status, error) {
	var status cm.Status
	if err := json.Unmarshal(tx.Bucket([]byte("authority-state-v1")).Get([]byte("state")), &status); err != nil {
		return status, err
	}
	var count uint64
	previous := ""
	err := tx.Bucket([]byte("authority-entries-v1")).ForEach(func(key, raw []byte) error {
		var entry cm.Entry
		if len(key) != 8 || json.Unmarshal(raw, &entry) != nil {
			return errors.New("invalid cold Authority entry")
		}
		count++
		copy := entry
		copy.Hash, copy.Decision = "", ""
		encoded, err := json.Marshal(copy)
		if err != nil {
			return err
		}
		digest := xxh3.Hash128(encoded).Bytes()
		if entry.Sequence != count || binary.BigEndian.Uint64(key) != count || entry.Previous != previous || entry.Hash != hex.EncodeToString(digest[:]) || entry.Decision != "commit" {
			return fmt.Errorf("invalid original Authority chain at %d", count)
		}
		if count >= w.First && count <= w.Last {
			command := w.Commands[count-w.First]
			if entry.Domain != command.Domain || !bytes.Equal(entry.Payload, command.Payload) {
				return fmt.Errorf("cold original command changed at %d", count)
			}
		}
		previous = entry.Hash
		return nil
	})
	if err != nil {
		return status, err
	}
	if w.NativeRange && count < w.Last {
		return status, errors.New("native range lost committed namespace tail in Authority journal")
	}
	if count != status.Last || previous != status.HeadHash || status.Committed != count || status.Applied > status.Committed || status.Pending != (status.Last != status.Applied) {
		return status, errors.New("cold Authority chain and cut disagree")
	}
	for domain, applied := range status.DomainApplied {
		if applied > status.Applied {
			return status, fmt.Errorf("cold domain %s watermark %d exceeds Applied %d", domain, applied, status.Applied)
		}
	}
	return status, nil
}

// Read a journal image through the real read barrier after cold recovery. This
// validates the namespace command (old lane: Raft only at native cuts; new
// lane: committed in Authority but still pending native Apply),
// without Closing any service or changing the crashed source before inspection.
func checkWholeFileCrashRecoveredJournal(t *testing.T, f *cdcConsensusFixture, w wholeFileCrashWitness) {
	t.Helper()
	var image bytes.Buffer
	a := f.nodes["a"].a
	if err := a.ViewBarrier(f.ctx, func(cm.Status) error { return a.Export(&image) }); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "recovered-authority.db")
	if err := os.WriteFile(path, image.Bytes(), 0600); err != nil {
		t.Fatal(err)
	}
	db, err := bolt.Open(path, 0600, &bolt.Options{ReadOnly: true, Timeout: time.Second})
	if err != nil {
		t.Fatal(err)
	}
	var status cm.Status
	err = db.View(func(tx *bolt.Tx) error {
		var err error
		status, err = readWholeFileCrashJournalTx(tx, w)
		return err
	})
	closeErr := db.Close()
	if err != nil || closeErr != nil || status.Last < w.Last || status.Applied != status.Last || status.Pending {
		t.Fatalf("recovered original full range is not an applied prefix: %+v read=%v close=%v", status, err, closeErr)
	}
}

func checkWholeFileCrashWatermarks(t *testing.T, f *cdcConsensusFixture, minimum uint64) {
	t.Helper()
	if err := f.wait(func() bool {
		leader := f.nodes["a"].a.Status()
		if leader.Applied < minimum || leader.Pending || leader.Last != leader.Applied {
			return false
		}
		for _, node := range f.nodes {
			s := node.a.Status()
			placementSequence, pErr := node.store.AppliedSequence(f.ctx)
			namespaceSequence, nErr := meta.ReadReplicatedSequence(f.ctx, node.engine.Base(), "namespace")
			leaseSequence, lErr := node.leases.AppliedSequence(f.ctx)
			if pErr != nil || nErr != nil || lErr != nil || s.Last != leader.Last || s.Committed != s.Last || s.Applied != s.Last || s.Pending || s.HeadHash != leader.HeadHash || placementSequence != s.DomainApplied["placement"] || namespaceSequence != s.DomainApplied["namespace"] || leaseSequence != s.DomainApplied[writerlease.Domain] {
				return false
			}
		}
		return true
	}); err != nil {
		for id, node := range f.nodes {
			t.Logf("%s Authority=%+v Raft=%+v", id, node.a.Status(), node.a.RaftStatus())
		}
		t.Fatal("Authority/native domain watermarks did not converge:", err)
	}
}

func checkWholeFileCrashRecovery(t *testing.T, f *cdcConsensusFixture, w wholeFileCrashWitness) {
	t.Helper()
	checkWholeFileCrashWatermarks(t, f, w.Last)
	items := wholeFileCrashItems()
	for index, item := range items {
		entry, err := f.namespace.LookupAttr(1, item.Name)
		if err != nil || entry.Size != int64(len(item.Body)) {
			t.Fatalf("recovered name %q=%+v err=%v", item.Name, entry, err)
		}
		_, ref, err := f.namespace.GetChunk(entry.Inode, 0)
		if err != nil || ref.Hash != chunk.Hash(item.Body) || ref.RawSize != int64(len(item.Body)) {
			t.Fatalf("recovered mapping %q=%+v err=%v", item.Name, ref, err)
		}
		publishCommitReadback(t, f.files, entry.Inode, item.Body)
		key, err := chunk.Key(ref.Hash)
		if err != nil {
			t.Fatal(err)
		}
		for id, node := range f.nodes {
			record, err := node.store.Lookup(f.ctx, key)
			if err != nil || record.Reference() != ref {
				t.Fatalf("%s recovered canonical %q=%+v ref=%+v err=%v", id, item.Name, record, ref, err)
			}
			var original *placement.Record
			for i := range w.Records {
				if w.Records[i].Descriptor.RawHash == ref.Hash {
					original = &w.Records[i]
				}
			}
			if original == nil || original.Reference() != ref || original.Descriptor != record.Descriptor || original.DataVolumeID != record.DataVolumeID {
				t.Fatalf("%s recovered canonical %q differs from original plan: %+v original=%+v", id, item.Name, record, original)
			}
			volume, err := node.store.ResolveVolume(f.ctx, record.DataVolumeID)
			if err != nil || volume.NamespaceID != record.Descriptor.NamespaceID || len(volume.Replicas) != placement.Replicas {
				t.Fatalf("%s recovered volume=%+v err=%v", id, volume, err)
			}
			if id == "a" {
				for _, replica := range record.Replicas {
					local := f.local[replica.NodeID]
					if local == nil || replica.StorageIncarnation != "disk" {
						t.Fatalf("unknown original replica: %+v", replica)
					}
					reader, err := local.Get(f.ctx, clusterdata.ObjectKey(record.Descriptor))
					if err != nil {
						t.Fatal(replica.NodeID, err)
					}
					got, readErr := io.ReadAll(reader)
					closeErr := reader.Close()
					if readErr != nil || closeErr != nil || !bytes.Equal(got, item.Body) || chunk.Hash(got) != record.Descriptor.EncodedHash {
						t.Fatalf("RF3 %s file %d complete bytes/hash lost: read=%v close=%v bytes=%d", replica.NodeID, index, readErr, closeErr, len(got))
					}
				}
			}
		}
	}
	for id, node := range f.nodes {
		count := 0
		usage := make(map[string]struct {
			objects int
			bytes   int64
		})
		// WalkRecords validates every volume against all of its actual records;
		// Open alone only reloads the persisted accounting and cannot detect
		// replay that increments usage a second time.
		err := node.store.WalkRecords(f.ctx, func(_ string, record placement.Record) error {
			count++
			used := usage[record.DataVolumeID]
			used.objects++
			used.bytes += record.Descriptor.EncodedSize
			usage[record.DataVolumeID] = used
			return nil
		})
		if err != nil || count != wholeFileCrashCount {
			t.Fatalf("%s native replay records/accounting: count=%d err=%v", id, count, err)
		}
		for volumeID, want := range usage {
			volume, err := node.store.ResolveVolume(f.ctx, volumeID)
			if err != nil || volume.Objects != want.objects || volume.EncodedBytes != want.bytes {
				t.Fatalf("%s duplicate or missing native usage: %+v want=%+v err=%v", id, volume, want, err)
			}
		}
		if w.FusedRelease {
			if leases := node.leases.Snapshot(); len(leases) != 0 {
				t.Fatalf("%s recovered v4 range retained %d active leases: %+v", id, len(leases), leases)
			}
		}
	}
}
