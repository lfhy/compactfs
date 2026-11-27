//go:build linux

package raft

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"sync"
	"syscall"
	"testing"
	"time"
)

const (
	batchCrashModeEnv = "CPFS_RAFT_BATCH_CRASH_MODE"
	batchCrashRootEnv = "CPFS_RAFT_BATCH_CRASH_ROOT"
)

var batchCrashPayloads = []string{
	"batch-killed-command-one",
	"batch-killed-command-two",
	"batch-killed-command-three",
}

type batchCrashEvidence struct {
	Stage       string            `json:"stage"`
	Before      Status            `json:"before"`
	Indices     []uint64          `json:"indices"`
	Baseline    map[uint64]string `json:"baseline"`
	DurableACKs []string          `json:"durable_acks"`
	Succeeded   bool              `json:"succeeded"`
}

// This requires all three original entries in the real HTTP request and its
// exact successful tail ACK. A partial range or heartbeat cannot mark a voter.
func batchCrashFullACK(q Request, p Response) bool {
	if !p.Success || !p.VotingReady || p.Term != q.Term || p.ConfigHash != q.ConfigHash ||
		p.MatchIndex != q.PrevLogIndex+uint64(len(q.Entries)) {
		return false
	}
	for i, e := range q.Entries {
		if e.Kind != "command" || string(e.Data) != batchCrashPayloads[0] || i+len(batchCrashPayloads) != len(q.Entries) {
			continue
		}
		for j, payload := range batchCrashPayloads {
			entry := q.Entries[i+j]
			if entry.Kind != "command" || entry.Index != e.Index+uint64(j) || entry.Term != q.Term ||
				string(entry.Data) != payload || entry.Checksum != weightedEntryChecksum(entry) {
				return false
			}
		}
		return true
	}
	return false
}

// Each child owns three HTTP endpoints and three independent bbolt WALs. The
// process is killed at the actual local transaction boundary, after at least
// one real voter has durably appended and ACKed the complete command group.
// This establishes local process-crash atomicity, not physical power loss.
func TestWeightedRaftBatchCrashHelper(t *testing.T) {
	mode := os.Getenv(batchCrashModeEnv)
	if mode == "" {
		t.Skip("batch proposal crash subprocess")
	}
	root := os.Getenv(batchCrashRootEnv)
	if root == "" {
		t.Fatal("missing owned batch crash root")
	}
	nodes := make(map[string]*Node)
	servers := make(map[string]*httptest.Server)
	client := &http.Client{Timeout: 2 * time.Second}
	var ackMu sync.Mutex
	acks := make(map[string]bool)
	for _, id := range []string{"a", "b", "c"} {
		id := id
		servers[id] = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
			var q Request
			if err := json.NewDecoder(io.LimitReader(request.Body, 1<<20)).Decode(&q); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			p, err := nodes[id].Handle(request.Context(), request.Header.Get("X-Test-From"), q)
			if err != nil {
				http.Error(w, err.Error(), http.StatusServiceUnavailable)
				return
			}
			_ = json.NewEncoder(w).Encode(p)
		}))
	}
	t.Cleanup(func() {
		for _, node := range nodes {
			_ = node.Close()
		}
		for _, server := range servers {
			server.Close()
		}
		client.CloseIdleConnections()
	})
	for _, id := range []string{"a", "b", "c"} {
		id := id
		machine := &weightedTestMachine{data: map[uint64]string{}}
		cfg := pendingCrashConfig(filepath.Join(root, id), id, true, machine.apply)
		cfg.Call = func(ctx context.Context, peer string, q Request) (Response, error) {
			body, err := json.Marshal(q)
			if err != nil {
				return Response{}, err
			}
			request, err := http.NewRequestWithContext(ctx, http.MethodPost, servers[peer].URL, bytes.NewReader(body))
			if err != nil {
				return Response{}, err
			}
			request.Header.Set("X-Test-From", id)
			response, err := client.Do(request)
			if err != nil {
				return Response{}, err
			}
			defer response.Body.Close()
			if response.StatusCode != http.StatusOK {
				return Response{}, fmt.Errorf("batch crash HTTP status %d", response.StatusCode)
			}
			var p Response
			if err := json.NewDecoder(io.LimitReader(response.Body, 1<<20)).Decode(&p); err != nil {
				return Response{}, err
			}
			if id == "a" && p.NodeID == peer && batchCrashFullACK(q, p) {
				ackMu.Lock()
				acks[peer] = true
				ackMu.Unlock()
			}
			return p, nil
		}
		node, err := Open(cfg)
		if err != nil {
			t.Fatal(err)
		}
		nodes[id] = node
	}
	for _, id := range []string{"a", "b", "c"} {
		if err := nodes[id].Start(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	leader := nodes["a"]
	leader.campaign()
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	if s := leader.Status(); s.Role != "leader" {
		t.Fatalf("actual HTTP three-voter election did not choose a: %+v", s)
	}
	baseline := make(map[uint64]string)
	for _, payload := range []string{"batch-confirmed-before-kill-one", "batch-confirmed-before-kill-two"} {
		proof, err := leader.ProposeInTermProof(ctx, leader.Status().Term, []byte(payload))
		if err != nil {
			t.Fatal(err)
		}
		baseline[proof.Index] = payload
	}
	before := leader.Status()
	if before.Last != before.Commit || before.Applied != before.Commit || !before.Ready {
		t.Fatalf("batch crash fixture is not an eligible stable prefix: %+v", before)
	}
	evidence := batchCrashEvidence{Before: before, Baseline: baseline}
	for i := range batchCrashPayloads {
		evidence.Indices = append(evidence.Indices, before.Last+uint64(i)+1)
	}
	crash := func(succeeded bool) {
		evidence.Stage, evidence.Succeeded = mode, succeeded
		ackMu.Lock()
		for _, id := range []string{"b", "c"} {
			if acks[id] {
				evidence.DurableACKs = append(evidence.DurableACKs, id)
			}
		}
		ackMu.Unlock()
		if len(evidence.DurableACKs) == 0 {
			t.Fatal("batch transaction reached without a real complete-tail durable remote ACK")
		}
		file, err := os.OpenFile(filepath.Join(root, "batch-crash-evidence.json"), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		if err != nil {
			t.Fatal(err)
		}
		if err := json.NewEncoder(file).Encode(evidence); err != nil {
			_ = file.Close()
			t.Fatal(err)
		}
		if err := file.Sync(); err != nil {
			_ = file.Close()
			t.Fatal(err)
		}
		if err := file.Close(); err != nil {
			t.Fatal(err)
		}
		_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
		t.Fatal("SIGKILL did not terminate batch crash subprocess")
	}
	leader.mu.Lock()
	switch mode {
	case "before-commit":
		leader.pendingCommitBefore = func() error {
			crash(false)
			return errors.New("survived batch before-commit SIGKILL")
		}
	case "after-commit":
		leader.pendingCommitAfter = func() { crash(false) }
	case "after-ack":
	default:
		leader.mu.Unlock()
		t.Fatalf("unknown batch crash mode %q", mode)
	}
	leader.mu.Unlock()
	commands := make([][]byte, len(batchCrashPayloads))
	for i, payload := range batchCrashPayloads {
		commands[i] = []byte(payload)
	}
	indices, err := leader.ProposeBatchInTerm(ctx, before.Term, commands)
	if err != nil {
		t.Fatalf("batch proposal failed before requested crash boundary: %v", err)
	}
	if mode != "after-ack" {
		t.Fatalf("batch did not execute its %s transaction hook", mode)
	}
	if s := leader.Status(); !reflect.DeepEqual(indices, evidence.Indices) || s.Applied != indices[len(indices)-1] ||
		s.Commit != s.Applied || s.Last != s.Applied || s.Term != before.Term || s.Role != "leader" || !s.Ready {
		t.Fatalf("incomplete acknowledged batch: indices=%v status=%+v", indices, s)
	}
	crash(true)
}

func batchCrashRun(t *testing.T, mode string) (string, batchCrashEvidence) {
	t.Helper()
	root := t.TempDir()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestWeightedRaftBatchCrashHelper$", "-test.count=1")
	cmd.Env = append(os.Environ(), batchCrashModeEnv+"="+mode, batchCrashRootEnv+"="+root)
	output, err := cmd.CombinedOutput()
	if ctx.Err() != nil {
		t.Fatalf("batch crash subprocess timeout: %v\n%s", ctx.Err(), output)
	}
	var exit *exec.ExitError
	if !errors.As(err, &exit) {
		t.Fatalf("batch crash subprocess did not exit by SIGKILL: %v\n%s", err, output)
	}
	status, ok := exit.ProcessState.Sys().(syscall.WaitStatus)
	if !ok || !status.Signaled() || status.Signal() != syscall.SIGKILL {
		t.Fatalf("batch crash subprocess exited without requested SIGKILL: %v\n%s", exit.ProcessState, output)
	}
	raw, err := os.ReadFile(filepath.Join(root, "batch-crash-evidence.json"))
	if err != nil {
		t.Fatalf("subprocess never reached real batch transaction/ACK boundary: %v\n%s", err, output)
	}
	var evidence batchCrashEvidence
	if err := json.Unmarshal(raw, &evidence); err != nil {
		t.Fatal(err)
	}
	if evidence.Stage != mode || len(evidence.Indices) != len(batchCrashPayloads) || len(evidence.DurableACKs) == 0 || evidence.Succeeded != (mode == "after-ack") {
		t.Fatalf("invalid batch crash boundary evidence: %+v", evidence)
	}
	for i, index := range evidence.Indices {
		if index != evidence.Before.Last+uint64(i)+1 {
			t.Fatalf("batch crash evidence contains nonconsecutive indices: %+v", evidence)
		}
	}
	return root, evidence
}

func TestWeightedRaftBatchAtomicLocalCommitSurvivesSIGKILL(t *testing.T) {
	for _, mode := range []string{"before-commit", "after-commit", "after-ack"} {
		t.Run(mode, func(t *testing.T) {
			root, evidence := batchCrashRun(t, mode)
			disk := pendingCrashReadDisk(t, filepath.Join(root, "a"))
			wantCommit := evidence.Before.Commit
			wantData := make(map[uint64]string)
			for index, payload := range evidence.Baseline {
				wantData[index] = payload
			}
			if mode != "before-commit" {
				wantCommit = evidence.Indices[len(evidence.Indices)-1]
				for i, index := range evidence.Indices {
					wantData[index] = batchCrashPayloads[i]
				}
			}
			if disk.hard.Commit != wantCommit || uint64(len(disk.entries)) != wantCommit {
				t.Fatalf("batch entries and hard commit were not all-or-none: mode=%s hard=%+v entries=%d want=%d", mode, disk.hard, len(disk.entries), wantCommit)
			}
			gotData := make(map[uint64]string)
			for _, entry := range disk.entries {
				if entry.Kind == "command" {
					gotData[entry.Index] = string(entry.Data)
				}
			}
			if !reflect.DeepEqual(gotData, wantData) {
				t.Fatalf("crash changed confirmed prefix or batch contents: got=%v want=%v", gotData, wantData)
			}
			for _, id := range evidence.DurableACKs {
				peer := pendingCrashReadDisk(t, filepath.Join(root, id))
				if uint64(len(peer.entries)) < evidence.Indices[len(evidence.Indices)-1] {
					t.Fatalf("claimed complete-tail durable voter %q lacks batch tail", id)
				}
				for i, index := range evidence.Indices {
					entry := peer.entries[index-1]
					if entry.Index != index || entry.Term != evidence.Before.Term || entry.Kind != "command" || string(entry.Data) != batchCrashPayloads[i] {
						t.Fatalf("ACKed voter %q contains another batch entry: %+v", id, entry)
					}
				}
				if mode == "before-commit" && peer.hard.Commit >= evidence.Indices[0] {
					t.Fatalf("unpublished batch commit advertised to voter %q: %+v", id, peer.hard)
				}
			}
			for reopen := 0; reopen < 2; reopen++ {
				machine := &weightedTestMachine{data: map[uint64]string{}}
				node, err := Open(pendingCrashConfig(filepath.Join(root, "a"), "a", false, machine.apply))
				if err != nil {
					t.Fatal(err)
				}
				if err := node.Start(context.Background()); err != nil {
					_ = node.Close()
					t.Fatal(err)
				}
				s := node.Status()
				got := machine.snapshot()
				if err := node.Close(); err != nil {
					t.Fatal(err)
				}
				if s.Commit != wantCommit || s.Last != wantCommit || s.Applied != wantCommit || !s.Ready || !reflect.DeepEqual(got, wantData) {
					t.Fatalf("reopen %d lost all-or-none batch/replayed uncommitted data: status=%+v got=%v want=%v", reopen, s, got, wantData)
				}
			}
		})
	}
}
