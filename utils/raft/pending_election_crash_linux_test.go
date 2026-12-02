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

const pendingElectionRootEnv = "CPFS_RAFT_PENDING_ELECTION_ROOT"
const pendingElectionModeEnv = "CPFS_RAFT_PENDING_ELECTION_MODE"

type pendingElectionEvidence struct {
	PID      int
	Mode     string
	Before   Status
	Indices  []uint64
	Payloads []string
	ACKs     []string
}

type pendingElectionCluster struct {
	nodes    map[string]*Node
	machines map[string]*weightedTestMachine
	servers  map[string]*httptest.Server
	client   *http.Client
}

// Every endpoint runs real HTTP Handle against its own default-sync bbolt WAL.
// Only a may campaign; this is a supported immutable configuration, not a test
// override of election or up-to-date checks.
func pendingElectionOpen(t *testing.T, root string, fresh bool, hook func(context.Context, string, string, Request, Response) error) *pendingElectionCluster {
	t.Helper()
	c := &pendingElectionCluster{nodes: map[string]*Node{}, machines: map[string]*weightedTestMachine{}, servers: map[string]*httptest.Server{}, client: &http.Client{Timeout: 2 * time.Second}}
	for _, id := range []string{"a", "b", "c"} {
		id := id
		c.servers[id] = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
			var q Request
			if err := json.NewDecoder(io.LimitReader(request.Body, 1<<20)).Decode(&q); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			p, err := c.nodes[id].Handle(request.Context(), request.Header.Get("X-Test-From"), q)
			if err != nil {
				http.Error(w, err.Error(), http.StatusServiceUnavailable)
				return
			}
			_ = json.NewEncoder(w).Encode(p)
		}))
	}
	t.Cleanup(func() {
		for _, node := range c.nodes {
			_ = node.Close()
		}
		for _, server := range c.servers {
			server.Close()
		}
		c.client.CloseIdleConnections()
	})
	for _, id := range []string{"a", "b", "c"} {
		id := id
		machine := &weightedTestMachine{data: map[uint64]string{}}
		cfg := pendingCrashConfig(filepath.Join(root, id), id, fresh, machine.apply)
		cfg.ClusterID = "pending-election-crash"
		cfg.Members = []Member{{ID: "a", Weight: 1, Priority: 100}, {ID: "b", Weight: 1}, {ID: "c", Weight: 1}}
		cfg.Call = func(ctx context.Context, peer string, q Request) (Response, error) {
			body, err := json.Marshal(q)
			if err != nil {
				return Response{}, err
			}
			request, err := http.NewRequestWithContext(ctx, http.MethodPost, c.servers[peer].URL, bytes.NewReader(body))
			if err != nil {
				return Response{}, err
			}
			request.Header.Set("X-Test-From", id)
			response, err := c.client.Do(request)
			if err != nil {
				return Response{}, err
			}
			defer response.Body.Close()
			if response.StatusCode != http.StatusOK {
				return Response{}, fmt.Errorf("election crash HTTP status %d", response.StatusCode)
			}
			var p Response
			if err := json.NewDecoder(io.LimitReader(response.Body, 1<<20)).Decode(&p); err != nil {
				return Response{}, err
			}
			if hook != nil {
				if err := hook(ctx, id, peer, q, p); err != nil {
					return Response{}, err
				}
			}
			return p, nil
		}
		node, err := Open(cfg)
		if err != nil {
			t.Fatal(err)
		}
		c.nodes[id], c.machines[id] = node, machine
	}
	for _, id := range []string{"a", "b", "c"} {
		if err := c.nodes[id].Start(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	return c
}

func TestWeightedRaftPendingElectionCrashHelper(t *testing.T) {
	mode := os.Getenv(pendingElectionModeEnv)
	if mode == "" {
		t.Skip("owned subprocess only")
	}
	root := os.Getenv(pendingElectionRootEnv)
	if root == "" || (mode != "scalar" && mode != "batch") {
		t.Fatal("invalid owned crash input")
	}
	payloads := []string{"election-tail-one"}
	if mode == "batch" {
		payloads = append(payloads, "election-tail-two", "election-tail-three")
	}
	acks := make(chan string, 4)
	var mu sync.Mutex
	seen := map[string]bool{}
	c := pendingElectionOpen(t, root, true, func(ctx context.Context, from, peer string, q Request, p Response) error {
		if from != "a" || !pendingTestContains(q, payloads[0]) {
			return nil
		}
		if !p.Success || !p.VotingReady || p.NodeID != peer || p.Term != q.Term || p.ConfigHash != q.ConfigHash || p.MatchIndex != q.PrevLogIndex+uint64(len(q.Entries)) {
			return errors.New("candidate did not receive an exact durable follower ACK")
		}
		mu.Lock()
		if !seen[peer] {
			seen[peer] = true
			acks <- peer
		}
		mu.Unlock()
		// Both followers have completed their real synchronous Handle. No ACK
		// reaches the leader before SIGKILL; no cancellation/Close can preserve
		// a RAM-only pending tail on its behalf.
		<-ctx.Done()
		return ctx.Err()
	})
	leader := c.nodes["a"]
	leader.campaign()
	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	if err := leader.ReadBarrier(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := leader.ProposeInTermProof(ctx, leader.Status().Term, []byte("confirmed-before-election-crash")); err != nil {
		t.Fatal(err)
	}
	before := leader.Status()
	if before.Last != before.Commit || before.Commit != before.Applied {
		t.Fatalf("unstable baseline: %+v", before)
	}
	evidence := pendingElectionEvidence{PID: os.Getpid(), Mode: mode, Before: before, Payloads: payloads}
	commands := make([][]byte, len(payloads))
	for i, payload := range payloads {
		commands[i] = []byte(payload)
		evidence.Indices = append(evidence.Indices, before.Last+uint64(i)+1)
	}
	result := make(chan error, 1)
	go func() {
		if mode == "batch" {
			_, err := leader.ProposeBatchInTerm(ctx, before.Term, commands)
			result <- err
		} else {
			_, err := leader.ProposeInTermProof(ctx, before.Term, commands[0])
			result <- err
		}
	}()
	for len(evidence.ACKs) < 2 {
		select {
		case id := <-acks:
			evidence.ACKs = append(evidence.ACKs, id)
		case err := <-result:
			t.Fatalf("proposal returned before held ACK crash boundary: %v", err)
		case <-ctx.Done():
			t.Fatal("both real durable follower appends were not reached")
		}
	}
	raw, err := json.Marshal(evidence)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "election-crash-evidence.json"), raw, 0600); err != nil {
		t.Fatal(err)
	}
	_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
	t.Fatal("owned child survived SIGKILL")
}

func TestWeightedRaftPriorityZeroVotersSIGKILLReelects(t *testing.T) {
	for _, mode := range []string{"scalar", "batch"} {
		t.Run(mode, func(t *testing.T) {
			root := t.TempDir()
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			command := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestWeightedRaftPendingElectionCrashHelper$", "-test.count=1")
			command.Env = append(os.Environ(), pendingElectionRootEnv+"="+root, pendingElectionModeEnv+"="+mode, "TMPDIR="+root)
			output, err := command.CombinedOutput()
			if bytes.Contains(output, []byte("WARNING: DATA RACE")) {
				t.Fatalf("SIGKILL child reported a data race: %s", output)
			}
			var exit *exec.ExitError
			if ctx.Err() != nil || !errors.As(err, &exit) {
				t.Fatalf("owned child did not reach SIGKILL: err=%v ctx=%v output=%s", err, ctx.Err(), output)
			}
			status, ok := exit.ProcessState.Sys().(syscall.WaitStatus)
			if !ok || !status.Signaled() || status.Signal() != syscall.SIGKILL {
				t.Fatalf("owned child termination was not SIGKILL: %v output=%s", exit.ProcessState, output)
			}
			raw, err := os.ReadFile(filepath.Join(root, "election-crash-evidence.json"))
			if err != nil {
				t.Fatal(err)
			}
			var evidence pendingElectionEvidence
			if err := json.Unmarshal(raw, &evidence); err != nil {
				t.Fatal(err)
			}
			if evidence.PID != command.Process.Pid || evidence.Mode != mode || len(evidence.ACKs) != 2 || len(evidence.Payloads) != len(evidence.Indices) {
				t.Fatalf("invalid owned crash evidence: %+v", evidence)
			}
			var localTail bool
			var confirmed []Entry
			wantData := map[uint64]string{}
			for _, id := range []string{"a", "b", "c"} {
				disk := pendingCrashReadDisk(t, filepath.Join(root, id))
				t.Logf("cold node=%s hard=%+v last=%d", id, disk.hard, len(disk.entries))
				if disk.hard.Commit != evidence.Before.Commit {
					t.Fatalf("held ACK unexpectedly committed %s: %+v", id, disk.hard)
				}
				if uint64(len(disk.entries)) < evidence.Before.Commit {
					t.Fatalf("node %s lost committed prefix", id)
				}
				prefix := disk.entries[:evidence.Before.Commit]
				if id == "a" {
					confirmed = prefix
				} else if !reflect.DeepEqual(confirmed, prefix) {
					t.Fatalf("original complete committed prefix changed at %s", id)
				}
				for _, entry := range disk.entries {
					if entry.Index <= evidence.Before.Commit && entry.Kind == "command" {
						if old, exists := wantData[entry.Index]; exists && old != string(entry.Data) {
							t.Fatalf("confirmed prefix diverged at %s/%d", id, entry.Index)
						}
						wantData[entry.Index] = string(entry.Data)
					}
				}
				for i, index := range evidence.Indices {
					if index > uint64(len(disk.entries)) {
						if id != "a" {
							t.Fatalf("durable ACK voter %s lacks index %d", id, index)
						}
						continue
					}
					entry := disk.entries[index-1]
					want := Entry{Index: index, Term: evidence.Before.Term, Kind: "command", Data: []byte(evidence.Payloads[i])}
					want.Checksum = weightedEntryChecksum(want)
					if !reflect.DeepEqual(entry, want) {
						t.Fatalf("original candidate bytes/checksum changed at %s/%d: %+v", id, index, entry)
					}
					if id == "a" && i == len(evidence.Indices)-1 {
						localTail = true
					}
				}
			}
			// Bootstrap=false preserves the original identity and every WAL byte.
			c := pendingElectionOpen(t, root, false, nil)
			for _, id := range []string{"a", "b", "c"} {
				if !reflect.DeepEqual(c.machines[id].snapshot(), wantData) {
					t.Fatalf("uncommitted candidate replayed before election at %s", id)
				}
			}
			leader := c.nodes["a"]
			leader.campaign()
			if s := leader.Status(); s.Role != "leader" || !localTail {
				t.Fatalf("eligible candidate stranded by non-campaigning voter tail: localTail=%t a=%+v b=%+v c=%+v", localTail, s, c.nodes["b"].Status(), c.nodes["c"].Status())
			}
			readCtx, readCancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer readCancel()
			if err := leader.ReadBarrier(readCtx); err != nil {
				t.Fatal(err)
			}
			for i, index := range evidence.Indices {
				wantData[index] = evidence.Payloads[i]
			}
			proof, err := leader.ProposeInTermProof(readCtx, leader.Status().Term, []byte("new-writer-after-cold-election"))
			if err != nil {
				t.Fatal(err)
			}
			wantData[proof.Index] = "new-writer-after-cold-election"
			weightedWait(t, func() bool {
				for _, machine := range c.machines {
					if !reflect.DeepEqual(machine.snapshot(), wantData) {
						return false
					}
				}
				return true
			})
			for _, node := range c.nodes {
				if err := node.Close(); err != nil {
					t.Fatal(err)
				}
			}
			second := pendingElectionOpen(t, root, false, nil)
			for _, id := range []string{"a", "b", "c"} {
				s := second.nodes[id].Status()
				if s.Commit < proof.Index || s.Applied != s.Commit || !reflect.DeepEqual(second.machines[id].snapshot(), wantData) {
					t.Fatalf("second reopen lost original/new commands at %s: status=%+v got=%v want=%v", id, s, second.machines[id].snapshot(), wantData)
				}
			}
		})
	}
}
