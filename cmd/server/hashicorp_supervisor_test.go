package server

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestHashicorpMetaSupervisorInitRequiresChildAndValidBounds(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	if err := os.MkdirAll(filepath.Join(home, ".compactfs"), 0o700); err != nil {
		t.Fatal(err)
	}
	child := []string{"--cluster-config", "meta.json", "--listen", "127.0.0.1:7410"}
	command := &hashicorpMetaSupervisorCommand{}
	args := []string{"--restart-backoff", "10ms", "--restart-backoff-max", "100ms", "--stable-after", "1s", "--"}
	args = append(args, child...)
	if err := command.Init(args...); err != nil {
		t.Fatalf("valid supervisor arguments: %v", err)
	}
	if command.restartBackoff != 10*time.Millisecond || command.restartBackoffMax != 100*time.Millisecond || command.stableAfter != time.Second {
		t.Fatalf("parsed restart bounds: %+v", command)
	}
	if len(command.metaArgs) != len(child) {
		t.Fatalf("child args = %v, want %v", command.metaArgs, child)
	}
	for _, tc := range []struct {
		name string
		args []string
	}{
		{name: "missing separator", args: child},
		{name: "missing child", args: []string{"--"}},
		{name: "zero delay", args: []string{"--restart-backoff", "0", "--", "--cluster-config", "meta.json", "--listen", "127.0.0.1:7410"}},
		{name: "max below initial", args: []string{"--restart-backoff", "20ms", "--restart-backoff-max", "10ms", "--", "--cluster-config", "meta.json", "--listen", "127.0.0.1:7410"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := (&hashicorpMetaSupervisorCommand{}).Init(tc.args...); err == nil {
				t.Fatalf("accepted invalid arguments: %v", tc.args)
			}
		})
	}
}

type fakeSupervisedHashiCorpMetaProcess struct {
	mu          sync.Mutex
	starts      int
	exitOnStart bool
	started     chan int
	stops       int
}

func (p *fakeSupervisedHashiCorpMetaProcess) start(string, []string) error {
	p.mu.Lock()
	p.starts++
	start := p.starts
	p.mu.Unlock()
	if p.started != nil {
		select {
		case p.started <- start:
		default:
		}
	}
	return nil
}

func (p *fakeSupervisedHashiCorpMetaProcess) exited() (bool, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.exitOnStart, nil
}

func (p *fakeSupervisedHashiCorpMetaProcess) stop(context.Context) error {
	p.mu.Lock()
	p.stops++
	p.mu.Unlock()
	return nil
}

func (p *fakeSupervisedHashiCorpMetaProcess) pid() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return 30000 + p.starts
}

func TestHashicorpMetaSupervisorRestartsSameOwnedChildUntilCancelled(t *testing.T) {
	child := &fakeSupervisedHashiCorpMetaProcess{exitOnStart: true, started: make(chan int, 8)}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var output bytes.Buffer
	done := make(chan error, 1)
	go func() {
		done <- superviseHashiCorpMetaProcess(ctx, child, "compactfs", []string{"server", "meta"}, &output, time.Millisecond, 4*time.Millisecond, time.Hour)
	}()
	starts := 0
	for starts < 3 {
		select {
		case <-child.started:
			starts++
		case <-time.After(2 * time.Second):
			t.Fatalf("supervisor did not restart child; starts=%d output=%s", starts, output.String())
		}
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("supervisor did not stop after cancellation")
	}
	if !strings.Contains(output.String(), "started attempt=1") || !strings.Contains(output.String(), "child exited attempt=1") {
		t.Fatalf("missing restart evidence: %s", output.String())
	}
}

func TestHashicorpMetaSupervisorRejectsInvalidLoopInputs(t *testing.T) {
	child := &fakeSupervisedHashiCorpMetaProcess{}
	if err := superviseHashiCorpMetaProcess(context.Background(), nil, "compactfs", []string{"server", "meta"}, nil, time.Millisecond, time.Millisecond, time.Second); err == nil {
		t.Fatal("nil child accepted")
	}
	if err := superviseHashiCorpMetaProcess(context.Background(), child, "", []string{"server", "meta"}, nil, time.Millisecond, time.Millisecond, time.Second); err == nil {
		t.Fatal("empty executable accepted")
	}
	if err := superviseHashiCorpMetaProcess(context.Background(), child, "compactfs", []string{"server", "meta"}, nil, 0, time.Millisecond, time.Second); err == nil {
		t.Fatal("zero initial backoff accepted")
	}
	if err := superviseHashiCorpMetaProcess(context.Background(), child, "compactfs", []string{"server", "meta"}, nil, 2*time.Millisecond, time.Millisecond, time.Second); err == nil {
		t.Fatal("max below initial backoff accepted")
	}
	if err := superviseHashiCorpMetaProcess(context.Background(), child, "compactfs", []string{"server", "meta"}, nil, time.Millisecond, time.Millisecond, 0); err == nil {
		t.Fatal("zero stable interval accepted")
	}
}
