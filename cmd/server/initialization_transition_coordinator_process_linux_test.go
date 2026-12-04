//go:build linux

package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	cr "github.com/lfhy/compactfs/cmd/cluster"
	"github.com/lfhy/compactfs/fs/cluster"
)

const metaInitializationCoordinatorEnv = "CPFS_META_INITIALIZATION_COORDINATOR_HELPER"
const metaInitializationCoordinatorRequestLimit = 2 << 20
const metaInitializationCoordinatorResultLimit = 512 << 10

// Credentials use only the owned stdin pipe. The public configuration's RPC
// field remains json:"-" and no request is copied to disk, argv or test logs.
type metaInitializationCoordinatorRPC struct {
	ClusterID        string        `json:"cluster_id"`
	NodeID           string        `json:"node_id"`
	AccessKeyID      string        `json:"access_key_id"`
	SecretAccessKey  string        `json:"secret_access_key"`
	SecurityToken    string        `json:"security_token,omitempty"`
	MaxMessageBytes  int64         `json:"max_message_bytes"`
	MaxInflight      int           `json:"max_inflight,omitempty"`
	WriteQueue       int           `json:"write_queue,omitempty"`
	HandshakeTimeout time.Duration `json:"handshake_timeout,omitempty"`
	WriteTimeout     time.Duration `json:"write_timeout,omitempty"`
	PingInterval     time.Duration `json:"ping_interval,omitempty"`
}

type metaInitializationCoordinatorRequest struct {
	Configuration cr.MigrationRolloutConfig        `json:"configuration"`
	RPC           metaInitializationCoordinatorRPC `json:"rpc"`
}

type metaInitializationCoordinatorCheckpoint struct {
	PID    int                       `json:"pid"`
	Done   bool                      `json:"done"`
	Exists bool                      `json:"exists"`
	Status cr.MigrationRolloutStatus `json:"status"`
	Error  string                    `json:"error,omitempty"`
}

type metaInitializationCoordinatorExit struct {
	Exit bool `json:"exit"`
}

// Only one public Step runs in this actual coordinator OS process. FD3 is a
// private typed checkpoint pipe, kept separate from Go test stdout/stderr.
// Holding stdin after successful Step+Status lets the owner kill precisely at
// a completed durable phase; it is not an injection inside Sync/publication.
func TestMetaInitializationTransitionCoordinatorHelper(t *testing.T) {
	if os.Getenv(metaInitializationCoordinatorEnv) != "1" {
		return
	}
	output := os.NewFile(3, "owned-coordinator-checkpoint")
	if output == nil {
		t.Fatal("missing owned coordinator checkpoint descriptor")
	}
	// Nested external lifecycle commands must not keep this result pipe open.
	syscall.CloseOnExec(3)
	defer output.Close()
	decoder := json.NewDecoder(io.LimitReader(os.Stdin, metaInitializationCoordinatorRequestLimit))
	decoder.DisallowUnknownFields()
	var request metaInitializationCoordinatorRequest
	if err := decoder.Decode(&request); err != nil {
		t.Fatalf("decode private coordinator input: %v", err)
	}
	if request.Configuration.HashiCorpInitializationTransition == nil {
		t.Fatal("missing explicit initialization transition")
	}
	rpc := request.RPC
	request.Configuration.HashiCorpInitializationTransition.RPC = cluster.RPCClientConfig{
		ClusterID: rpc.ClusterID, NodeID: rpc.NodeID, AccessKeyID: rpc.AccessKeyID, SecretAccessKey: rpc.SecretAccessKey, SecurityToken: rpc.SecurityToken,
		MaxMessageBytes: rpc.MaxMessageBytes, MaxInflight: rpc.MaxInflight, WriteQueue: rpc.WriteQueue, HandshakeTimeout: rpc.HandshakeTimeout, WriteTimeout: rpc.WriteTimeout, PingInterval: rpc.PingInterval,
	}
	// Unexpected parent cleanup first sends SIGTERM. This cancels Step and lets
	// its existing runCommand own process-group termination and Wait, rather
	// than orphaning an in-flight external lifecycle command with early KILL.
	signalContext, stopSignal := signal.NotifyContext(t.Context(), syscall.SIGTERM)
	defer stopSignal()
	stepContext, cancelStep := context.WithTimeout(signalContext, 60*time.Second)
	defer cancelStep()
	checkpoint := metaInitializationCoordinatorCheckpoint{PID: os.Getpid()}
	rollout, err := cr.NewMigrationRollout(request.Configuration)
	if err == nil {
		checkpoint.Done, err = rollout.Step(stepContext)
	}
	if err == nil {
		checkpoint.Status, checkpoint.Exists, err = rollout.Status()
	}
	if err != nil {
		checkpoint.Error = err.Error()
	}
	if err := json.NewEncoder(output).Encode(checkpoint); err != nil {
		if signalContext.Err() != nil {
			return
		}
		t.Fatalf("write coordinator checkpoint: %v", err)
	}
	if err := output.Close(); err != nil {
		t.Fatalf("close coordinator checkpoint: %v", err)
	}
	if checkpoint.Error != "" {
		return
	}
	var leave metaInitializationCoordinatorExit
	if err := decoder.Decode(&leave); err != nil {
		if signalContext.Err() != nil || errors.Is(err, io.EOF) {
			return
		}
		t.Fatalf("decode owned coordinator exit: %v", err)
	}
	if !leave.Exit {
		t.Fatal("invalid owned coordinator exit acknowledgement")
	}
}

type metaInitializationCoordinatorRecord struct {
	Ordinal              int    `json:"ordinal"`
	PID                  int    `json:"pid"`
	Executable           string `json:"executable"`
	WantPhase            string `json:"want_phase"`
	ObservedPhase        string `json:"observed_phase"`
	Done                 bool   `json:"done"`
	CheckpointReceived   bool   `json:"checkpoint_received"`
	ExitKind             string `json:"exit_kind"`
	ExitCode             int    `json:"exit_code"`
	Signal               string `json:"signal"`
	Waited               bool   `json:"waited"`
	ConfigurationWritten bool   `json:"configuration_written"`
	ResultReaderJoined   bool   `json:"result_reader_joined"`
	PipesClosed          bool   `json:"pipes_closed"`
}

func (r *metaInitializationTransitionRollout) stepProcess(t *testing.T, want string, done bool) cr.MigrationRolloutStatus {
	t.Helper()
	if r.cfg.HashiCorpInitializationTransition == nil {
		t.Fatal("coordinator request lacks explicit transition")
	}
	rpc := r.cfg.HashiCorpInitializationTransition.RPC
	if rpc.HTTPClient != nil {
		t.Fatal("owned coordinator requires the configured default RPC HTTP client")
	}
	request := metaInitializationCoordinatorRequest{Configuration: r.cfg, RPC: metaInitializationCoordinatorRPC{
		ClusterID: rpc.ClusterID, NodeID: rpc.NodeID, AccessKeyID: rpc.AccessKeyID, SecretAccessKey: rpc.SecretAccessKey, SecurityToken: rpc.SecurityToken,
		MaxMessageBytes: rpc.MaxMessageBytes, MaxInflight: rpc.MaxInflight, WriteQueue: rpc.WriteQueue, HandshakeTimeout: rpc.HandshakeTimeout, WriteTimeout: rpc.WriteTimeout, PingInterval: rpc.PingInterval,
	}}
	raw, err := json.Marshal(request)
	if err != nil {
		t.Fatal(err)
	}
	if len(raw)+64 > metaInitializationCoordinatorRequestLimit {
		t.Fatal("owned coordinator request exceeds limit")
	}
	raw = append(raw, '\n')
	resultReader, resultWriter, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	ordinal := len(r.coordinatorProcesses) + 1
	logPath := filepath.Join(filepath.Dir(r.cfg.StatePath), fmt.Sprintf("coordinator-process-%02d-%s.log", ordinal, want))
	log, err := os.OpenFile(logPath, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		resultReader.Close()
		resultWriter.Close()
		t.Fatal(err)
	}
	executable, err := os.Executable()
	if err != nil {
		resultReader.Close()
		resultWriter.Close()
		log.Close()
		t.Fatal(err)
	}
	command := exec.Command(executable, "-test.run=^TestMetaInitializationTransitionCoordinatorHelper$", "-test.count=1", "-test.timeout=90s")
	for _, value := range os.Environ() {
		if !strings.HasPrefix(value, metaInitializationCoordinatorEnv+"=") {
			command.Env = append(command.Env, value)
		}
	}
	command.Env = append(command.Env, metaInitializationCoordinatorEnv+"=1", "GOMAXPROCS=2")
	command.ExtraFiles = []*os.File{resultWriter}
	command.Stdout, command.Stderr = log, log
	input, err := command.StdinPipe()
	if err != nil {
		resultReader.Close()
		resultWriter.Close()
		log.Close()
		t.Fatal(err)
	}
	callContext, cancelCall := context.WithTimeout(t.Context(), 75*time.Second)
	defer cancelCall()
	started, waited, readerStarted, readerJoined := false, false, false, false
	waitResult := make(chan error, 1)
	waitJoined := make(chan struct{})
	readerDone := make(chan struct{})
	type decoded struct {
		Checkpoint metaInitializationCoordinatorCheckpoint
		Err        error
	}
	result := make(chan decoded, 1)
	// Register before Start or any later fatal. Exactly one goroutine owns Wait.
	// A failed call gets graceful cancellation first; unexpected forced cleanup
	// is a test error and never counts as an accepted phase-boundary SIGKILL.
	defer func() {
		if started && !waited {
			_ = command.Process.Signal(syscall.SIGTERM)
			_ = input.Close()
			_ = resultReader.Close()
			select {
			case <-waitResult:
				waited = true
			case <-time.After(8 * time.Second):
				t.Errorf("owned coordinator required unexpected forced cleanup; log=%s", logPath)
				_ = command.Process.Kill()
				select {
				case <-waitResult:
					waited = true
				case <-time.After(8 * time.Second):
					t.Errorf("owned coordinator did not join after forced cleanup; log=%s", logPath)
				}
			}
		}
		_ = input.Close()
		_ = resultReader.Close()
		_ = resultWriter.Close()
		if started && waited {
			select {
			case <-waitJoined:
			case <-time.After(2 * time.Second):
				t.Error("owned coordinator Wait goroutine did not join")
			}
		}
		if readerStarted && !readerJoined {
			select {
			case <-readerDone:
				readerJoined = true
			case <-time.After(2 * time.Second):
				t.Error("owned coordinator checkpoint reader did not join")
			}
		}
		if !started {
			_ = log.Close()
		}
	}()
	inputFile, ok := input.(*os.File)
	if !ok {
		t.Fatal("owned coordinator stdin is not a deadline-capable pipe")
	}
	deadline, _ := callContext.Deadline()
	if err := inputFile.SetWriteDeadline(deadline); err != nil {
		t.Fatalf("set private coordinator pipe deadline: %v", err)
	}
	if err := command.Start(); err != nil {
		t.Fatal(err)
	}
	started = true
	go func() { defer close(waitJoined); err := command.Wait(); _ = log.Close(); waitResult <- err }()
	// The parent must release its duplicate FD3 write end immediately. Only the
	// child owns publication, and its Close gives the decoder a definite EOF.
	if err := resultWriter.Close(); err != nil {
		t.Fatal(err)
	}
	readerStarted = true
	go func() {
		defer close(readerDone)
		var checkpoint metaInitializationCoordinatorCheckpoint
		decoder := json.NewDecoder(io.LimitReader(resultReader, metaInitializationCoordinatorResultLimit))
		decoder.DisallowUnknownFields()
		err := decoder.Decode(&checkpoint)
		if err == nil {
			if trailing := decoder.Decode(&struct{}{}); !errors.Is(trailing, io.EOF) {
				err = errors.New("coordinator checkpoint has trailing data")
			}
		}
		result <- decoded{checkpoint, err}
	}()
	if _, err := input.Write(raw); err != nil {
		t.Fatalf("write private coordinator request: %v; log=%s", err, logPath)
	}
	var checkpoint metaInitializationCoordinatorCheckpoint
	for {
		select {
		case event := <-r.events:
			event.Reply <- r.handle(event.Request)
		case response := <-result:
			select {
			case <-readerDone:
				readerJoined = true
			case <-callContext.Done():
				t.Fatal("owned coordinator checkpoint reader did not join")
			}
			if response.Err != nil {
				t.Fatalf("decode coordinator checkpoint: %v; log=%s", response.Err, logPath)
			}
			checkpoint = response.Checkpoint
			if checkpoint.PID != command.Process.Pid || checkpoint.PID == os.Getpid() || checkpoint.PID <= 1 {
				t.Fatal("checkpoint did not originate from the owned separate coordinator process")
			}
			if checkpoint.Error != "" || checkpoint.Done != done || !checkpoint.Exists || checkpoint.Status.Phase != want {
				t.Fatalf("public coordinator Step want phase=%s done=%t got phase=%s done=%t exists=%t err=%s; log=%s", want, done, checkpoint.Status.Phase, checkpoint.Done, checkpoint.Exists, checkpoint.Error, logPath)
			}
			goto checkpointReady
		case err := <-waitResult:
			waited = true
			t.Fatalf("owned coordinator exited before checkpoint: %v; log=%s", err, logPath)
		case <-callContext.Done():
			t.Fatalf("owned coordinator Step timeout: %v; log=%s", callContext.Err(), logPath)
		}
	}
checkpointReady:
	persistedRaw, err := os.ReadFile(r.cfg.StatePath)
	if err != nil {
		t.Fatal(err)
	}
	var persisted struct {
		Version uint32 `json:"format_version"`
		Phase   string `json:"phase"`
		Proof   struct {
			Version uint32 `json:"format_version"`
		} `json:"proof"`
	}
	if err := json.Unmarshal(persistedRaw, &persisted); err != nil {
		t.Fatal(err)
	}
	if persisted.Version != 8 || persisted.Phase != want || done && persisted.Proof.Version != 5 {
		t.Fatal("owned coordinator checkpoint does not match its persisted state8/proof5 phase")
	}
	record := metaInitializationCoordinatorRecord{Ordinal: ordinal, PID: command.Process.Pid, Executable: executable, WantPhase: want, ObservedPhase: checkpoint.Status.Phase, Done: done, CheckpointReceived: true, ConfigurationWritten: true, ResultReaderJoined: readerJoined}
	kill := want == "release_pending" || want == "serving" && !r.servingCoordinatorKilled
	// Step has returned and its external command Waits finished. Killing this
	// PID cannot kill or abandon the products, which remain owned by the parent.
	if kill {
		if err := command.Process.Kill(); err != nil {
			t.Fatalf("SIGKILL owned checkpointed coordinator: %v", err)
		}
		record.ExitKind, record.Signal = "sigkill", "SIGKILL"
	} else {
		if err := json.NewEncoder(input).Encode(metaInitializationCoordinatorExit{Exit: true}); err != nil {
			t.Fatalf("acknowledge owned coordinator exit: %v", err)
		}
		record.ExitKind = "clean"
	}
	if err := input.Close(); err != nil && !errors.Is(err, os.ErrClosed) {
		t.Fatal(err)
	}
	select {
	case waitErr := <-waitResult:
		waited = true
		if kill {
			var exit *exec.ExitError
			if !errors.As(waitErr, &exit) {
				t.Fatalf("owned coordinator was not killed: %v", waitErr)
			}
			status, ok := exit.Sys().(syscall.WaitStatus)
			if !ok || !status.Signaled() || status.Signal() != syscall.SIGKILL {
				t.Fatalf("owned coordinator exit was not exact SIGKILL: %v", waitErr)
			}
		} else if waitErr != nil {
			t.Fatalf("owned coordinator did not exit cleanly: %v; log=%s", waitErr, logPath)
		}
	case <-callContext.Done():
		t.Fatalf("owned coordinator did not join after checkpoint: %v", callContext.Err())
	}
	select {
	case <-waitJoined:
	case <-time.After(2 * time.Second):
		t.Fatal("owned coordinator Wait goroutine did not join")
	}
	record.Waited = true
	record.ExitCode = command.ProcessState.ExitCode()
	if kill && record.ExitCode != -1 || !kill && record.ExitCode != 0 {
		t.Fatalf("wrong coordinator exit code %d", record.ExitCode)
	}
	if err := resultReader.Close(); err != nil && !errors.Is(err, os.ErrClosed) {
		t.Fatal(err)
	}
	record.PipesClosed = true
	if want == "serving" && kill {
		r.servingCoordinatorKilled = true
	}
	r.coordinatorProcesses = append(r.coordinatorProcesses, record)
	logRaw, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(logRaw, []byte("WARNING: DATA RACE")) || bytes.Contains(logRaw, []byte("race detected during execution")) || bytes.Contains(logRaw, []byte("--- FAIL:")) {
		t.Fatalf("coordinator child log reports failure: %s", logPath)
	}
	return checkpoint.Status
}
