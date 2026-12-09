//go:build linux

package server

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
	"time"
)

const (
	metaExternalSupervisorHelperEnv = "CPFS_META_EXTERNAL_SUPERVISOR_HELPER"
	metaExternalSupervisorRootEnv   = "CPFS_META_EXTERNAL_SUPERVISOR_ROOT"
	metaExternalSupervisorTempEnv   = "CPFS_META_EXTERNAL_SUPERVISOR_TEMP"
)

// TestMetaExternalSupervisorHelperProcess is a test-only supervisor process.
// The parent test owns its stdin/stdout JSON protocol, while this helper owns
// every Meta child process and its SIGKILL/SIGTERM lifecycle. It is not the
// production systemd/operator supervisor; it closes the narrower gap where the
// lifecycle test itself previously signalled the Meta processes.
func TestMetaExternalSupervisorHelperProcess(t *testing.T) {
	if os.Getenv(metaExternalSupervisorHelperEnv) != "1" {
		t.Skip("external Meta supervisor helper process")
	}
	root := os.Getenv(metaExternalSupervisorRootEnv)
	temp := os.Getenv(metaExternalSupervisorTempEnv)
	if root == "" || temp == "" {
		t.Fatal("external Meta supervisor root and temp are required")
	}
	if err := runMetaExternalSupervisorHelper(os.Stdin, os.Stdout, root, temp); err != nil {
		t.Fatal(err)
	}
}

type metaExternalSupervisorRequest struct {
	Op   string   `json:"op"`
	Name string   `json:"name,omitempty"`
	Args []string `json:"args,omitempty"`
}

type metaExternalSupervisorResponse struct {
	PID       int    `json:"pid,omitempty"`
	StartTime string `json:"start_time,omitempty"`
	Error     string `json:"error,omitempty"`
}

type externalMetaChild struct {
	name string
	args []string
	cmd  *exec.Cmd
	log  *os.File
	done chan struct{}

	mu      sync.Mutex
	exited  bool
	exiterr error
}

func (c *externalMetaChild) hasExited() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.exited
}

func (c *externalMetaChild) exitError() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.exiterr
}

func startExternalMetaChild(root, temp, name string, args []string) (*externalMetaChild, error) {
	if name == "" || len(args) == 0 {
		return nil, errors.New("external supervisor start requires name and child arguments")
	}
	logPath := filepath.Join(root, name+".log")
	log, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return nil, err
	}
	command := exec.Command(args[0], args[1:]...)
	command.Dir = root
	command.Env = metaRestartEnvironment(os.Environ(), temp)
	command.Stdout, command.Stderr = log, log
	if err := command.Start(); err != nil {
		_ = log.Close()
		return nil, err
	}
	child := &externalMetaChild{name: name, args: append([]string(nil), args...), cmd: command, log: log, done: make(chan struct{})}
	go func() {
		err := command.Wait()
		child.mu.Lock()
		child.exiterr, child.exited = err, true
		child.mu.Unlock()
		close(child.done)
	}()
	return child, nil
}

func (c *externalMetaChild) wait(timeout time.Duration) error {
	select {
	case <-c.done:
		return c.exitError()
	case <-time.After(timeout):
		if c.cmd.Process != nil {
			_ = c.cmd.Process.Kill()
		}
		<-c.done
		return fmt.Errorf("external Meta child %s did not exit within %s", c.name, timeout)
	}
}

func (c *externalMetaChild) stop(signal syscall.Signal) error {
	if c == nil {
		return nil
	}
	if c.hasExited() {
		_ = c.log.Close()
		return c.exitError()
	}
	if c.cmd.Process == nil {
		_ = c.log.Close()
		return errors.New("external Meta child has no process")
	}
	if err := c.cmd.Process.Signal(signal); err != nil && !errors.Is(err, os.ErrProcessDone) {
		_ = c.log.Close()
		return err
	}
	err := c.wait(10 * time.Second)
	_ = c.log.Close()
	return err
}

type externalMetaSupervisorState struct {
	root, temp string
	children   map[string]*externalMetaChild
}

func runMetaExternalSupervisorHelper(stdin io.Reader, stdout io.Writer, root, temp string) error {
	state := &externalMetaSupervisorState{root: root, temp: temp, children: make(map[string]*externalMetaChild)}
	defer func() {
		for _, child := range state.children {
			_ = child.stop(syscall.SIGTERM)
		}
	}()
	scanner := bufio.NewScanner(stdin)
	scanner.Buffer(make([]byte, 4096), 1<<20)
	encoder := json.NewEncoder(stdout)
	for scanner.Scan() {
		var request metaExternalSupervisorRequest
		if err := json.Unmarshal(scanner.Bytes(), &request); err != nil {
			if encodeErr := encoder.Encode(metaExternalSupervisorResponse{Error: err.Error()}); encodeErr != nil {
				return encodeErr
			}
			continue
		}
		response := state.handle(request)
		if err := encoder.Encode(response); err != nil {
			return err
		}
		if request.Op == "shutdown" {
			return scanner.Err()
		}
	}
	if err := scanner.Err(); err != nil {
		return err
	}
	return nil
}

func (s *externalMetaSupervisorState) handle(request metaExternalSupervisorRequest) metaExternalSupervisorResponse {
	switch request.Op {
	case "start", "restart":
		if child := s.children[request.Name]; child != nil {
			if !child.hasExited() {
				if request.Op == "start" {
					return metaExternalSupervisorResponse{Error: "external Meta child is already running: " + request.Name}
				}
				if err := child.stop(syscall.SIGTERM); err != nil {
					return metaExternalSupervisorResponse{Error: err.Error()}
				}
			}
			delete(s.children, request.Name)
		}
		child, err := startExternalMetaChild(s.root, s.temp, request.Name, request.Args)
		if err != nil {
			return metaExternalSupervisorResponse{Error: err.Error()}
		}
		s.children[request.Name] = child
		startTime, err := metaRestartProcStartTime(child.cmd.Process.Pid)
		if err != nil {
			_ = child.stop(syscall.SIGKILL)
			delete(s.children, request.Name)
			return metaExternalSupervisorResponse{Error: err.Error()}
		}
		return metaExternalSupervisorResponse{PID: child.cmd.Process.Pid, StartTime: startTime}
	case "kill", "stop":
		child := s.children[request.Name]
		if child == nil {
			return metaExternalSupervisorResponse{Error: "external Meta child is not owned: " + request.Name}
		}
		signal := syscall.SIGKILL
		if request.Op == "stop" {
			signal = syscall.SIGTERM
		}
		err := child.stop(signal)
		delete(s.children, request.Name)
		if err != nil && request.Op == "kill" && child.exitError() == nil {
			return metaExternalSupervisorResponse{Error: err.Error()}
		}
		return metaExternalSupervisorResponse{}
	case "shutdown":
		var errs []error
		for name, child := range s.children {
			errs = append(errs, child.stop(syscall.SIGTERM))
			delete(s.children, name)
		}
		if err := errors.Join(errs...); err != nil {
			return metaExternalSupervisorResponse{Error: err.Error()}
		}
		return metaExternalSupervisorResponse{}
	default:
		return metaExternalSupervisorResponse{Error: "unknown external supervisor operation: " + request.Op}
	}
}

type externalMetaSupervisor struct {
	root, temp string
	cmd        *exec.Cmd
	stdin      io.WriteCloser
	stdout     io.ReadCloser
	scanner    *bufio.Scanner
	mu         sync.Mutex
}

func startExternalMetaSupervisor(t *testing.T, root, temp string) *externalMetaSupervisor {
	t.Helper()
	command := exec.Command(os.Args[0], "-test.run=^TestMetaExternalSupervisorHelperProcess$", "-test.count=1")
	command.Env = append(os.Environ(),
		metaExternalSupervisorHelperEnv+"=1",
		metaExternalSupervisorRootEnv+"="+root,
		metaExternalSupervisorTempEnv+"="+temp,
	)
	stdin, err := command.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdout, err := command.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	command.Stderr = os.Stderr
	if err := command.Start(); err != nil {
		t.Fatal(err)
	}
	supervisor := &externalMetaSupervisor{root: root, temp: temp, cmd: command, stdin: stdin, stdout: stdout, scanner: bufio.NewScanner(stdout)}
	supervisor.scanner.Buffer(make([]byte, 4096), 1<<20)
	return supervisor
}

func (s *externalMetaSupervisor) call(request metaExternalSupervisorRequest) (metaExternalSupervisorResponse, error) {
	if s == nil {
		return metaExternalSupervisorResponse{}, errors.New("external Meta supervisor is nil")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	payload, err := json.Marshal(request)
	if err != nil {
		return metaExternalSupervisorResponse{}, err
	}
	if _, err := s.stdin.Write(append(payload, '\n')); err != nil {
		return metaExternalSupervisorResponse{}, err
	}
	if !s.scanner.Scan() {
		if err := s.scanner.Err(); err != nil {
			return metaExternalSupervisorResponse{}, err
		}
		return metaExternalSupervisorResponse{}, errors.New("external Meta supervisor closed its protocol")
	}
	var response metaExternalSupervisorResponse
	if err := json.Unmarshal(s.scanner.Bytes(), &response); err != nil {
		return metaExternalSupervisorResponse{}, err
	}
	if response.Error != "" {
		return response, errors.New(response.Error)
	}
	return response, nil
}

func (s *externalMetaSupervisor) start(t *testing.T, name string, args []string) *metaRestartProcess {
	t.Helper()
	response, err := s.call(metaExternalSupervisorRequest{Op: "start", Name: name, Args: args})
	if err != nil {
		t.Fatalf("external supervisor start %s: %v", name, err)
	}
	return externalMetaProcessShadow(t, s.root, name, response)
}

func (s *externalMetaSupervisor) restart(t *testing.T, name string, args []string) *metaRestartProcess {
	t.Helper()
	response, err := s.call(metaExternalSupervisorRequest{Op: "restart", Name: name, Args: args})
	if err != nil {
		t.Fatalf("external supervisor restart %s: %v", name, err)
	}
	return externalMetaProcessShadow(t, s.root, name, response)
}

func (s *externalMetaSupervisor) kill(t *testing.T, process *metaRestartProcess) {
	t.Helper()
	if process == nil {
		t.Fatal("external supervisor kill requires an owned process")
	}
	if _, err := s.call(metaExternalSupervisorRequest{Op: "kill", Name: process.name}); err != nil {
		t.Fatalf("external supervisor kill %s: %v", process.name, err)
	}
	process.mu.Lock()
	process.exited, process.exitErr = true, errors.New("signal: killed")
	process.mu.Unlock()
}

func (s *externalMetaSupervisor) shutdown(t *testing.T) {
	t.Helper()
	if s == nil {
		return
	}
	_, _ = s.call(metaExternalSupervisorRequest{Op: "shutdown"})
	_ = s.stdin.Close()
	done := make(chan error, 1)
	go func() { done <- s.cmd.Wait() }()
	select {
	case err := <-done:
		_ = s.stdout.Close()
		if err != nil {
			var exitErr *exec.ExitError
			if !errors.As(err, &exitErr) || exitErr.ExitCode() != 0 {
				t.Errorf("external Meta supervisor exit: %v", err)
			}
		}
	case <-time.After(15 * time.Second):
		_ = s.cmd.Process.Kill()
		<-done
		_ = s.stdout.Close()
		t.Error("external Meta supervisor did not exit")
	}
}

func externalMetaProcessShadow(t *testing.T, root, name string, response metaExternalSupervisorResponse) *metaRestartProcess {
	t.Helper()
	if response.PID <= 0 || response.StartTime == "" {
		t.Fatalf("external supervisor start %s returned incomplete ownership", name)
	}
	return &metaRestartProcess{
		name: name, root: root,
		cmd:       &exec.Cmd{Process: &os.Process{Pid: response.PID}},
		log:       nil,
		done:      make(chan struct{}),
		startTime: response.StartTime,
	}
}
