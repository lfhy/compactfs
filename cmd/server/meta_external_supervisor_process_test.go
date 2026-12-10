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
	"reflect"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

const (
	metaExternalSupervisorHelperEnv = "CPFS_META_EXTERNAL_SUPERVISOR_HELPER"
	metaExternalSupervisorRootEnv   = "CPFS_META_EXTERNAL_SUPERVISOR_ROOT"
	metaExternalSupervisorTempEnv   = "CPFS_META_EXTERNAL_SUPERVISOR_TEMP"
	metaSystemdSupervisorEnv        = "CPFS_META_SYSTEMD_SUPERVISOR"
)

// TestMetaExternalSupervisorHelperProcess is a test helper process. The parent
// test owns its stdin/stdout JSON protocol, while this helper owns every Meta
// child process and its SIGKILL/SIGTERM lifecycle. With
// CPFS_META_SYSTEMD_SUPERVISOR=1 the children are real systemd transient units
// (systemd-run + systemctl), so the host service manager - not this helper -
// is their parent and reaper. It is still not Kubernetes/operator choreography.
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
	Unit      string `json:"unit,omitempty"`
	Error     string `json:"error,omitempty"`
}

type externalMetaChild struct {
	name string
	args []string
	cmd  *exec.Cmd
	log  *os.File
	done chan struct{}

	systemd bool
	unit    string

	// restartPolicy marks a transient unit whose service manager may restart it.
	// The fixture keeps hasExited false across that transient gap and only treats
	// an explicit stop as final exit; waiters still use unit properties and timeouts
	// to detect a manager that never restarts it.
	restartPolicy bool

	mu      sync.Mutex
	exited  bool
	exiterr error
	stopped bool
}

func (c *externalMetaChild) hasExited() bool {
	if c.systemd {
		c.mu.Lock()
		stopped, restartPolicy := c.stopped, c.restartPolicy
		c.mu.Unlock()
		if stopped {
			return true
		}
		if restartPolicy {
			return false
		}
		return c.unit == "" || !systemdUnitActive(c.unit)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.exited
}

func (c *externalMetaChild) exitError() error {
	if c.systemd {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.exiterr
}

// productCommandArgs adapts the fixture's subcommand arguments (for example
// "meta -c ...") to the product CLI's "server meta ..." form. Control-only
// callers already pass the full product argv and are left unchanged.
func productCommandArgs(args []string) []string {
	if len(args) == 0 || args[0] == "server" {
		return append([]string(nil), args...)
	}
	return append([]string{"server"}, args...)
}

func TestProductCommandArgsAddsServerPrefix(t *testing.T) {
	got := productCommandArgs([]string{"meta", "-c", "x.toml"})
	want := []string{"server", "meta", "-c", "x.toml"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("productCommandArgs(meta) = %v, want %v", got, want)
	}
	got = productCommandArgs([]string{"server", "meta", "--authority-control-only"})
	if !reflect.DeepEqual(got, []string{"server", "meta", "--authority-control-only"}) {
		t.Fatalf("productCommandArgs(server) changed argv: %v", got)
	}
}

func startExternalMetaChild(root, temp, name string, args []string) (*externalMetaChild, error) {
	if os.Getenv(metaSystemdSupervisorEnv) == "1" {
		return startExternalMetaChildSystemd(root, temp, name, args)
	}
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
	if c.systemd {
		return waitSystemdUnitInactive(c.unit, timeout)
	}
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
	if c.systemd {
		if c.unit == "" {
			return nil
		}
		action := []string{"stop", c.unit}
		if signal == syscall.SIGKILL {
			action = []string{"kill", "--signal=KILL", c.unit}
		}
		if output, err := runSystemctl(action...); err != nil && systemdUnitActive(c.unit) {
			return fmt.Errorf("systemctl %v for %s: %w: %s", action, c.unit, err, strings.TrimSpace(output))
		}
		if err := waitSystemdUnitInactive(c.unit, 15*time.Second); err != nil {
			return err
		}
		c.mu.Lock()
		c.stopped = true
		c.mu.Unlock()
		_, _ = runSystemctl("reset-failed", c.unit)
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

func systemdUnitName(name string) string {
	clean := strings.Map(func(r rune) rune {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9', r == '-', r == '_', r == '.', r == ':':
			return r
		default:
			return '-'
		}
	}, name)
	return fmt.Sprintf("cpfs-mw-%d-%s", os.Getpid(), clean)
}

func runSystemctl(args ...string) (string, error) {
	output, err := exec.Command("systemctl", args...).CombinedOutput()
	return string(output), err
}

func systemdUnitActive(unit string) bool {
	if unit == "" {
		return false
	}
	return exec.Command("systemctl", "is-active", "--quiet", unit).Run() == nil
}

func waitSystemdUnitInactive(unit string, timeout time.Duration) error {
	if unit == "" {
		return nil
	}
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if !systemdUnitActive(unit) {
			return nil
		}
		time.Sleep(20 * time.Millisecond)
	}
	return fmt.Errorf("systemd unit %s did not become inactive within %s", unit, timeout)
}

func startExternalMetaChildSystemd(root, temp, name string, args []string) (*externalMetaChild, error) {
	return startExternalMetaChildSystemdProperties(root, temp, name, args, nil)
}

// startExternalMetaChildSystemdProperties starts one transient systemd unit
// and appends optional --property values. Tests that exercise a service-manager
// restart policy pass Restart=on-failure without changing the default used by
// the existing ownership gates.
func startExternalMetaChildSystemdProperties(root, temp, name string, args []string, properties []string) (*externalMetaChild, error) {
	if name == "" || len(args) == 0 {
		return nil, errors.New("external supervisor start requires name and child arguments")
	}
	unit := systemdUnitName(name)
	_, _ = runSystemctl("stop", unit)
	_, _ = runSystemctl("reset-failed", unit)
	logPath := filepath.Join(root, name+".log")
	command := []string{
		"--quiet",
		"--unit=" + unit,
		"--collect",
		"--property=Type=exec",
		"--property=WorkingDirectory=" + root,
		"--property=StandardOutput=append:" + logPath,
		"--property=StandardError=append:" + logPath,
		"--property=TimeoutStopSec=10",
	}
	restartPolicy := false
	for _, property := range properties {
		command = append(command, "--property="+property)
		if strings.HasPrefix(property, "Restart=") && property != "Restart=no" {
			restartPolicy = true
		}
	}
	for _, value := range metaRestartEnvironment(os.Environ(), temp) {
		switch {
		case strings.HasPrefix(value, "PATH="),
			strings.HasPrefix(value, "HOME="),
			strings.HasPrefix(value, "TMPDIR="),
			strings.HasPrefix(value, "LANG="),
			strings.HasPrefix(value, "LC_ALL="),
			strings.HasPrefix(value, "TZ="),
			strings.HasPrefix(value, "GODEBUG="),
			strings.HasPrefix(value, "GOTRACEBACK="),
			strings.HasPrefix(value, "CPFS_"):
			command = append(command, "--setenv="+value)
		}
	}
	command = append(command, "--")
	command = append(command, args...)
	if output, err := exec.Command("systemd-run", command...).CombinedOutput(); err != nil {
		return nil, fmt.Errorf("systemd-run %s: %w: %s", name, err, strings.TrimSpace(string(output)))
	}
	child := &externalMetaChild{name: name, args: append([]string(nil), args...), systemd: true, unit: unit, restartPolicy: restartPolicy, done: make(chan struct{})}
	deadline := time.Now().Add(10 * time.Second)
	var pid int
	for time.Now().Before(deadline) {
		pidText, _ := runSystemctl("show", "-p", "MainPID", "--value", unit)
		if parsed, parseErr := strconv.Atoi(strings.TrimSpace(pidText)); parseErr == nil && parsed > 0 {
			pid = parsed
			break
		}
		if !systemdUnitActive(unit) {
			status, _ := runSystemctl("status", "--no-pager", unit)
			_ = child.stop(syscall.SIGKILL)
			return nil, fmt.Errorf("systemd unit %s exited during startup: %s", unit, strings.TrimSpace(status))
		}
		time.Sleep(20 * time.Millisecond)
	}
	if pid <= 0 {
		status, _ := runSystemctl("status", "--no-pager", unit)
		_ = child.stop(syscall.SIGKILL)
		return nil, fmt.Errorf("systemd unit %s did not report a MainPID: %s", unit, strings.TrimSpace(status))
	}
	if ppid, err := metaRestartProcParentPID(pid); err != nil || ppid != 1 {
		_ = child.stop(syscall.SIGKILL)
		return nil, fmt.Errorf("systemd unit %s main pid %d is not reparented to init: ppid=%d err=%v", unit, pid, ppid, err)
	}
	invocation, _ := runSystemctl("show", "-p", "InvocationID", "--value", unit)
	if err := appendSystemdUnitEvidence(root, unit, pid, 1, strings.TrimSpace(invocation)); err != nil {
		_ = child.stop(syscall.SIGKILL)
		return nil, err
	}
	child.cmd = &exec.Cmd{Process: &os.Process{Pid: pid}}
	return child, nil
}

func appendSystemdUnitEvidence(root, unit string, pid, ppid int, invocation string) error {
	path := filepath.Join(root, "systemd-units.log")
	file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return err
	}
	defer file.Close()
	_, err = fmt.Fprintf(file, "%s unit=%s main_pid=%d ppid=%d invocation=%s\n", time.Now().UTC().Format(time.RFC3339Nano), unit, pid, ppid, invocation)
	return err
}

func metaRestartProcParentPID(pid int) (int, error) {
	body, err := os.ReadFile(filepath.Join("/proc", strconv.Itoa(pid), "stat"))
	if err != nil {
		return 0, err
	}
	end := strings.LastIndexByte(string(body), ')')
	if end < 0 || end+2 >= len(body) {
		return 0, errors.New("malformed /proc stat")
	}
	fields := strings.Fields(string(body[end+2:]))
	if len(fields) < 2 {
		return 0, errors.New("short /proc stat")
	}
	return strconv.Atoi(fields[1])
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
		return metaExternalSupervisorResponse{PID: child.cmd.Process.Pid, StartTime: startTime, Unit: child.unit}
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
