package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/cluster"
	clusterfs "github.com/lfhy/compactfs/fs/cluster/files"
)

// This regression needs a product binary because the supervisor owns/restarts
// real server subprocesses. It never adopts or fences resources outside t.TempDir.
func TestMetaSupervisorRealFenceReplacementAndClientReconnect(t *testing.T) {
	binary := os.Getenv("CPFS_SUPERVISOR_BINARY")
	if binary == "" {
		t.Skip("set CPFS_SUPERVISOR_BINARY to a freshly built compactfs binary")
	}
	binary, err := filepath.Abs(binary)
	if err != nil {
		t.Fatal(err)
	}
	digest, err := supervisorProductBinaryDigest(binary, strings.TrimSpace(os.Getenv("CPFS_SUPERVISOR_BINARY_SHA256")))
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("supervisor product binary path=%s sha256=%s", binary, digest)
	root := t.TempDir()
	t.Cleanup(func() {
		if t.Failed() {
			for _, name := range []string{"primary.log", "supervisor.log", "supervisor-restarted.log", "replacement/service.log"} {
				body, _ := os.ReadFile(filepath.Join(root, name))
				t.Logf("%s:\n%s", name, body)
			}
		}
	})
	addresses := [2]string{backupFreeAddress(t), backupFreeAddress(t)}
	urls := [2]string{"http://" + addresses[0], "http://" + addresses[1]}
	route := filepath.Join(root, "route")
	if err := os.WriteFile(route, []byte(urls[0]), 0600); err != nil {
		t.Fatal(err)
	}
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := os.ReadFile(route)
		if err != nil {
			http.Error(w, err.Error(), 503)
			return
		}
		target, err := url.Parse(strings.TrimSpace(string(body)))
		if err != nil {
			http.Error(w, err.Error(), 503)
			return
		}
		httputil.NewSingleHostReverseProxy(target).ServeHTTP(w, r)
	}))
	t.Cleanup(proxy.Close)
	var unreachable atomic.Bool
	primaryURL, _ := url.Parse(urls[0])
	primaryProxy := httputil.NewSingleHostReverseProxy(primaryURL)
	primaryProbe := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/healthz" && unreachable.Load() {
			http.Error(w, "simulated health network isolation", 503)
			return
		}
		primaryProxy.ServeHTTP(w, r)
	}))
	t.Cleanup(primaryProbe.Close)
	credentials := filepath.Join(root, "credentials")
	initialize := &Command{}
	if err := initialize.Init("init", "--directory", credentials, "--compute-nodes", "0", "--meta-server", proxy.URL, "--standby-server", urls[1]); err != nil {
		t.Fatal(err)
	}
	if err := initialize.Run(); err != nil {
		t.Fatal(err)
	}
	materializePairedTestConfigs(t, credentials, urls[0], urls[1])
	load := func(name string) cluster.Config {
		t.Helper()
		cfg, err := cluster.LoadConfig(filepath.Join(credentials, name+".json"))
		if err != nil {
			t.Fatal(err)
		}
		return cfg
	}
	standby := load("meta-b")
	standby.PeerServer = primaryProbe.URL
	if err := writeAuthHAJSON(filepath.Join(credentials, "meta-b.json"), standby); err != nil {
		t.Fatal(err)
	}
	toml := filepath.Join(root, "empty.toml")
	if err := os.WriteFile(toml, nil, 0600); err != nil {
		t.Fatal(err)
	}
	metaArgs := func(i int) []string {
		return []string{"--cluster-config", filepath.Join(credentials, fmt.Sprintf("meta-%c.json", 'a'+i)), "-c", toml, "--metadata", filepath.Join(root, fmt.Sprintf("meta-%d.db", i)), "--listen", addresses[i], "--chunk-size", "65536", "--codec", "raw", "--external-auth=false", "--cache", "", "--writeback=false", "--metadata-backup=false", "--worker-mode", "local"}
	}
	spawn := func(name string, args []string) *exec.Cmd {
		t.Helper()
		log, err := os.Create(filepath.Join(root, name+".log"))
		if err != nil {
			t.Fatal(err)
		}
		command := exec.Command(binary, args...)
		command.Stdout, command.Stderr = log, log
		if err := command.Start(); err != nil {
			log.Close()
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() { done <- command.Wait(); _ = log.Close() }()
		t.Cleanup(func() {
			select {
			case <-done:
				return
			default:
			}
			_ = command.Process.Signal(os.Interrupt)
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				_ = command.Process.Kill()
				<-done
			}
		})
		return command
	}
	primary := spawn("primary", append([]string{"server", "meta"}, metaArgs(0)...))
	fence := filepath.Join(root, "fence-owned-primary")
	marker := filepath.Join(root, "fenced")
	if err := os.WriteFile(fence, []byte("#!/bin/sh\ncurrent=\"$(tr '\\000' ' ' < \"/proc/$1/cmdline\")\" || exit 1\ncase \"$current\" in *\"$5\"*) ;; *) exit 1 ;; esac\nkill -KILL \"$1\" || exit 1\nprintf '%s' \"$2\" > \"$3\"\nprintf fenced > \"$4\"\n"), 0700); err != nil {
		t.Fatal(err)
	}
	replacement := filepath.Join(root, "replacement")
	provision := filepath.Join(root, "provision-owned-standby")
	release := filepath.Join(root, "release")
	provisionStarted := filepath.Join(root, "provision-started")
	pidPath := filepath.Join(root, "replacement.pid")
	// Detach inherited output streams before returning; the provisioner is a
	// real executable argv, while this isolated fixture uses a shell script.
	program := "#!/bin/sh\nprintf started > \"$3\"\nwhile [ ! -f \"$4\" ]; do sleep 0.05; done\n\"$1\" server meta -c \"$5\" --cluster-config \"$2/meta.json\" --metadata \"$2/namespace.db\" --cluster-index \"$2/placement.db\" --authority-directory \"$2/authority\" --listen \"$6\" --chunk-size 65536 --codec raw --external-auth=false --cache '' --writeback=false --metadata-backup=false --worker-mode local > \"$2/service.log\" 2>&1 < /dev/null &\nprintf '%s' \"$!\" > \"$7\"\n"
	if err := os.WriteFile(provision, []byte(program), 0700); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		body, err := os.ReadFile(pidPath)
		if err != nil {
			return
		}
		pid, err := strconv.Atoi(string(body))
		if err != nil || pid <= 0 {
			return
		}
		commandLine, err := os.ReadFile(filepath.Join("/proc", strconv.Itoa(pid), "cmdline"))
		if err != nil || !bytes.Contains(commandLine, []byte(replacement)) {
			return
		}
		process, err := os.FindProcess(pid)
		if err == nil {
			_ = process.Kill()
		}
	})
	fenceJSON, _ := json.Marshal([]string{fence, strconv.Itoa(primary.Process.Pid), urls[1], route, marker, filepath.Join(credentials, "meta-a.json")})
	provisionJSON, _ := json.Marshal([]string{provision, binary, replacement, provisionStarted, release, toml, addresses[0], pidPath})
	args := []string{"server", "supervise", "--fence-command", string(fenceJSON), "--provision-command", string(provisionJSON), "--replacement-config", filepath.Join(credentials, "meta-a.json"), "--replacement-directory", replacement, "--peer", urls[0], "--promoted-server", urls[1], "--failure-timeout", "2s", "--probe-interval", "50ms", "--operation-timeout", "20s", "--"}
	supervisorArgs := append(args, metaArgs(1)...)
	supervisor := spawn("supervisor", supervisorArgs)
	for i := 1; i <= 3; i++ {
		cfg := load(fmt.Sprintf("data-%d", i))
		command := &Command{directory: filepath.Join(root, fmt.Sprintf("data-%d", i)), listen: backupFreeAddress(t), heartbeat: 25 * time.Millisecond, capabilities: "storage"}
		startBackupService(t, func(ctx context.Context) error { return command.runData(ctx, cfg) })
	}
	backupWaitReady(t, urls[0])
	clientIdentity := load("client")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	client, err := clusterfs.Dial(ctx, clusterfs.ClientConfig{Server: proxy.URL, ClusterID: clientIdentity.ClusterID, NodeID: clientIdentity.MetaNodeID, AccessKeyID: clientIdentity.AccessKeyID, SecretAccessKey: clientIdentity.SecretAccessKey})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	file, err := client.CreateData(ctx, 1, "survives", 0)
	if err != nil {
		t.Fatal(err)
	}
	want := bytes.Repeat([]byte("confirmed before automatic failover\n"), 1000)
	if n, err := file.WriteAt(ctx, want, 0); err != nil || n != len(want) {
		t.Fatalf("write %d: %v", n, err)
	}
	if err := file.Close(ctx); err != nil {
		t.Fatal(err)
	}
	// A supervisor crash also kills its owned follower, allowing a new process
	// to resume the same monitor DB without adopting or killing foreign PIDs.
	if err := supervisor.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for {
		response, err := http.Get(urls[1] + "/replicaz")
		if err != nil {
			break
		}
		response.Body.Close()
		if time.Now().After(deadline) {
			t.Fatal("supervisor crash left an orphan Meta child holding its DBs")
		}
		time.Sleep(10 * time.Millisecond)
	}
	spawn("supervisor-restarted", supervisorArgs)
	// The healthy old leader is still the authority after monitor restart.
	backupWaitReady(t, urls[0])
	unreachable.Store(true)
	waitFile := func(path string) {
		t.Helper()
		deadline := time.Now().Add(10 * time.Second)
		for time.Now().Before(deadline) {
			if _, err := os.Stat(path); err == nil {
				return
			}
			time.Sleep(25 * time.Millisecond)
		}
		for _, name := range []string{"primary.log", "supervisor.log"} {
			body, _ := os.ReadFile(filepath.Join(root, name))
			t.Logf("%s:\n%s", name, body)
		}
		t.Fatal("supervisor did not reach", filepath.Base(path))
	}
	waitFile(marker)
	waitFile(provisionStarted)
	resp, err := http.Get(urls[1] + "/healthz")
	if err == nil {
		resp.Body.Close()
		if resp.StatusCode == 200 {
			t.Fatal("promoted Meta served before replacement/gates were ready")
		}
	}
	if err := os.WriteFile(release, nil, 0600); err != nil {
		t.Fatal(err)
	}
	backupWaitReady(t, urls[1])
	entry, err := client.Lookup(ctx, 1, "survives")
	if err != nil {
		t.Fatal("existing client did not reauthenticate after failover", err)
	}
	opened, err := client.OpenData(ctx, entry.Inode)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = opened.Close(context.Background()) })
	got := make([]byte, len(want))
	if n, err := opened.ReadAt(ctx, got, 0); err != nil || n != len(got) || !bytes.Equal(got, want) {
		t.Fatalf("confirmed bytes lost: n=%d err=%v equal=%t", n, err, bytes.Equal(got, want))
	}
	tail := []byte("new authority accepts confirmed writes")
	if n, err := opened.WriteAt(ctx, tail, int64(len(want))); err != nil || n != len(tail) {
		t.Fatalf("post-failover write: %d %v", n, err)
	}
	if err := opened.Close(ctx); err != nil {
		t.Fatal(err)
	}
	config, err := cluster.LoadConfig(filepath.Join(credentials, "meta-b.json"))
	if err != nil {
		t.Fatal(err)
	}
	if config.AuthEpoch != 2 || config.AuthorityRole != "leader" {
		t.Fatal("durable promotion missing", config.AuthEpoch, config.AuthorityRole)
	}
	if _, err := os.Stat(filepath.Join(replacement, "promotion.json")); errors.Is(err, os.ErrNotExist) {
		t.Fatal("replacement ownership missing")
	}
}

// verifySupervisorProductBinary binds a long-lived supervisor/churn run to the
// exact executable it launched. The SHA is always logged; an operator running a
// long soak can set CPFS_SUPERVISOR_BINARY_SHA256 to make a rebuild or PATH
// drift fail before the first process starts.
func supervisorProductBinaryDigest(binary, want string) (string, error) {
	digest, err := metaRestartFileSHA256(binary)
	if err != nil {
		return "", err
	}
	if want != "" && !strings.EqualFold(want, digest) {
		return "", fmt.Errorf("supervisor product binary sha256=%s, required %s", digest, want)
	}
	return digest, nil
}
