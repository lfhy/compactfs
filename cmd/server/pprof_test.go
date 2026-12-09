package server

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestPprofListenConfigDefaultsToDisabled(t *testing.T) {
	serviceConfigHome(t)
	empty := filepath.Join(t.TempDir(), "empty.toml")
	serviceConfigWrite(t, empty, "")
	for _, role := range []string{"meta", "data"} {
		t.Run(role, func(t *testing.T) {
			command := &Command{}
			if err := command.Init(role, "-c", empty, "--cluster-config", "unused.json"); err != nil {
				t.Fatal(err)
			}
			if command.pprofListen != "" {
				t.Fatalf("pprof-listen defaulted to %q", command.pprofListen)
			}
			if command.pprofBlock || command.pprofMutex {
				t.Fatalf("runtime profile sampling defaulted to block=%t mutex=%t", command.pprofBlock, command.pprofMutex)
			}
			diagnostics, err := command.startPprof(context.Background())
			if err != nil || diagnostics != nil {
				t.Fatalf("default configuration started diagnostics: server=%v err=%v", diagnostics, err)
			}

			command = &Command{}
			if err = command.Init(role, "-c", empty, "--cluster-config", "unused.json", "--pprof-listen", "127.0.0.1:0"); err != nil {
				t.Fatal(err)
			}
			if command.pprofListen != "127.0.0.1:0" {
				t.Fatalf("CLI pprof-listen=%q", command.pprofListen)
			}

			config := filepath.Join(t.TempDir(), "pprof.toml")
			serviceConfigWrite(t, config, "["+role+"]\npprof_listen = '[::1]:0'\n")
			command = &Command{}
			if err = command.Init(role, "-c", config, "--cluster-config", "unused.json"); err != nil {
				t.Fatal(err)
			}
			if command.pprofListen != "[::1]:0" {
				t.Fatalf("TOML pprof-listen=%q", command.pprofListen)
			}
		})
	}
	if err := (&Command{}).Init("compress", "-c", empty, "--cluster-config", "unused.json", "--pprof-listen", "127.0.0.1:0"); err == nil {
		t.Fatal("compress unexpectedly accepted pprof-listen")
	}
	if err := (&Command{}).Init("meta", "-c", empty, "--cluster-config", "unused.json", "--pprof-block"); err == nil || !strings.Contains(err.Error(), "pprof-listen") {
		t.Fatalf("pprof-block without listener error=%v", err)
	}
	if err := (&Command{}).Init("data", "-c", empty, "--cluster-config", "unused.json", "--pprof-mutex"); err == nil || !strings.Contains(err.Error(), "pprof-listen") {
		t.Fatalf("pprof-mutex without listener error=%v", err)
	}
}

func TestPprofListenRejectsNonLoopbackBeforeListen(t *testing.T) {
	serviceConfigHome(t)
	empty := filepath.Join(t.TempDir(), "empty.toml")
	serviceConfigWrite(t, empty, "")
	for _, address := range []string{"0.0.0.0:0", "[::]:0", "192.0.2.1:6060", "localhost:6060", "127.0.0.1"} {
		command := &Command{}
		err := command.Init("meta", "-c", empty, "--cluster-config", "unused.json", "--pprof-listen", address)
		if err == nil || !strings.Contains(err.Error(), "loopback") {
			t.Fatalf("pprof-listen %q error=%v", address, err)
		}
		called := false
		if diagnostics, startErr := startPprofDiagnostics(context.Background(), address, func(net.Addr) { called = true }); startErr == nil || diagnostics != nil || called {
			t.Fatalf("pprof-listen %q opened a listener: diagnostics=%v called=%t err=%v", address, diagnostics, called, startErr)
		}
	}
	if address, err := normalizePprofListen("127.42.0.9:6060"); err != nil || address != "127.42.0.9:6060" {
		t.Fatalf("127.0.0.0/8 address rejected: address=%q err=%v", address, err)
	}
}

func TestPprofDiagnosticsLoopbackHTTPRoutes(t *testing.T) {
	ready := make(chan string, 1)
	diagnostics, err := startPprofDiagnostics(context.Background(), "127.0.0.1:0", func(address net.Addr) {
		ready <- address.String()
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := diagnostics.Close(); err != nil {
			t.Errorf("close pprof diagnostics: %v", err)
		}
	})
	select {
	case callbackAddress := <-ready:
		if callbackAddress != diagnostics.Address() || strings.HasSuffix(callbackAddress, ":0") {
			t.Fatalf("callback address=%q server address=%q", callbackAddress, diagnostics.Address())
		}
	case <-time.After(3 * time.Second):
		t.Fatal("pprof listen callback was not invoked")
	}

	client := &http.Client{Timeout: 10 * time.Second}
	t.Cleanup(client.CloseIdleConnections)
	base := "http://" + diagnostics.Address()
	if status, body := pprofGet(t, client, base+"/debug/pprof/"); status != http.StatusOK || !bytes.Contains(body, []byte("heap?debug=1")) {
		t.Fatalf("pprof index status=%d body=%q", status, body)
	}
	if status, body := pprofGet(t, client, base+"/debug/pprof/cmdline"); status != http.StatusOK || len(body) == 0 {
		t.Fatalf("pprof cmdline status=%d body=%q", status, body)
	}
	if status, body := pprofGet(t, client, base+"/debug/pprof/heap?debug=1"); status != http.StatusOK || !bytes.Contains(body, []byte("heap profile")) {
		t.Fatalf("pprof heap status=%d body=%q", status, body)
	}
	if status, body := pprofGet(t, client, base+"/debug/pprof/profile?seconds=1"); status != http.StatusOK || len(body) == 0 {
		t.Fatalf("pprof CPU profile status=%d bytes=%d", status, len(body))
	}
	for _, name := range []string{"allocs", "goroutine", "block", "mutex", "threadcreate"} {
		status, body := pprofGet(t, client, base+"/debug/pprof/"+name+"?debug=1")
		if status != http.StatusOK || len(body) == 0 {
			t.Fatalf("pprof %s status=%d body=%q", name, status, body)
		}
	}
	if status, body := pprofGet(t, client, base+"/debug/pprof/symbol"); status != http.StatusOK || !bytes.Contains(body, []byte("num_symbols: 1")) {
		t.Fatalf("pprof symbol status=%d body=%q", status, body)
	}
	for _, path := range []string{"/healthz", "/debug/pprof", "/debug/pprof/heap/", "/debug/pprof/unknown"} {
		if status, _ := pprofGet(t, client, base+path); status != http.StatusNotFound {
			t.Fatalf("unrelated path %s status=%d", path, status)
		}
	}
}

func TestPprofDiagnosticsRuntimeSamplingIsOptInAndReleased(t *testing.T) {
	disabled, err := startPprofDiagnostics(context.Background(), "127.0.0.1:0", nil)
	if err != nil {
		t.Fatal(err)
	}
	if disabled.profiles.block || disabled.profiles.mutex {
		t.Fatalf("default diagnostics enabled runtime sampling: %+v", disabled.profiles)
	}
	if err := disabled.Close(); err != nil {
		t.Fatal(err)
	}

	enabled, err := startPprofDiagnosticsWithProfiles(context.Background(), "127.0.0.1:0", pprofRuntimeProfiles{block: true, mutex: true}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if !enabled.profiles.block || !enabled.profiles.mutex {
		t.Fatalf("explicit diagnostics did not enable runtime sampling: %+v", enabled.profiles)
	}
	client := &http.Client{Timeout: 10 * time.Second}
	t.Cleanup(client.CloseIdleConnections)
	base := "http://" + enabled.Address()
	for _, name := range []string{"block", "mutex"} {
		status, body := pprofGet(t, client, base+"/debug/pprof/"+name+"?debug=1")
		if status != http.StatusOK || len(body) == 0 {
			t.Fatalf("sampled %s profile status=%d body=%q", name, status, body)
		}
	}
	if err := enabled.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestPprofDiagnosticsContextCancelReleasesPort(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	diagnostics, err := startPprofDiagnostics(ctx, "127.0.0.1:0", nil)
	if err != nil {
		t.Fatal(err)
	}
	address := diagnostics.Address()
	cancel()
	select {
	case <-diagnostics.closed:
	case <-time.After(3 * time.Second):
		t.Fatal("pprof diagnostics did not stop after context cancellation")
	}
	if err := diagnostics.Close(); err != nil {
		t.Fatalf("close canceled diagnostics: %v", err)
	}
	listener, err := net.Listen("tcp", address)
	if err != nil {
		t.Fatalf("pprof port was not released: %v", err)
	}
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
}

func pprofGet(t *testing.T, client *http.Client, target string) (int, []byte) {
	t.Helper()
	response, err := client.Get(target)
	if err != nil {
		t.Fatalf("GET %s: %v", target, err)
	}
	defer response.Body.Close()
	body, err := io.ReadAll(io.LimitReader(response.Body, 4<<20))
	if err != nil {
		t.Fatalf("read %s: %v", target, err)
	}
	return response.StatusCode, body
}
