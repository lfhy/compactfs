package pprofserver

import (
	"io"
	"net/http"
	"testing"
	"time"
)

func TestNormalizeListenRejectsNonLoopbackAndHostnames(t *testing.T) {
	for _, raw := range []string{"0.0.0.0:1234", "localhost:1234", "example.com:1234", "127.0.0.1"} {
		if _, err := NormalizeListen(raw); err == nil {
			t.Fatalf("NormalizeListen(%q) accepted", raw)
		}
	}
	for _, raw := range []string{"127.0.0.1:0", "127.9.8.7:1234", "[::1]:1234"} {
		if _, err := NormalizeListen(raw); err != nil {
			t.Fatalf("NormalizeListen(%q): %v", raw, err)
		}
	}
}

func TestListenServesExplicitProfilesAndCloses(t *testing.T) {
	server, err := Listen("127.0.0.1:0", Options{Block: true, Mutex: true})
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	base := "http://" + server.Addr().String()
	for _, path := range []string{"/debug/pprof/", "/debug/pprof/goroutine", "/debug/pprof/block"} {
		response, err := http.Get(base + path)
		if err != nil {
			t.Fatalf("GET %s: %v", path, err)
		}
		_ = response.Body.Close()
		if response.StatusCode != http.StatusOK {
			t.Fatalf("GET %s status=%d", path, response.StatusCode)
		}
	}
	if err := server.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if err := server.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	client := &http.Client{Timeout: 250 * time.Millisecond}
	if response, err := client.Get(base + "/debug/pprof/"); err == nil {
		_ = response.Body.Close()
		t.Fatal("profile listener still accepted a request after Close")
	}
}

func TestCloseWaitsForAdmittedProfileHandler(t *testing.T) {
	server, err := Listen("127.0.0.1:0", Options{})
	if err != nil {
		t.Fatalf("Listen: %v", err)
	}
	requestDone := make(chan error, 1)
	go func() {
		response, err := http.Get("http://" + server.Addr().String() + "/debug/pprof/profile?seconds=1")
		if err == nil {
			_, _ = io.Copy(io.Discard, response.Body)
			err = response.Body.Close()
		}
		requestDone <- err
	}()
	deadline := time.Now().Add(2 * time.Second)
	for server.active.Load() == 0 {
		if time.Now().After(deadline) {
			_ = server.Close()
			t.Fatal("CPU profile request was not admitted")
		}
		time.Sleep(10 * time.Millisecond)
	}
	started := time.Now()
	if err := server.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if elapsed := time.Since(started); elapsed < 500*time.Millisecond {
		t.Fatalf("Close returned after %s without joining the admitted CPU profile", elapsed)
	}
	if err := <-requestDone; err != nil {
		t.Fatalf("profile request: %v", err)
	}
	if active := server.active.Load(); active != 0 {
		t.Fatalf("active handlers after Close: %d", active)
	}
}
