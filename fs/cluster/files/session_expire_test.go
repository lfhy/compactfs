package files

import (
	"context"
	"errors"
	"syscall"
	"testing"
	"time"
)

func TestExpireSessionRechecksIdleSampleAfterTicket(t *testing.T) {
	f := newReadLifecycleFile()
	s, shared := newReadLifecycleServer(f, &readLifecycleFS{}, true)
	s.cfg.SessionTTL = time.Minute
	old := time.Now().Add(-2 * time.Minute)

	s.mu.Lock()
	v := s.sessions["session"]
	v.touched = old
	ticket := v.closeMu
	s.sessions["session"] = v
	s.mu.Unlock()

	// Hold the same close ticket used by explicit session.close. The reaper
	// must not close a session that was refreshed while it waited.
	ticket.Lock()
	done := make(chan error, 1)
	go func() { done <- s.expireSession(context.Background(), "session", old) }()

	refreshed := old.Add(time.Minute)
	s.mu.Lock()
	v = s.sessions["session"]
	v.touched = refreshed
	s.sessions["session"] = v
	s.mu.Unlock()
	ticket.Unlock()

	if err := <-done; err != nil {
		t.Fatalf("expire refreshed session: %v", err)
	}
	s.mu.Lock()
	_, sessionPresent := s.sessions["session"]
	handlePresent := s.handles["handle"].file == shared
	s.mu.Unlock()
	if !sessionPresent || !handlePresent || shared.refs != 1 || f.local.Load() != 0 {
		t.Fatalf("refreshed session was consumed: session=%t handle=%t refs=%d closes=%d", sessionPresent, handlePresent, shared.refs, f.local.Load())
	}
}

func TestExpireSessionFailureRetainsOwnersAndRetrySucceeds(t *testing.T) {
	f := newReadLifecycleFile()
	f.fail.Store(true)
	s, shared := newReadLifecycleServer(f, &readLifecycleFS{}, true)
	s.cfg.SessionTTL = time.Minute
	old := time.Now().Add(-2 * time.Minute)
	s.mu.Lock()
	v := s.sessions["session"]
	v.touched = old
	s.sessions["session"] = v
	s.mu.Unlock()

	if err := s.expireSession(context.Background(), "session", old); !errors.Is(err, syscall.EIO) {
		t.Fatalf("expire failure = %v", err)
	}
	s.mu.Lock()
	v, sessionPresent := s.sessions["session"]
	handlePresent := s.handles["handle"].file == shared
	s.mu.Unlock()
	if !sessionPresent || !v.closing || !handlePresent || shared.refs != 1 || f.local.Load() != 1 {
		t.Fatalf("failed expiry lost owner: session=%t closing=%t handle=%t refs=%d closes=%d", sessionPresent, v.closing, handlePresent, shared.refs, f.local.Load())
	}

	f.fail.Store(false)
	if err := s.expireSession(context.Background(), "session", old); err != nil {
		t.Fatalf("expire retry: %v", err)
	}
	s.mu.Lock()
	_, sessionPresent = s.sessions["session"]
	_, handlePresent = s.handles["handle"]
	_, filePresent := s.files[readLifecycleInode]
	s.mu.Unlock()
	if sessionPresent || handlePresent || filePresent || shared.refs != 0 || f.local.Load() != 2 {
		t.Fatalf("expiry retry retained owner: session=%t handle=%t file=%t refs=%d closes=%d", sessionPresent, handlePresent, filePresent, shared.refs, f.local.Load())
	}
}
