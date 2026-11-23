package files

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
)

func TestPendingPlanCannotSurviveFailedSessionClose(t *testing.T) {
	for _, method := range []string{"read.plan", "write.plan"} {
		t.Run(method, func(t *testing.T) {
			fixture := newIntegrationFixture(t, t.TempDir(), false, 64<<10)
			writer := fixture.dial("writer", nil)
			peer := fixture.dial("writer", nil)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			file, err := writer.CreateData(ctx, 1, "closing", 0)
			if err != nil {
				t.Fatal(err)
			}
			other, err := peer.CreateData(ctx, 1, "other", 0)
			if err != nil {
				t.Fatal(err)
			}
			fixture.server.mu.Lock()
			shared := fixture.server.files[file.Inode()]
			wrapped := &failingCloseFile{DataFile: shared.file}
			wrapped.fail.Store(true)
			shared.file = wrapped
			fixture.server.cfg.MaxPlans = 1
			fixture.server.mu.Unlock()
			t.Cleanup(func() { wrapped.fail.Store(false) })

			entered, release := make(chan struct{}), make(chan struct{})
			var enteredOnce, releaseOnce sync.Once
			unblock := func() { releaseOnce.Do(func() { close(release) }) }
			defer unblock()
			authority := fixture.server.cfg.Authority
			fixture.server.cfg.Issue = func(ctx context.Context, principal string, grant cluster.Grant) (cluster.Credentials, error) {
				enteredOnce.Do(func() { close(entered) })
				select {
				case <-release:
					return authority.Issue(principal, grant)
				case <-ctx.Done():
					return cluster.Credentials{}, ctx.Err()
				}
			}
			done := make(chan error, 1)
			q := request{Size: 1, Hash: chunk.Hash([]byte("x"))}
			go func() {
				_, err := file.(*File).call(ctx, method, q)
				done <- err
			}()
			select {
			case <-entered:
			case <-ctx.Done():
				t.Fatal("plan did not enter signing")
			}
			if _, err := writer.call(ctx, "session.close", request{}); err == nil {
				t.Fatal("injected CloseLocal failure was not reported")
			}
			fixture.server.mu.Lock()
			_, sessionRetained := fixture.server.sessions[writer.session]
			_, handleRetained := fixture.server.handles[file.(*File).id]
			fixture.server.mu.Unlock()
			if !sessionRetained || !handleRetained {
				t.Fatal("failed close discarded session or handle")
			}
			if _, err := other.(*File).call(ctx, "write.plan", q); !errors.Is(err, syscall.EAGAIN) {
				t.Fatalf("still-blocked signer lost its capacity reservation: %v", err)
			}
			unblock()
			select {
			case err := <-done:
				if !errors.Is(err, syscall.EBADF) {
					t.Fatalf("pre-close plan was not revoked: %v", err)
				}
			case <-ctx.Done():
				t.Fatal("plan did not finish after signing resumed")
			}
			fixture.server.mu.Lock()
			plans := len(fixture.server.plans)
			fixture.server.mu.Unlock()
			if pending := fixture.server.pendingPlans.Load(); pending != 0 || plans != 0 {
				t.Fatalf("revoked plan leaked pending=%d plans=%d", pending, plans)
			}
		})
	}
}

func TestWaitingHandleOperationCannotSurviveSessionClose(t *testing.T) {
	for _, method := range []string{"read.plan", "file.truncate", "file.close_local", "file.close", "file.release"} {
		for _, failClose := range []bool{false, true} {
			name := method + "/success"
			if failClose {
				name = method + "/failure"
			}
			t.Run(name, func(t *testing.T) {
				fixture := newIntegrationFixture(t, t.TempDir(), false, 64<<10)
				writer := fixture.dial("writer", nil)
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				file, err := writer.CreateData(ctx, 1, "waiting", 0)
				if err != nil {
					t.Fatal(err)
				}
				fixture.server.mu.Lock()
				shared := fixture.server.files[file.Inode()]
				wrapped := &failingCloseFile{DataFile: shared.file}
				wrapped.fail.Store(failClose)
				shared.file = wrapped
				initialTouch := fixture.server.sessions[writer.session].touched
				fixture.server.mu.Unlock()
				t.Cleanup(func() { wrapped.fail.Store(false) })

				shared.mu.Lock()
				var once sync.Once
				unlock := func() { once.Do(shared.mu.Unlock) }
				defer unlock()
				done := make(chan error, 1)
				go func() {
					_, err := file.(*File).call(ctx, method, request{Size: 1})
					done <- err
				}()
				// A touch while f.mu is held proves the waiter has captured its
				// initial session epoch before close takes the state mutex.
				for {
					fixture.server.mu.Lock()
					touched := fixture.server.sessions[writer.session].touched
					fixture.server.mu.Unlock()
					if touched.After(initialTouch) {
						break
					}
					select {
					case <-ctx.Done():
						t.Fatal("waiter did not reach initial admission")
					case <-time.After(time.Millisecond):
					}
				}
				closed := make(chan error, 1)
				go func() {
					closed <- fixture.server.closeSession(ctx, writer.session)
				}()
				// Wait until close has revoked the session before releasing
				// the shared file. The waiter must revalidate its admission
				// and observe EBADF instead of completing with a stale epoch.
				for {
					fixture.server.mu.Lock()
					closing := fixture.server.sessions[writer.session].closing
					fixture.server.mu.Unlock()
					if closing {
						break
					}
					select {
					case <-ctx.Done():
						t.Fatal("close did not revoke session")
					case <-time.After(time.Millisecond):
					}
				}
				unlock()
				select {
				case err := <-closed:
					if failClose != errors.Is(err, errCloseInjected) {
						t.Fatalf("close error = %v, injected failure=%t", err, failClose)
					}
				case <-ctx.Done():
					t.Fatal("close did not finish")
				}
				select {
				case err := <-done:
					if !errors.Is(err, syscall.EBADF) {
						t.Fatalf("pre-close waiter was not revoked: %v", err)
					}
				case <-ctx.Done():
					t.Fatal("waiter did not finish")
				}
				fixture.server.mu.Lock()
				_, sessionPresent := fixture.server.sessions[writer.session]
				_, handlePresent := fixture.server.handles[file.(*File).id]
				plans := len(fixture.server.plans)
				fixture.server.mu.Unlock()
				if sessionPresent != failClose || handlePresent != failClose || plans != 0 || fixture.server.pendingPlans.Load() != 0 {
					t.Fatalf("after close: session=%t handle=%t plans=%d pending=%d", sessionPresent, handlePresent, plans, fixture.server.pendingPlans.Load())
				}
			})
		}
	}
}

func TestPlanPublicationRejectsExpiredCredentials(t *testing.T) {
	fixture := newIntegrationFixture(t, t.TempDir(), false, 64<<10)
	writer := fixture.dial("writer", nil)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	file, err := writer.CreateData(ctx, 1, "expired", 0)
	if err != nil {
		t.Fatal(err)
	}
	fixture.server.cfg.PlanTTL = 250 * time.Millisecond
	authority := fixture.server.cfg.Authority
	issued := make(chan time.Time, 1)
	release := make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	fixture.server.cfg.Issue = func(ctx context.Context, principal string, grant cluster.Grant) (cluster.Credentials, error) {
		credentials, err := authority.Issue(principal, grant)
		if err != nil {
			return credentials, err
		}
		issued <- credentials.Expiration
		select {
		case <-release:
			return credentials, nil
		case <-ctx.Done():
			return cluster.Credentials{}, ctx.Err()
		}
	}
	done := make(chan error, 1)
	go func() {
		_, err := file.(*File).call(ctx, "read.plan", request{Size: 1})
		done <- err
	}()
	var expiry time.Time
	select {
	case expiry = <-issued:
	case <-ctx.Done():
		t.Fatal("signer did not return credentials")
	}
	timer := time.NewTimer(time.Until(expiry) + 10*time.Millisecond)
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-ctx.Done():
		t.Fatal("waiting for ticket expiry timed out")
	}
	unblock()
	select {
	case err := <-done:
		if !errors.Is(err, syscall.ESTALE) {
			t.Fatalf("expired plan publication: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("expired plan did not finish")
	}
	fixture.server.mu.Lock()
	plans := len(fixture.server.plans)
	fixture.server.mu.Unlock()
	if plans != 0 || fixture.server.pendingPlans.Load() != 0 {
		t.Fatalf("expired plan retained plans=%d pending=%d", plans, fixture.server.pendingPlans.Load())
	}
}

func TestPlanExpiresWithShortenedCredential(t *testing.T) {
	fixture := newIntegrationFixture(t, t.TempDir(), false, 64<<10)
	writer := fixture.dial("writer", nil)
	ctx := context.Background()
	file, err := writer.CreateData(ctx, 1, "short-ticket", 0)
	if err != nil {
		t.Fatal(err)
	}
	authority := fixture.server.cfg.Authority
	fixture.server.cfg.Issue = func(_ context.Context, principal string, grant cluster.Grant) (cluster.Credentials, error) {
		grant.Expires = time.Now().Add(3 * time.Second)
		return authority.Issue(principal, grant)
	}
	r, err := file.(*File).call(ctx, "read.plan", request{Size: 1})
	if err != nil || r.Plan == nil {
		t.Fatalf("short-ticket plan: plan=%v error=%v", r.Plan != nil, err)
	}
	if !r.Plan.Expires.Equal(r.Plan.Credentials.Expiration) {
		t.Fatal("plan outlived its shortened credential")
	}
}

func TestPlanRejectsCredentialOutlivingGrant(t *testing.T) {
	fixture := newIntegrationFixture(t, t.TempDir(), false, 64<<10)
	writer := fixture.dial("writer", nil)
	ctx := context.Background()
	file, err := writer.CreateData(ctx, 1, "long-ticket", 0)
	if err != nil {
		t.Fatal(err)
	}
	authority := fixture.server.cfg.Authority
	fixture.server.cfg.Issue = func(_ context.Context, principal string, grant cluster.Grant) (cluster.Credentials, error) {
		credentials, err := authority.Issue(principal, grant)
		credentials.Expiration = grant.Expires.Add(time.Second)
		return credentials, err
	}
	if _, err := file.(*File).call(ctx, "read.plan", request{Size: 1}); !errors.Is(err, syscall.ESTALE) {
		t.Fatalf("outliving ticket was accepted: %v", err)
	}
	fixture.server.mu.Lock()
	plans := len(fixture.server.plans)
	fixture.server.mu.Unlock()
	if plans != 0 || fixture.server.pendingPlans.Load() != 0 {
		t.Fatalf("invalid ticket retained plans=%d pending=%d", plans, fixture.server.pendingPlans.Load())
	}
}

func TestPlanReleasesCapacityAfterIssuerFailureOrCancellation(t *testing.T) {
	for _, canceled := range []bool{false, true} {
		name := "issuer-failure"
		if canceled {
			name = "issuer-cancellation"
		}
		t.Run(name, func(t *testing.T) {
			fixture := newIntegrationFixture(t, t.TempDir(), false, 64<<10)
			writer := fixture.dial("writer", nil)
			file, err := writer.CreateData(context.Background(), 1, "issue-failure", 0)
			if err != nil {
				t.Fatal(err)
			}
			fixture.server.cfg.MaxPlans = 1
			entered := make(chan struct{})
			fixture.server.cfg.Issue = func(ctx context.Context, _ string, _ cluster.Grant) (cluster.Credentials, error) {
				close(entered)
				if canceled {
					<-ctx.Done()
					return cluster.Credentials{}, ctx.Err()
				}
				return cluster.Credentials{}, errors.New("injected issuer failure")
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			principal := cluster.Principal{ID: "writer", AccessKeyID: "writer"}
			q := request{Session: writer.session, Handle: file.(*File).id, Size: 1}
			done := make(chan struct {
				value any
				err   error
			}, 1)
			go func() {
				value, err := fixture.server.handlePlanOperation(ctx, principal, q, "read.plan")
				done <- struct {
					value any
					err   error
				}{value, err}
			}()
			select {
			case <-entered:
			case <-time.After(5 * time.Second):
				t.Fatal("issuer was not called")
			}
			if canceled {
				cancel()
			}
			select {
			case got := <-done:
				if got.err == nil {
					result, ok := got.value.(reply)
					if !ok || result.err() == nil {
						t.Fatalf("issuer failure returned success: %#v", got.value)
					}
				}
			case <-time.After(5 * time.Second):
				t.Fatal("failed issuer did not return")
			}
			fixture.server.mu.Lock()
			plans := len(fixture.server.plans)
			fixture.server.mu.Unlock()
			if plans != 0 || fixture.server.pendingPlans.Load() != 0 {
				t.Fatalf("issuer failure retained plans=%d pending=%d", plans, fixture.server.pendingPlans.Load())
			}
			fixture.server.cfg.Issue = nil
			if _, err := file.(*File).call(context.Background(), "read.plan", request{Size: 1}); err != nil {
				t.Fatalf("issuer failure did not release capacity: %v", err)
			}
		})
	}
}

func TestAuthorityGateStateLockWaitHonorsContext(t *testing.T) {
	s := &Server{cfg: ServerConfig{Gate: func(context.Context) error { return nil }}}
	principal := cluster.Principal{ID: "writer", Roles: []string{"client"}}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	s.mu.Lock()
	var once sync.Once
	unlock := func() { once.Do(s.mu.Unlock) }
	defer unlock()
	done := make(chan error, 1)
	go func() {
		_, err := s.handle(ctx, principal, "write.plan", json.RawMessage(`{"session":"waiting"}`))
		done <- err
	}()
	select {
	case err := <-done:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("gate precheck wait: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("gate precheck ignored cancellation while state mutex was held")
	}
}
