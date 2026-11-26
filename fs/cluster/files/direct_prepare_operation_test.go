package files

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/cluster"
	clusterdata "github.com/lfhy/compactfs/fs/cluster/data"
	clusterstore "github.com/lfhy/compactfs/fs/cluster/placement"
)

type prepareBlockingSigner struct {
	authority      *cluster.Authority
	armed          atomic.Bool
	failNext       atomic.Bool
	entered        chan []cluster.Grant
	release        chan struct{}
	once           sync.Once
	ignoreCtx      bool
	signBeforeWait bool
}

func (s *prepareBlockingSigner) resume() { s.once.Do(func() { close(s.release) }) }

func (s *prepareBlockingSigner) issue(ctx context.Context, principal string, grants []cluster.Grant) ([]cluster.Credentials, error) {
	var issued []cluster.Credentials
	if s.signBeforeWait {
		var err error
		issued, err = s.sign(principal, grants)
		if err != nil {
			return nil, err
		}
	}
	if s.armed.Load() && len(grants) != 0 && grants[0].Operation == string(clusterdata.Write) {
		copyOfGrants := append([]cluster.Grant(nil), grants...)
		select {
		case s.entered <- copyOfGrants:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
		if s.ignoreCtx {
			<-s.release
		} else {
			select {
			case <-s.release:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
	}
	if s.failNext.Swap(false) {
		return nil, errors.New("injected prepare signing failure")
	}
	if issued != nil {
		return issued, nil
	}
	return s.sign(principal, grants)
}

func (s *prepareBlockingSigner) sign(principal string, grants []cluster.Grant) ([]cluster.Credentials, error) {
	credentials := make([]cluster.Credentials, len(grants))
	for i, grant := range grants {
		var err error
		credentials[i], err = s.authority.Issue(principal, grant)
		if err != nil {
			return nil, err
		}
	}
	return credentials, nil
}

func newPrepareFixture(t *testing.T, ignoreCtx bool) (*directFixture, *prepareBlockingSigner) {
	return newPrepareFixtureStoreConfigured(t, ignoreCtx, nil)
}

func newPrepareFixtureStoreConfigured(t *testing.T, ignoreCtx bool, configureStore func(*clusterstore.Config)) (*directFixture, *prepareBlockingSigner) {
	t.Helper()
	signer := &prepareBlockingSigner{entered: make(chan []cluster.Grant, 16), release: make(chan struct{}), ignoreCtx: ignoreCtx}
	f := newDirectFixtureConfigs(t, false, func(cfg *ServerConfig) {
		signer.authority = cfg.Authority
		cfg.IssueBatch = signer.issue
	}, configureStore, "raw")
	// Unblock before the fixture's deferred server Close, even after Fatal.
	t.Cleanup(signer.resume)
	return f, signer
}

func prepareRequest(t *testing.T, plan directPlan, body []byte) request {
	t.Helper()
	d, err := clusterdata.NewDescriptor(chunk.Hash(body), int64(len(body)), "raw", body)
	if err != nil {
		t.Fatal(err)
	}
	ref := chunk.Ref{Hash: d.RawHash, RawSize: d.RawSize, StoredSize: d.EncodedSize, Codec: d.Codec}
	return request{Lease: plan.ID, Descriptor: &d, Reference: toWire(ref)}
}

func beginPrepare(t *testing.T, f *directFixture, name string, size int64) (*File, directPlan) {
	t.Helper()
	data, err := f.client.CreateData(t.Context(), 1, name, 0)
	if err != nil {
		t.Fatal(err)
	}
	remote := data.(*File)
	begin, err := remote.call(t.Context(), "direct.begin", request{Size: size})
	if err != nil || begin.Direct == nil {
		t.Fatalf("begin: plan=%v err=%v", begin.Direct != nil, err)
	}
	return remote, *begin.Direct
}

type prepareResult struct {
	reply reply
	err   error
}

func startPrepare(ctx context.Context, remote *File, q request) <-chan prepareResult {
	done := make(chan prepareResult, 1)
	go func() {
		r, err := remote.call(ctx, "direct.prepare", q)
		done <- prepareResult{r, err}
	}()
	return done
}

func waitPrepareEntered(t *testing.T, signer *prepareBlockingSigner) []cluster.Grant {
	t.Helper()
	select {
	case grants := <-signer.entered:
		return grants
	case <-time.After(3 * time.Second):
		t.Fatal("direct.prepare did not reach the blocking signer")
		return nil
	}
}

func waitPrepareResult(t *testing.T, done <-chan prepareResult) prepareResult {
	t.Helper()
	select {
	case result := <-done:
		return result
	case <-time.After(3 * time.Second):
		t.Fatal("direct.prepare did not finish")
		return prepareResult{}
	}
}

func waitPrepareDrained(t *testing.T, s *Server, l *writeLease) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		s.mu.Lock()
		pending, mutations := l.pendingObjects, s.mutationOps
		s.mu.Unlock()
		if pending == 0 && mutations == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("prepare did not drain pending=%d mutations=%d", pending, mutations)
		}
		time.Sleep(time.Millisecond)
	}
}

// The signer is reached after real Store.Prepare. Neither its Authority wait
// nor the placement wait may own the namespace state lock or shared file lock.
func TestDirectPrepareReleasesStateLock(t *testing.T) {
	f, signer := newPrepareFixture(t, false)
	body := []byte("prepare signs outside the namespace state lock")
	remote, plan := beginPrepare(t, f, "prepare-lock", int64(len(body)))
	other, err := f.peer.CreateData(t.Context(), 1, "prepare-other", 0)
	if err != nil {
		t.Fatal(err)
	}
	signer.armed.Store(true)
	done := startPrepare(t.Context(), remote, prepareRequest(t, plan, body))
	grants := waitPrepareEntered(t, signer)
	probeCtx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if _, err := f.peer.GetAttr(probeCtx, other.Inode()); err != nil {
		t.Fatalf("unrelated GetAttr blocked behind direct.prepare signing: %v", err)
	}
	f.server.mu.Lock()
	l := f.server.leases[plan.ID]
	if l.pendingObjects != 1 || len(l.objects) != 0 || f.server.mutationOps != 1 {
		t.Errorf("in-flight prepare accounting pending=%d objects=%d mutations=%d", l.pendingObjects, len(l.objects), f.server.mutationOps)
	}
	if !l.file.mu.TryLock() {
		t.Error("prepare retained the shared file lock during signing")
	} else {
		l.file.mu.Unlock()
	}
	f.server.mu.Unlock()
	if len(grants) != 3 {
		t.Fatalf("prepare signed %d replica grants", len(grants))
	}
	signer.resume()
	result := waitPrepareResult(t, done)
	if result.err != nil || result.reply.Object == nil || len(result.reply.Object.Grants) != 3 {
		t.Fatalf("prepare result: object=%+v err=%v", result.reply.Object, result.err)
	}
	waitPrepareDrained(t, f.server, l)
	object := *result.reply.Object
	receipts := putRenewedDirectObject(t, remote, object, body)
	published, err := remote.call(t.Context(), "direct.publish", request{Lease: plan.ID, ObjectID: object.ID, Receipts: receipts})
	if err != nil || published.Object == nil {
		t.Fatalf("publish after unlocked prepare: object=%+v err=%v", published.Object, err)
	}
	if _, err := remote.call(t.Context(), "direct.commit", request{Lease: plan.ID, Reference: published.Object.Ref}); err != nil {
		t.Fatalf("commit ref=%+v plan=%+v: %v", published.Object.Ref, plan, err)
	}
	peer, err := f.peer.OpenData(t.Context(), remote.Inode())
	if err != nil {
		t.Fatal(err)
	}
	got := make([]byte, len(body))
	if n, err := peer.ReadAt(t.Context(), got, 0); err != nil || n != len(got) || !bytes.Equal(got, body) {
		t.Fatalf("RF3 verification: n=%d err=%v equal=%v", n, err, bytes.Equal(got, body))
	}
}

func TestDirectPrepareRejectsLateLeaseAndHandleChanges(t *testing.T) {
	for _, change := range []string{"abort", "renew", "session-close", "file-close"} {
		t.Run(change, func(t *testing.T) {
			f, signer := newPrepareFixture(t, false)
			if change == "renew" {
				f.server.cfg.Leases = newTestWriterLeases()
			}
			body := []byte("reject this late prepared object")
			remote, plan := beginPrepare(t, f, "late-prepare", int64(len(body)))
			f.server.mu.Lock()
			l := f.server.leases[plan.ID]
			f.server.mu.Unlock()
			signer.armed.Store(true)
			done := startPrepare(t.Context(), remote, prepareRequest(t, plan, body))
			waitPrepareEntered(t, signer)
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			var err error
			want := syscall.ESTALE
			switch change {
			case "abort":
				_, err = remote.call(ctx, "direct.abort", request{Lease: plan.ID})
			case "renew":
				var renewed reply
				renewed, err = remote.call(ctx, "direct.renew", request{Lease: plan.ID, LeaseEpoch: plan.LeaseEpoch, LeaseFence: plan.LeaseFence})
				if err == nil && (renewed.Direct == nil || renewed.Direct.LeaseEpoch <= plan.LeaseEpoch) {
					t.Fatalf("renew did not advance token: %+v", renewed.Direct)
				}
			case "session-close":
				_, err = f.client.call(ctx, "session.close", request{})
				want = syscall.EBADF
			case "file-close":
				// File.call takes a read lock; public File.Close would serialize
				// on its local write lock before exercising the server path.
				_, err = remote.call(ctx, "file.close_local", request{})
				want = syscall.EBADF
			}
			if err != nil {
				t.Fatalf("%s blocked behind prepare: %v", change, err)
			}
			signer.resume()
			result := waitPrepareResult(t, done)
			if !errors.Is(result.err, want) || result.reply.Object != nil {
				t.Fatalf("late object escaped %s: object=%+v err=%v want=%v", change, result.reply.Object, result.err, want)
			}
			waitPrepareDrained(t, f.server, l)
			f.server.mu.Lock()
			defer f.server.mu.Unlock()
			if len(l.objects) != 0 {
				t.Fatalf("late prepare installed %d objects", len(l.objects))
			}
		})
	}
}

func TestDirectPreparePendingCapacityIncludesLookupAndReturnsOnFailure(t *testing.T) {
	for _, outcome := range []string{"success", "sign-error", "cancel"} {
		t.Run(outcome, func(t *testing.T) {
			f, signer := newPrepareFixture(t, false)
			canonicalBody := []byte("canonical lookup cannot steal a pending slot")
			canonical, err := f.peer.CreateData(t.Context(), 1, "canonical", 0)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := canonical.WriteAt(t.Context(), canonicalBody, 0); err != nil {
				t.Fatal(err)
			}
			body := []byte("last pending object slot")
			remote, plan := beginPrepare(t, f, "capacity-prepare", int64(len(body)))
			f.server.mu.Lock()
			l := f.server.leases[plan.ID]
			for i := 0; i < 4095; i++ {
				l.objects[fmt.Sprint("seed-", i)] = &preparedObject{}
			}
			f.server.mu.Unlock()
			signer.armed.Store(true)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			done := startPrepare(ctx, remote, prepareRequest(t, plan, body))
			waitPrepareEntered(t, signer)
			probeCtx, cancelProbe := context.WithTimeout(t.Context(), time.Second)
			defer cancelProbe()
			if _, err := remote.call(probeCtx, "direct.prepare", prepareRequest(t, plan, []byte("overflow"))); !errors.Is(err, syscall.EINVAL) {
				t.Fatalf("pending prepare did not consume its object slot: %v", err)
			}
			if _, err := remote.call(probeCtx, "direct.lookup", request{Lease: plan.ID, Contents: []contentProbe{{Hash: chunk.Hash(canonicalBody), RawSize: int64(len(canonicalBody))}}}); !errors.Is(err, syscall.ENOSPC) {
				t.Fatalf("lookup stole pending prepare capacity: %v", err)
			}
			if outcome == "sign-error" {
				signer.failNext.Store(true)
			}
			if outcome == "cancel" {
				cancel()
			} else {
				signer.resume()
			}
			result := waitPrepareResult(t, done)
			if outcome == "success" && (result.err != nil || result.reply.Object == nil) || outcome != "success" && (result.err == nil || result.reply.Object != nil) {
				t.Fatalf("%s result: object=%+v err=%v", outcome, result.reply.Object, result.err)
			}
			waitPrepareDrained(t, f.server, l)
			f.server.mu.Lock()
			want := 4095
			if outcome == "success" {
				want++
			}
			if len(l.objects) != want {
				t.Errorf("%s object count=%d want=%d", outcome, len(l.objects), want)
			}
			f.server.mu.Unlock()
			if outcome != "success" {
				signer.armed.Store(false)
				if r, err := remote.call(t.Context(), "direct.prepare", prepareRequest(t, plan, body)); err != nil || r.Object == nil {
					t.Fatalf("returned pending slot could not be reused: object=%+v err=%v", r.Object, err)
				}
			}
		})
	}
}

func TestDirectPrepareQuiesceDrainsAdmittedOperation(t *testing.T) {
	for _, outcome := range []string{"install", "sign-error"} {
		t.Run(outcome, func(t *testing.T) {
			f, signer := newPrepareFixture(t, false)
			body := []byte("quiesce drains admitted prepare owners")
			remote, plan := beginPrepare(t, f, "quiesce-prepare", int64(len(body)))
			f.server.mu.Lock()
			l := f.server.leases[plan.ID]
			f.server.mu.Unlock()
			signer.armed.Store(true)
			done := startPrepare(t.Context(), remote, prepareRequest(t, plan, body))
			waitPrepareEntered(t, signer)
			captured := make(chan struct{})
			quiesced := make(chan error, 1)
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			go func() {
				quiesced <- f.server.Quiesce(ctx, func() error {
					f.server.mu.Lock()
					defer f.server.mu.Unlock()
					if l.pendingObjects != 0 || f.server.mutationOps != 0 {
						return fmt.Errorf("capture crossed prepare pending=%d mutations=%d", l.pendingObjects, f.server.mutationOps)
					}
					close(captured)
					return nil
				})
			}()
			deadline := time.Now().Add(time.Second)
			for {
				f.server.mu.Lock()
				barrier := f.server.quiescing
				f.server.mu.Unlock()
				if barrier {
					break
				}
				if time.Now().After(deadline) {
					t.Fatal("quiesce did not install its barrier")
				}
				time.Sleep(time.Millisecond)
			}
			select {
			case <-captured:
				t.Fatal("quiesce captured while an admitted prepare was signing")
			default:
			}
			if _, err := remote.call(ctx, "direct.prepare", prepareRequest(t, plan, body)); !errors.Is(err, syscall.EBUSY) {
				t.Fatalf("new prepare crossed quiesce barrier: %v", err)
			}
			if outcome == "sign-error" {
				signer.failNext.Store(true)
			}
			signer.resume()
			result := waitPrepareResult(t, done)
			if outcome == "install" && (result.err != nil || result.reply.Object == nil) || outcome == "sign-error" && (result.err == nil || result.reply.Object != nil) {
				t.Fatalf("admitted %s: object=%+v err=%v", outcome, result.reply.Object, result.err)
			}
			select {
			case err := <-quiesced:
				if err != nil {
					t.Fatalf("quiesce: %v", err)
				}
			case <-ctx.Done():
				t.Fatal("quiesce did not drain prepare")
			}
			select {
			case <-captured:
			default:
				t.Fatal("quiesce returned without capturing")
			}
		})
	}
}

func TestDirectPrepareServerCloseCancelsAndJoinsOwner(t *testing.T) {
	f, signer := newPrepareFixture(t, true)
	body := []byte("Close joins an unpublished prepare owner")
	remote, plan := beginPrepare(t, f, "close-prepare", int64(len(body)))
	f.server.mu.Lock()
	l := f.server.leases[plan.ID]
	tracked := &closeReleaseTrackedFile{DataFile: l.file.file, externalFile: l.file.file.(externalFile)}
	l.file.file = tracked
	f.server.mu.Unlock()
	signer.armed.Store(true)
	done := startPrepare(t.Context(), remote, prepareRequest(t, plan, body))
	waitPrepareEntered(t, signer)
	short, cancel := context.WithTimeout(t.Context(), 40*time.Millisecond)
	defer cancel()
	if err := f.server.Close(short); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Close did not bound a non-cooperative signer: %v", err)
	}
	probe, cancelProbe := context.WithTimeout(t.Context(), time.Second)
	defer cancelProbe()
	if err := lockContext(probe, &f.server.mu); err != nil {
		t.Fatalf("Close retained the state lock: %v", err)
	}
	if l.pendingObjects != 1 || f.server.mutationOps != 1 || len(l.objects) != 0 {
		t.Errorf("Close abandoned prepare owner pending=%d mutations=%d objects=%d", l.pendingObjects, f.server.mutationOps, len(l.objects))
	}
	f.server.mu.Unlock()
	if tracked.calls.Load() != 0 {
		t.Fatal("Close touched storage before the prepare handler joined")
	}
	signer.resume()
	result := waitPrepareResult(t, done)
	if result.err == nil || result.reply.Object != nil {
		t.Fatalf("canceled connection delivered an object: object=%+v err=%v", result.reply.Object, result.err)
	}
	waitPrepareDrained(t, f.server, l)
	if tracked.calls.Load() != 0 {
		t.Fatal("late prepare cleanup closed storage after Close returned")
	}
	for i := 0; i < 2; i++ {
		ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
		err := f.server.Close(ctx)
		cancel()
		if err != nil {
			t.Fatalf("Close retry %d: %v", i, err)
		}
	}
	if tracked.calls.Load() != 1 {
		t.Fatalf("Close retries closed storage %d times", tracked.calls.Load())
	}
	f.server.mu.Lock()
	defer f.server.mu.Unlock()
	if len(l.objects) != 0 || len(f.server.leases) != 0 || len(f.server.handles) != 0 {
		t.Fatalf("Close retained objects=%d leases=%d handles=%d", len(l.objects), len(f.server.leases), len(f.server.handles))
	}
}

func TestDirectPrepareFailureReleasesPlacementReservation(t *testing.T) {
	for _, outcome := range []string{"store-error", "sign-error", "cancel", "abort"} {
		t.Run(outcome, func(t *testing.T) {
			f, signer := newPrepareFixtureStoreConfigured(t, false, func(cfg *clusterstore.Config) {
				// A leaked first reservation makes the next real Prepare fail.
				cfg.MaxListEntries = 1
			})
			body := []byte("one placement reservation only")
			remote, plan := beginPrepare(t, f, "reservation-prepare", int64(len(body)))
			f.server.mu.Lock()
			l := f.server.leases[plan.ID]
			f.server.mu.Unlock()
			q := prepareRequest(t, plan, body)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if outcome == "store-error" {
				q.Descriptor.EncodedHash = "invalid encoded hash"
			} else {
				signer.armed.Store(true)
			}
			done := startPrepare(ctx, remote, q)
			if outcome != "store-error" {
				waitPrepareEntered(t, signer)
				switch outcome {
				case "sign-error":
					signer.failNext.Store(true)
				case "cancel":
					cancel()
				case "abort":
					probe, cancel := context.WithTimeout(t.Context(), time.Second)
					_, err := remote.call(probe, "direct.abort", request{Lease: plan.ID})
					cancel()
					if err != nil {
						t.Fatalf("abort: %v", err)
					}
				}
				if outcome != "cancel" {
					signer.resume()
				}
			}
			result := waitPrepareResult(t, done)
			if result.err == nil || result.reply.Object != nil {
				t.Fatalf("%s returned an object: object=%+v err=%v", outcome, result.reply.Object, result.err)
			}
			waitPrepareDrained(t, f.server, l)
			signer.armed.Store(false)
			if outcome == "abort" {
				begin, err := remote.call(t.Context(), "direct.begin", request{Size: int64(len(body))})
				if err != nil || begin.Direct == nil {
					t.Fatalf("replacement begin: plan=%v err=%v", begin.Direct != nil, err)
				}
				plan = *begin.Direct
			}
			// MaxListEntries also bounds descriptor protection, which must
			// survive abort. Reuse that descriptor; the reservation-count gate
			// still rejects this call if the old upload reservation remains.
			if r, err := remote.call(t.Context(), "direct.prepare", prepareRequest(t, plan, body)); err != nil || r.Object == nil {
				t.Fatalf("%s leaked placement capacity: object=%+v err=%v", outcome, r.Object, err)
			}
		})
	}
}

func TestDirectPrepareReservationExpiryBoundsTicketsAndLateResult(t *testing.T) {
	for _, expired := range []bool{false, true} {
		t.Run(fmt.Sprint("expired=", expired), func(t *testing.T) {
			const reservationTTL = 500 * time.Millisecond
			f, signer := newPrepareFixtureStoreConfigured(t, false, func(cfg *clusterstore.Config) {
				cfg.PrepareTTL = reservationTTL
			})
			// Sign valid credentials before pausing; returning them after their
			// deadline tests final publication rather than Auth's own rejection.
			signer.signBeforeWait = true
			body := []byte("a prepared reservation expires before its lease")
			remote, plan := beginPrepare(t, f, "expiring-prepare", int64(len(body)))
			signer.armed.Store(true)
			done := startPrepare(t.Context(), remote, prepareRequest(t, plan, body))
			grants := waitPrepareEntered(t, signer)
			if len(grants) != 3 || !grants[0].Expires.Before(plan.Expires) {
				t.Fatalf("short reservation did not clamp RF3 grants: grants=%+v plan=%s", grants, plan.Expires)
			}
			for _, grant := range grants[1:] {
				if !grant.Expires.Equal(grants[0].Expires) {
					t.Fatal("RF3 grant deadlines differ")
				}
			}
			if expired {
				timer := time.NewTimer(time.Until(grants[0].Expires) + 10*time.Millisecond)
				defer timer.Stop()
				<-timer.C
			}
			signer.resume()
			result := waitPrepareResult(t, done)
			f.server.mu.Lock()
			l := f.server.leases[plan.ID]
			if expired {
				if !errors.Is(result.err, syscall.ESTALE) || result.reply.Object != nil || len(l.objects) != 0 {
					t.Errorf("expired prepared result escaped: object=%+v err=%v installed=%d", result.reply.Object, result.err, len(l.objects))
				}
			} else if result.err != nil || result.reply.Object == nil {
				t.Errorf("live prepared result: object=%+v err=%v", result.reply.Object, result.err)
			} else if object := l.objects[result.reply.Object.ID]; object == nil || !object.prepared.Expires.Equal(grants[0].Expires) {
				t.Errorf("ticket does not bind exact reservation deadline: object=%+v grant=%s", object, grants[0].Expires)
			}
			f.server.mu.Unlock()
			waitPrepareDrained(t, f.server, l)
		})
	}
}
