//go:build linux

package fuse

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	gofuse "github.com/hanwen/go-fuse/v2/fuse"
	"github.com/lfhy/compactfs/fs/meta"
	"golang.org/x/sys/unix"
)

// Observations are test-only: a request stamp now contains only the global
// clock, so inspect the two domains together under their original mutex.
type scopedCreateClockObservation struct {
	genericEpoch   uint64
	stripeEpoch    uint64
	active         bool
	clockExhausted bool
}

func observeScopedCreateClock(c *exclusiveMetadataCache, id uint64) scopedCreateClockObservation {
	c.mu.Lock()
	defer c.mu.Unlock()
	stripe := c.attrStripes[id%uint64(len(c.attrStripes))]
	return scopedCreateClockObservation{
		genericEpoch:   c.genericAttr.epoch,
		stripeEpoch:    stripe.epoch,
		active:         c.genericAttr.active != 0 || stripe.active != 0,
		clockExhausted: c.clockExhausted,
	}
}

func TestMountedExclusiveScopedCreateLateWire(t *testing.T) {
	if os.Getenv("COMPACTFS_TEST_FUSE") != "1" {
		t.Skip("set COMPACTFS_TEST_FUSE=1 for the scoped CREATE parent late-wire fence")
	}
	for _, kind := range []string{meta.EngineBolt, meta.EnginePebble, meta.EngineNative} {
		t.Run(kind, func(t *testing.T) {
			f := mountParentWireFixture(t, kind, false)
			if !f.raw.cache.createParentOnly {
				t.Fatal("fixture must exercise concrete-core scoped CREATE")
			}
			before, err := f.storage.GetAttr(t.Context(), 1)
			if err != nil {
				t.Fatal(err)
			}
			var old gofuse.Attr
			fillAttr(&old, before)
			warm, err := parentWireFstat(f.fd)
			if err != nil {
				t.Fatal(err)
			}
			if uint32(warm.Nlink) != old.Nlink || warm.Mtim.Sec != int64(old.Mtime) || warm.Mtim.Nsec != int64(old.Mtimensec) || warm.Ctim.Sec != int64(old.Ctime) || warm.Ctim.Nsec != int64(old.Ctimensec) {
				t.Fatalf("initial ordinary parent stat differs from core: stat=%+v core=%+v", warm, before)
			}
			g := f.raw.arm()
			f.gates = append(f.gates, g)
			// The asynchronous query owns a duplicate before it starts. The
			// shared fixture releases the gate and joins every client/Serve
			// before closing its borrowed core and engine, including failures.
			queryFD, err := unix.FcntlInt(uintptr(f.fd), unix.F_DUPFD_CLOEXEC, 0)
			if err != nil {
				t.Fatal(err)
			}
			query := f.start(func() (err error) {
				defer func() { err = errors.Join(err, unix.Close(queryFD)) }()
				var out unix.Statx_t
				return unix.Statx(queryFD, "", unix.AT_EMPTY_PATH|unix.AT_STATX_FORCE_SYNC, unix.STATX_BASIC_STATS, &out)
			})
			select {
			case <-g.entered:
			case <-time.After(5 * time.Second):
				t.Fatal("outer raw parent GETATTR gate not entered")
			}
			if g.out.Timeout() != time.Hour || g.stamp.active || g.out.Nlink != old.Nlink || g.out.Mtime != old.Mtime || g.out.Mtimensec != old.Mtimensec || g.out.Ctime != old.Ctime || g.out.Ctimensec != old.Ctimensec {
				t.Fatalf("held reply was not the completed old one-hour lease: ttl=%v out=%+v core=%+v stamp=%+v", g.out.Timeout(), g.out, before, g.stamp)
			}
			fencesBefore := f.raw.parentFences.Load()
			scopeBefore := observeScopedCreateClock(f.raw.cache, 1)
			mutation := f.start(func() error {
				file, err := os.OpenFile(filepath.Join(f.mount, "created"), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0644)
				if err != nil {
					return err
				}
				return file.Close() // One Open/Close; neither mutation is retried.
			})
			waitParentWireJob(t, mutation)
			post, err := f.storage.GetAttr(context.Background(), 1)
			if err != nil {
				t.Fatal(err)
			}
			var want gofuse.Attr
			fillAttr(&want, post)
			if want.Nlink != old.Nlink || (want.Mtime == old.Mtime && want.Mtimensec == old.Mtimensec) || (want.Ctime == old.Ctime && want.Ctimensec == old.Ctimensec) {
				t.Fatalf("regular CREATE did not preserve parent Nlink and change both timestamps: before=%+v post=%+v", before, post)
			}
			if f.raw.parentFences.Load() != fencesBefore+1 {
				t.Fatalf("CREATE parent fence count %d want %d", f.raw.parentFences.Load(), fencesBefore+1)
			}
			scopeAfter := observeScopedCreateClock(f.raw.cache, 1)
			postStamp := f.raw.cache.replyStamp()
			if scopeBefore.clockExhausted || scopeAfter.clockExhausted || scopeAfter.active || scopeAfter.genericEpoch != scopeBefore.genericEpoch || scopeAfter.stripeEpoch <= scopeBefore.stripeEpoch || postStamp.active || postStamp.epoch <= g.stamp.epoch {
				t.Fatalf("CREATE did not finish its scoped and global intervals: scope=%+v→%+v global=%+v→%+v", scopeBefore, scopeAfter, g.stamp, postStamp)
			}
			select {
			case <-query.done:
				t.Fatal("old GETATTR completed before gate release")
			default:
			}
			g.release()
			waitParentWireJob(t, query)
			readsBefore := f.raw.parentGetattrs.Load()
			actual, err := parentWireFstat(f.fd) // Ordinary stat observes kernel lease acceptance.
			if err != nil {
				t.Fatal(err)
			}
			reads := f.raw.parentGetattrs.Load() - readsBefore
			t.Logf("scoped CREATE oldTTL=%v Nlink=%d→%d mtime=%d.%09d→%d.%09d ctime=%d.%09d→%d.%09d observed=%+v ordinaryGetattrs=%d scope=%+v→%+v", g.out.Timeout(), old.Nlink, want.Nlink, old.Mtime, old.Mtimensec, want.Mtime, want.Mtimensec, old.Ctime, old.Ctimensec, want.Ctime, want.Ctimensec, actual, reads, scopeBefore, scopeAfter)
			if uint32(actual.Nlink) != want.Nlink || actual.Mtim.Sec != int64(want.Mtime) || actual.Mtim.Nsec != int64(want.Mtimensec) || actual.Ctim.Sec != int64(want.Ctime) || actual.Ctim.Nsec != int64(want.Ctimensec) {
				t.Fatalf("scoped CREATE prefence did not reject the delayed old lease: stat=%+v core=%+v ordinaryGetattrs=%d", actual, post, reads)
			}
		})
	}
}
