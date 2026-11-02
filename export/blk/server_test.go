package blk

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

type memoryDevice struct {
	mu           sync.Mutex
	data         []byte
	readonly     bool
	writeEntered chan struct{}
	writeGate    <-chan struct{}
	flushEntered chan struct{}
	flushGate    <-chan struct{}
	flushErr     error
	flushes      atomic.Int64
}

func (d *memoryDevice) Size() int64    { return int64(len(d.data)) }
func (d *memoryDevice) ReadOnly() bool { return d.readonly }
func (d *memoryDevice) ReadAt(_ context.Context, p []byte, off int64) (int, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return copy(p, d.data[off:]), nil
}
func (d *memoryDevice) WriteAt(ctx context.Context, p []byte, off int64) (int, error) {
	if d.writeEntered != nil {
		select {
		case d.writeEntered <- struct{}{}:
		default:
		}
	}
	if d.writeGate != nil {
		select {
		case <-d.writeGate:
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	return copy(d.data[off:], p), nil
}
func (d *memoryDevice) Flush(ctx context.Context) error {
	d.flushes.Add(1)
	if d.flushEntered != nil {
		select {
		case d.flushEntered <- struct{}{}:
		default:
		}
	}
	if d.flushGate != nil {
		select {
		case <-d.flushGate:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return d.flushErr
}
func (d *memoryDevice) Trim(_ context.Context, off, n int64) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	clear(d.data[off : off+n])
	return nil
}
func (d *memoryDevice) Zero(ctx context.Context, off, n int64, _ bool) error {
	return d.Trim(ctx, off, n)
}

func startServer(t *testing.T, d Device) (*Server, string) {
	t.Helper()
	s, err := NewServer(Config{Exports: []Export{{Name: "disk0", Device: d}}, MaxRequest: 1 << 20, Concurrency: 8})
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- s.Serve(ctx, ln) }()
	t.Cleanup(func() {
		cancel()
		select {
		case err := <-done:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(5 * time.Second):
			t.Error("NBD shutdown hung")
		}
	})
	return s, ln.Addr().String()
}

func dialTest(t *testing.T, address string) *Client {
	t.Helper()
	c, err := Dial(context.Background(), "tcp", address, "disk0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func TestProtocolRoundTripAndErrorRecovery(t *testing.T) {
	d := &memoryDevice{data: make([]byte, 4<<20)}
	s, address := startServer(t, d)
	names, err := List(context.Background(), "tcp", address)
	if err != nil || len(names) != 1 || names[0] != "disk0" {
		t.Fatalf("list: %v %v", names, err)
	}
	c := dialTest(t, address)
	if c.Info().Flags&FlagMultiConn == 0 || c.Info().Size != int64(len(d.data)) {
		t.Fatalf("info: %+v", c.Info())
	}
	ctx := context.Background()
	want := bytes.Repeat([]byte("0123456789"), 20000)
	if _, err := c.WriteAt(ctx, want, 333); err != nil {
		t.Fatal(err)
	}
	got := make([]byte, len(want))
	if _, err := c.ReadAt(ctx, got, 333); err != nil || !bytes.Equal(got, want) {
		t.Fatalf("read: %v", err)
	}
	if err := c.Trim(ctx, 500, 2000); err != nil {
		t.Fatal(err)
	}
	clear(want[500-333 : 2500-333])
	if err := c.Zero(ctx, 3000, 1000, true, true); err != nil {
		t.Fatal(err)
	}
	clear(want[3000-333 : 4000-333])
	if _, err := c.ReadAt(ctx, got, 333); err != nil || !bytes.Equal(got, want) {
		t.Fatalf("trim/zero: %v", err)
	}
	if err := c.request(ctx, cmdWrite, 0x8000, 0, 3, []byte("bad")); !errors.Is(err, syscall.EINVAL) {
		t.Fatalf("bad flags: %v", err)
	}
	if _, err := c.ReadAt(ctx, got, 333); err != nil || !bytes.Equal(got, want) {
		t.Fatalf("rejected write desynchronized connection: %v", err)
	}
	if _, err := c.ReadAt(ctx, make([]byte, 512), int64(len(d.data))-10); !errors.Is(err, syscall.EINVAL) {
		t.Fatalf("out of range: %v", err)
	}
	if err := c.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if s.Stats().Errors != 2 || d.flushes.Load() != 2 {
		t.Fatalf("stats: %+v flushes=%d", s.Stats(), d.flushes.Load())
	}
}

func TestFlushWaitsAcrossConnectionsAndForDurability(t *testing.T) {
	writeGate := make(chan struct{})
	flushGate := make(chan struct{})
	d := &memoryDevice{data: make([]byte, 4096), writeGate: writeGate, writeEntered: make(chan struct{}, 1), flushGate: flushGate, flushEntered: make(chan struct{}, 1)}
	_, address := startServer(t, d)
	a, b := dialTest(t, address), dialTest(t, address)
	written := make(chan error, 1)
	flushed := make(chan error, 1)
	go func() { _, err := a.WriteAt(context.Background(), []byte("ordered"), 0); written <- err }()
	select {
	case <-d.writeEntered:
	case <-time.After(time.Second):
		t.Fatal("write did not enter storage")
	}
	go func() { flushed <- b.Flush(context.Background()) }()
	select {
	case <-d.flushEntered:
		t.Fatal("FLUSH passed an earlier write on another connection")
	case <-time.After(30 * time.Millisecond):
	}
	close(writeGate)
	if err := <-written; err != nil {
		t.Fatal(err)
	}
	select {
	case <-d.flushEntered:
	case <-time.After(time.Second):
		t.Fatal("flush did not enter storage")
	}
	select {
	case err := <-flushed:
		t.Fatalf("FLUSH acknowledged before durable storage: %v", err)
	case <-time.After(30 * time.Millisecond):
	}
	close(flushGate)
	if err := <-flushed; err != nil {
		t.Fatal(err)
	}
}

func TestFUAPropagatesPersistenceFailure(t *testing.T) {
	d := &memoryDevice{data: make([]byte, 4096), flushErr: syscall.EIO}
	_, address := startServer(t, d)
	c := dialTest(t, address)
	if _, err := c.WriteAtFUA(context.Background(), []byte("must persist"), 0, true); !errors.Is(err, syscall.EIO) {
		t.Fatalf("FUA ignored flush error: %v", err)
	}
	if d.flushes.Load() != 1 {
		t.Fatal("FUA did not flush")
	}
}

func TestReadOnlyAndLegacyNegotiation(t *testing.T) {
	d := &memoryDevice{data: make([]byte, 4096), readonly: true}
	_, address := startServer(t, d)
	c := dialTest(t, address)
	if c.Info().Flags&FlagReadOnly == 0 {
		t.Fatal("missing readonly flag")
	}
	if _, err := c.WriteAt(context.Background(), []byte{1}, 0); !errors.Is(err, syscall.EPERM) {
		t.Fatalf("readonly write: %v", err)
	}
	if err := c.Trim(context.Background(), 0, 512); !errors.Is(err, syscall.EPERM) {
		t.Fatalf("readonly trim: %v", err)
	}
	conn, err := net.Dial("tcp", address)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(time.Second))
	var hello [18]byte
	if _, err := io.ReadFull(conn, hello[:]); err != nil {
		t.Fatal(err)
	}
	var cf [4]byte
	wire.PutUint32(cf[:], 1)
	if err := writeAll(conn, cf[:]); err != nil {
		t.Fatal(err)
	}
	if err := sendOption(conn, optExportName, []byte("disk0")); err != nil {
		t.Fatal(err)
	}
	var reply [134]byte
	if _, err := io.ReadFull(conn, reply[:]); err != nil {
		t.Fatal(err)
	}
	if wire.Uint64(reply[:]) != 4096 || wire.Uint16(reply[8:])&FlagReadOnly == 0 {
		t.Fatal("bad legacy export response")
	}
	if !bytes.Equal(reply[10:], make([]byte, 124)) {
		t.Fatal("missing legacy padding")
	}
}

func TestClientCancellationInvalidatesConnection(t *testing.T) {
	d := &memoryDevice{data: make([]byte, 4096), writeEntered: make(chan struct{}, 1), writeGate: make(chan struct{})}
	_, address := startServer(t, d)
	c := dialTest(t, address)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { _, err := c.WriteAt(ctx, []byte{1}, 0); done <- err }()
	<-d.writeEntered
	cancel()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("cancelled request succeeded")
		}
	case <-time.After(time.Second):
		t.Fatal("client ignored cancellation")
	}
	if _, err := c.ReadAt(context.Background(), make([]byte, 1), 0); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("cancelled transport was reused: %v", err)
	}
}
