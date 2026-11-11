package backend

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"hash/crc32"
	"io"
	"math"
	"net"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// SPDKConfig connects to the native SPDK object service. Socket is a local Unix
// socket, not a filesystem root. ExpectedIdentity optionally pins its persistent
// storage identity; moving a socket does not change that identity.
type SPDKConfig struct {
	Socket           string `toml:"socket" json:"socket" mapstructure:"socket"`
	MaxConns         int    `toml:"max_conns" json:"max_conns" mapstructure:"max_conns"`
	ExpectedIdentity string `toml:"expected_identity" json:"expected_identity" mapstructure:"expected_identity"`
}

// Validate checks configuration without opening a socket. Zero MaxConns uses 32.
func (c SPDKConfig) Validate() error {
	if c.Socket == "" || !filepath.IsAbs(c.Socket) || strings.ContainsRune(c.Socket, '\x00') {
		return errors.New("SPDK socket must be an absolute Unix socket path")
	}
	if c.MaxConns < 0 || c.MaxConns > 1024 {
		return errors.New("SPDK max connections must be between 1 and 1024 (or zero for 32)")
	}
	if c.ExpectedIdentity != "" && !spdkValidIdentity(c.ExpectedIdentity) {
		return errors.New("invalid SPDK expected storage identity")
	}
	return nil
}

// SPDK streams objects through a bounded pool of Unix connections. The native
// service owns the SPDK devices and acknowledges publication only after durable
// commit. Close owns these connections, but never an input passed to Put or
// PutImmutable. Get readers own a pool slot until EOF, cancellation, or Close.
// SPDK deliberately does not implement FileOpener or FileImporter.
type SPDK struct {
	config SPDKConfig
	ctx    context.Context
	cancel context.CancelFunc
	slots  chan struct{}

	mu       sync.Mutex
	identity string
	closed   bool
	idle     []net.Conn
	all      map[net.Conn]struct{}
	buffers  sync.Pool
}

const (
	spdkMagic        = uint32(0x43535031) // CSP1
	spdkHello        = uint16(1)
	spdkPut          = uint16(2)
	spdkPutImmutable = uint16(3)
	spdkGet          = uint16(4)
	spdkStat         = uint16(5)
	spdkDelete       = uint16(6)
	spdkList         = uint16(7)

	spdkOK       = uint16(0)
	spdkNotFound = uint16(1)
	spdkExists   = uint16(2)
	spdkInvalid  = uint16(3)
	spdkIO       = uint16(4)
	spdkCorrupt  = uint16(5)

	spdkHeaderSize = 32
	spdkMaxKey     = 4096
	spdkMaxMessage = 4096
	spdkMaxFrame   = 1 << 20
	// Allow one native DATA chunk per wire frame. The extra four bytes in the
	// pooled buffer hold its length, so prefix and payload share one write.
	spdkBufferSize = spdkMaxFrame
)

var spdkCRCTable = crc32.MakeTable(crc32.Castagnoli)
var errSPDKIdentityMismatch = errors.New("SPDK storage identity mismatch")

// NewSPDK validates and performs a HELLO handshake before returning. Each new
// connection verifies the same identity. Dial and HELLO have a five-second
// upper bound, additionally limited by ctx; object operations use their own ctx.
func NewSPDK(ctx context.Context, config SPDKConfig) (*SPDK, error) {
	if err := config.Validate(); err != nil {
		return nil, err
	}
	if config.MaxConns == 0 {
		config.MaxConns = 32
	}
	life, cancel := context.WithCancel(context.Background())
	b := &SPDK{config: config, ctx: life, cancel: cancel, slots: make(chan struct{}, config.MaxConns), all: make(map[net.Conn]struct{})}
	b.buffers.New = func() any { return make([]byte, 4+spdkBufferSize) }
	lease, err := b.checkout(ctx)
	if err != nil {
		_ = b.Close()
		return nil, err
	}
	lease.finish(true)
	return b, nil
}

// StorageIdentity identifies the persistent native object store, not its socket.
func (b *SPDK) StorageIdentity() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.identity
}

// Close is concurrent-safe and idempotent. It also interrupts outstanding Get
// readers and operations waiting for a connection.
func (b *SPDK) Close() error {
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil
	}
	b.closed = true
	b.cancel()
	connections := make([]net.Conn, 0, len(b.all))
	for c := range b.all {
		connections = append(connections, c)
	}
	b.idle = nil
	b.all = nil
	b.mu.Unlock()
	for _, c := range connections {
		_ = c.Close()
	}
	return nil
}

func (b *SPDK) checkout(ctx context.Context) (*spdkLease, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	select {
	case b.slots <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-b.ctx.Done():
		return nil, os.ErrClosed
	}
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		<-b.slots
		return nil, os.ErrClosed
	}
	var c net.Conn
	if n := len(b.idle); n != 0 {
		c = b.idle[n-1]
		b.idle[n-1] = nil
		b.idle = b.idle[:n-1]
	}
	b.mu.Unlock()
	if c == nil {
		var err error
		c, err = b.dial(ctx)
		if err != nil {
			<-b.slots
			return nil, err
		}
	}
	l := &spdkLease{backend: b, conn: c, ctx: ctx, cancelled: make(chan struct{})}
	l.stop = context.AfterFunc(ctx, func() {
		l.release(false)
		close(l.cancelled)
	})
	return l, nil
}

func (b *SPDK) dial(ctx context.Context) (net.Conn, error) {
	call, cancel := context.WithTimeout(ctx, 5*time.Second)
	stopLife := context.AfterFunc(b.ctx, cancel)
	defer func() { stopLife(); cancel() }()
	c, err := (&net.Dialer{}).DialContext(call, "unix", b.config.Socket)
	if err != nil {
		return nil, b.callError(ctx, err)
	}
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		_ = c.Close()
		return nil, os.ErrClosed
	}
	b.all[c] = struct{}{}
	b.mu.Unlock()
	done := make(chan struct{})
	stop := context.AfterFunc(call, func() { _ = c.Close(); close(done) })
	good := false
	defer func() {
		if !stop() {
			<-done
		}
		if !good {
			b.mu.Lock()
			delete(b.all, c)
			b.mu.Unlock()
			_ = c.Close()
		}
	}()
	if err := spdkWriteRequest(c, spdkHello, "", 0); err != nil {
		return nil, b.callError(call, err)
	}
	h, err := spdkReadHeader(c, spdkHello)
	if err != nil {
		return nil, b.callError(call, err)
	}
	if h.status != spdkOK || h.size == 0 || h.size > 512 || h.checksum != 0 {
		return nil, errors.New("invalid SPDK HELLO response")
	}
	identity := make([]byte, int(h.size))
	if _, err := io.ReadFull(c, identity); err != nil {
		return nil, b.callError(call, err)
	}
	if !spdkValidIdentity(string(identity)) {
		return nil, errors.New("invalid SPDK storage identity")
	}
	b.mu.Lock()
	wanted := b.identity
	if wanted == "" {
		wanted = b.config.ExpectedIdentity
	}
	if wanted != "" && wanted != string(identity) {
		b.mu.Unlock()
		return nil, fmt.Errorf("%w: got %q want %q", errSPDKIdentityMismatch, identity, wanted)
	}
	b.identity = string(identity)
	b.mu.Unlock()
	if err := call.Err(); err != nil {
		return nil, err
	}
	good = true
	return c, nil
}

func spdkValidIdentity(s string) bool {
	if s == "" || len(s) > 512 {
		return false
	}
	for _, c := range s {
		if c < 0x21 || c > 0x7e {
			return false
		}
	}
	return true
}

func (b *SPDK) callError(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if b.ctx.Err() != nil {
		return os.ErrClosed
	}
	return err
}

type spdkLease struct {
	backend   *SPDK
	conn      net.Conn
	ctx       context.Context
	once      sync.Once
	finished  sync.Once
	stop      func() bool
	cancelled chan struct{}
}

func (l *spdkLease) release(reuse bool) {
	l.once.Do(func() {
		b := l.backend
		b.mu.Lock()
		keep := reuse && !b.closed && l.ctx.Err() == nil
		if keep {
			b.idle = append(b.idle, l.conn)
		} else {
			delete(b.all, l.conn)
		}
		b.mu.Unlock()
		if !keep {
			_ = l.conn.Close()
		}
		<-b.slots
	})
}

func (l *spdkLease) finish(reuse bool) {
	l.finished.Do(func() {
		if !l.stop() {
			<-l.cancelled
			reuse = false
		}
		l.release(reuse)
	})
}

func (l *spdkLease) callError(err error) error { return l.backend.callError(l.ctx, err) }

type spdkHeader struct {
	status   uint16
	size     uint64
	checksum uint64
}

func spdkWriteAll(w io.Writer, data []byte) error {
	for len(data) > 0 {
		n, err := w.Write(data)
		if n > 0 {
			data = data[n:]
		}
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
	}
	return nil
}

func spdkWriteRequest(w io.Writer, op uint16, key string, size uint64) error {
	h := make([]byte, spdkHeaderSize+len(key))
	binary.BigEndian.PutUint32(h[0:4], spdkMagic)
	binary.BigEndian.PutUint16(h[4:6], op)
	binary.BigEndian.PutUint32(h[8:12], uint32(len(key)))
	binary.BigEndian.PutUint64(h[16:24], size)
	copy(h[spdkHeaderSize:], key)
	return spdkWriteAll(w, h)
}

func spdkReadHeader(r io.Reader, op uint16) (spdkHeader, error) {
	var buf [spdkHeaderSize]byte
	if _, err := io.ReadFull(r, buf[:]); err != nil {
		return spdkHeader{}, err
	}
	if binary.BigEndian.Uint32(buf[0:4]) != spdkMagic || binary.BigEndian.Uint16(buf[4:6]) != op ||
		binary.BigEndian.Uint32(buf[8:12]) != 0 || binary.BigEndian.Uint32(buf[12:16]) != 0 {
		return spdkHeader{}, errors.New("invalid SPDK response header")
	}
	h := spdkHeader{status: binary.BigEndian.Uint16(buf[6:8]), size: binary.BigEndian.Uint64(buf[16:24]), checksum: binary.BigEndian.Uint64(buf[24:32])}
	if h.status > spdkCorrupt || h.checksum > math.MaxUint32 {
		return spdkHeader{}, errors.New("invalid SPDK response status or checksum")
	}
	return h, nil
}

func (l *spdkLease) response(op uint16) (spdkHeader, error) {
	h, err := spdkReadHeader(l.conn, op)
	if err != nil {
		return h, l.callError(err)
	}
	if h.status == spdkOK {
		return h, nil
	}
	if h.size > spdkMaxMessage || h.checksum != 0 {
		return h, errors.New("invalid SPDK error response")
	}
	message := make([]byte, int(h.size))
	if _, err := io.ReadFull(l.conn, message); err != nil {
		return h, l.callError(err)
	}
	l.finish(true)
	var cause error
	switch h.status {
	case spdkNotFound:
		cause = ErrNotFound
	case spdkExists:
		cause = ErrExists
	case spdkInvalid:
		cause = errors.New("invalid SPDK object request")
	case spdkIO:
		cause = errors.New("SPDK object I/O failed")
	case spdkCorrupt:
		cause = errors.New("SPDK object integrity check failed")
	}
	if len(message) == 0 {
		return h, l.callError(cause)
	}
	return h, l.callError(fmt.Errorf("%w: %s", cause, message))
}

func spdkKey(key string) (string, error) {
	clean, err := cleanKey(key)
	if err != nil {
		return "", err
	}
	if len(clean) > spdkMaxKey {
		return "", errors.New("SPDK object key exceeds 4096 bytes")
	}
	return clean, nil
}

func (b *SPDK) Put(ctx context.Context, key string, r io.Reader, size int64) error {
	return b.put(ctx, key, r, size, spdkPut)
}

func (b *SPDK) PutImmutable(ctx context.Context, key string, r io.Reader, size int64) error {
	return b.put(ctx, key, r, size, spdkPutImmutable)
}

func (b *SPDK) put(ctx context.Context, key string, r io.Reader, size int64, op uint16) error {
	key, err := spdkKey(key)
	if err != nil {
		return err
	}
	if r == nil || size < -1 {
		return errors.New("SPDK upload needs a reader and size >= -1")
	}
	l, err := b.checkout(ctx)
	if err != nil {
		return err
	}
	defer l.finish(false)
	if err := spdkWriteRequest(l.conn, op, key, uint64(size)); err != nil {
		return l.callError(err)
	}
	buf := b.buffers.Get().([]byte)
	defer b.buffers.Put(buf)
	payload := buf[4:]
	hash := crc32.New(spdkCRCTable)
	var count uint64
	emptyReads := 0
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		n, readErr := r.Read(payload)
		if n < 0 || n > len(payload) {
			return errors.New("SPDK upload reader returned an invalid count")
		}
		if n > 0 {
			emptyReads = 0
			if count > math.MaxInt64-uint64(n) || (size >= 0 && count+uint64(n) > uint64(size)) {
				return errors.New("SPDK upload object size mismatch")
			}
			binary.BigEndian.PutUint32(buf[:4], uint32(n))
			if err := spdkWriteAll(l.conn, buf[:4+n]); err != nil {
				return l.callError(err)
			}
			_, _ = hash.Write(payload[:n])
			count += uint64(n)
		} else if readErr == nil {
			emptyReads++
			if emptyReads >= 100 {
				return io.ErrNoProgress
			}
		}
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			return readErr
		}
	}
	if size >= 0 && count != uint64(size) {
		return fmt.Errorf("SPDK upload object size mismatch: wrote=%d expected=%d", count, size)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	var trailer [20]byte // terminating frame, actual length, standard CRC32C
	binary.BigEndian.PutUint64(trailer[4:12], count)
	binary.BigEndian.PutUint64(trailer[12:20], uint64(hash.Sum32()))
	if err := spdkWriteAll(l.conn, trailer[:]); err != nil {
		return l.callError(err)
	}
	h, err := l.response(op)
	if err != nil {
		return err
	}
	if h.size != 0 || h.checksum != 0 {
		return errors.New("invalid SPDK upload acknowledgement")
	}
	l.finish(true)
	return nil
}

func (b *SPDK) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	key, err := spdkKey(key)
	if err != nil {
		return nil, err
	}
	l, err := b.checkout(ctx)
	if err != nil {
		return nil, err
	}
	ok := false
	defer func() {
		if !ok {
			l.finish(false)
		}
	}()
	if err := spdkWriteRequest(l.conn, spdkGet, key, 0); err != nil {
		return nil, l.callError(err)
	}
	h, err := l.response(spdkGet)
	if err != nil {
		return nil, err
	}
	if h.size > math.MaxInt64 {
		return nil, errors.New("SPDK object size exceeds int64")
	}
	r := &spdkObjectReader{lease: l, remaining: h.size, checksum: uint32(h.checksum), hash: crc32.New(spdkCRCTable)}
	if h.size == 0 {
		if err := r.complete(); err != nil {
			return nil, err
		}
	}
	ok = true
	return r, nil
}

type spdkObjectReader struct {
	lease     *spdkLease
	remaining uint64
	checksum  uint32
	hash      hash.Hash32
	closing   atomic.Bool
	mu        sync.Mutex // serializes Read; Close interrupts without taking it
	done      bool
	err       error
}

func (r *spdkObjectReader) complete() error {
	r.done = true
	if r.hash.Sum32() != r.checksum {
		r.err = errors.New("SPDK object checksum mismatch")
		r.closing.Store(true)
		r.lease.finish(false)
		return r.err
	}
	if r.closing.CompareAndSwap(false, true) {
		r.lease.finish(true)
	} else {
		r.lease.finish(false)
		r.err = r.lease.callError(os.ErrClosed)
		return r.err
	}
	r.err = io.EOF
	return nil
}

func (r *spdkObjectReader) Read(p []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.done {
		return 0, r.err
	}
	if r.closing.Load() {
		return 0, r.lease.callError(os.ErrClosed)
	}
	if len(p) == 0 {
		return 0, nil
	}
	if uint64(len(p)) > r.remaining {
		p = p[:int(r.remaining)]
	}
	n, err := r.lease.conn.Read(p)
	if n > 0 {
		_, _ = r.hash.Write(p[:n])
		r.remaining -= uint64(n)
	}
	if r.remaining == 0 {
		if completeErr := r.complete(); completeErr != nil {
			return n, completeErr
		}
		return n, nil
	}
	if err != nil {
		if err == io.EOF {
			err = io.ErrUnexpectedEOF
		}
		r.err = r.lease.callError(err)
		r.done = true
		r.closing.Store(true)
		r.lease.finish(false)
		return n, r.err
	}
	return n, nil
}

func (r *spdkObjectReader) Close() error {
	if r.closing.CompareAndSwap(false, true) {
		r.lease.finish(false)
	}
	return nil
}

func (b *SPDK) Stat(ctx context.Context, key string) (Object, error) {
	key, err := spdkKey(key)
	if err != nil {
		return Object{}, err
	}
	l, err := b.checkout(ctx)
	if err != nil {
		return Object{}, err
	}
	defer l.finish(false)
	if err := spdkWriteRequest(l.conn, spdkStat, key, 0); err != nil {
		return Object{}, l.callError(err)
	}
	h, err := l.response(spdkStat)
	if err != nil {
		return Object{}, err
	}
	if h.size > math.MaxInt64 {
		return Object{}, errors.New("SPDK object size exceeds int64")
	}
	var timestamp [8]byte
	if _, err := io.ReadFull(l.conn, timestamp[:]); err != nil {
		return Object{}, l.callError(err)
	}
	mtime := binary.BigEndian.Uint64(timestamp[:])
	if mtime > math.MaxInt64 {
		return Object{}, errors.New("invalid SPDK object modification time")
	}
	l.finish(true)
	return spdkObject(key, h.size, mtime, h.checksum), nil
}

func spdkObject(key string, size, mtime, checksum uint64) Object {
	obj := Object{Key: key, Size: int64(size), ETag: fmt.Sprintf("crc32c:%08x", checksum)}
	if mtime != 0 {
		obj.ModTime = time.Unix(0, int64(mtime))
	}
	return obj
}

func (b *SPDK) Delete(ctx context.Context, key string) error {
	key, err := spdkKey(key)
	if err != nil {
		return err
	}
	l, err := b.checkout(ctx)
	if err != nil {
		return err
	}
	defer l.finish(false)
	if err := spdkWriteRequest(l.conn, spdkDelete, key, 0); err != nil {
		return l.callError(err)
	}
	h, err := l.response(spdkDelete)
	if err != nil {
		return err
	}
	if h.size != 0 || h.checksum != 0 {
		return errors.New("invalid SPDK delete acknowledgement")
	}
	l.finish(true)
	return nil
}

func (b *SPDK) List(ctx context.Context, prefix string) ([]Object, error) {
	if err := validateObjectPrefix(prefix); err != nil {
		return nil, err
	}
	if len(prefix) > spdkMaxKey {
		return nil, errors.New("SPDK object prefix exceeds 4096 bytes")
	}
	l, err := b.checkout(ctx)
	if err != nil {
		return nil, err
	}
	defer l.finish(false)
	if err := spdkWriteRequest(l.conn, spdkList, prefix, 0); err != nil {
		return nil, l.callError(err)
	}
	h, err := l.response(spdkList)
	if err != nil {
		return nil, err
	}
	if h.size != 0 || h.checksum != 0 {
		return nil, errors.New("invalid SPDK list header")
	}
	objects := make([]Object, 0)
	seen := make(map[string]struct{})
	for {
		var length [4]byte
		if _, err := io.ReadFull(l.conn, length[:]); err != nil {
			return nil, l.callError(err)
		}
		n := binary.BigEndian.Uint32(length[:])
		if n == 0 {
			break
		}
		if n > spdkMaxKey {
			return nil, errors.New("invalid SPDK list key length")
		}
		var fields [24]byte
		if _, err := io.ReadFull(l.conn, fields[:]); err != nil {
			return nil, l.callError(err)
		}
		size := binary.BigEndian.Uint64(fields[0:8])
		mtime := binary.BigEndian.Uint64(fields[8:16])
		checksum := binary.BigEndian.Uint64(fields[16:24])
		if size > math.MaxInt64 || mtime > math.MaxInt64 || checksum > math.MaxUint32 {
			return nil, errors.New("invalid SPDK list metadata")
		}
		keyBytes := make([]byte, int(n))
		if _, err := io.ReadFull(l.conn, keyBytes); err != nil {
			return nil, l.callError(err)
		}
		key := string(keyBytes)
		clean, err := spdkKey(key)
		if err != nil || clean != key || !strings.HasPrefix(key, prefix) {
			return nil, errors.New("invalid SPDK list key or prefix")
		}
		if _, duplicate := seen[key]; duplicate {
			return nil, errors.New("duplicate SPDK list key")
		}
		seen[key] = struct{}{}
		objects = append(objects, spdkObject(key, size, mtime, checksum))
	}
	sort.Slice(objects, func(i, j int) bool { return objects[i].Key < objects[j].Key })
	l.finish(true)
	return objects, nil
}

var _ Backend = (*SPDK)(nil)
var _ ImmutablePutter = (*SPDK)(nil)
var _ io.Closer = (*SPDK)(nil)
