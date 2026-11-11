package backend

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type spdkTestRequest struct {
	op   uint16
	key  string
	size uint64
}

type spdkTestObject struct {
	data  []byte
	mtime uint64
}

// This fixture is a real Unix stream peer, not an SPDK device emulator. Native
// device persistence is exercised by the separate hardware validation runner.
type spdkTestServer struct {
	t        *testing.T
	socket   string
	listener net.Listener
	closed   chan struct{}
	wg       sync.WaitGroup
	mu       sync.Mutex
	identity string
	objects  map[string]spdkTestObject
	conns    map[net.Conn]struct{}
	hook     func(net.Conn, spdkTestRequest) bool
	peak     int
	accepted int
}

func newSPDKTestServer(t *testing.T) *spdkTestServer {
	t.Helper()
	dir, err := os.MkdirTemp("", "cpfs-spdk-wire-")
	if err != nil {
		t.Fatal(err)
	}
	s := &spdkTestServer{t: t, socket: filepath.Join(dir, "objects.sock"), closed: make(chan struct{}), identity: "spdk-v1:test-persistent-volume", objects: make(map[string]spdkTestObject), conns: make(map[net.Conn]struct{})}
	s.listener, err = net.Listen("unix", s.socket)
	if err != nil {
		_ = os.RemoveAll(dir)
		t.Fatal(err)
	}
	t.Cleanup(func() {
		close(s.closed)
		_ = s.listener.Close()
		s.mu.Lock()
		for c := range s.conns {
			_ = c.Close()
		}
		s.mu.Unlock()
		s.wg.Wait()
		_ = os.RemoveAll(dir)
	})
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		for {
			c, err := s.listener.Accept()
			if err != nil {
				return
			}
			s.mu.Lock()
			select {
			case <-s.closed:
				s.mu.Unlock()
				_ = c.Close()
				return
			default:
			}
			s.conns[c] = struct{}{}
			s.accepted++
			if len(s.conns) > s.peak {
				s.peak = len(s.conns)
			}
			s.mu.Unlock()
			s.wg.Add(1)
			go s.serve(c)
		}
	}()
	return s
}

func (s *spdkTestServer) backend(t *testing.T, conns int) *SPDK {
	t.Helper()
	b, err := NewSPDK(context.Background(), SPDKConfig{Socket: s.socket, MaxConns: conns})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.Close() })
	return b
}

func (s *spdkTestServer) setHook(hook func(net.Conn, spdkTestRequest) bool) {
	s.mu.Lock()
	s.hook = hook
	s.mu.Unlock()
}

func (s *spdkTestServer) seed(key string, data []byte) {
	s.mu.Lock()
	s.objects[key] = spdkTestObject{data: bytes.Clone(data), mtime: uint64(time.Now().UnixNano())}
	s.mu.Unlock()
}

func (s *spdkTestServer) serve(c net.Conn) {
	defer s.wg.Done()
	defer func() {
		_ = c.Close()
		s.mu.Lock()
		delete(s.conns, c)
		s.mu.Unlock()
	}()
	for {
		var raw [32]byte
		if _, err := io.ReadFull(c, raw[:]); err != nil {
			return
		}
		if binary.BigEndian.Uint32(raw[:4]) != 0x43535031 || binary.BigEndian.Uint16(raw[6:8]) != 0 || binary.BigEndian.Uint32(raw[12:16]) != 0 || binary.BigEndian.Uint64(raw[24:32]) != 0 {
			s.t.Error("invalid client request header")
			return
		}
		length := binary.BigEndian.Uint32(raw[8:12])
		if length > 4096 {
			s.t.Error("client sent oversized key")
			return
		}
		key := make([]byte, int(length))
		if _, err := io.ReadFull(c, key); err != nil {
			return
		}
		req := spdkTestRequest{op: binary.BigEndian.Uint16(raw[4:6]), key: string(key), size: binary.BigEndian.Uint64(raw[16:24])}
		s.mu.Lock()
		hook := s.hook
		identity := s.identity
		s.mu.Unlock()
		if hook != nil && hook(c, req) {
			continue
		}
		if req.op == spdkHello {
			if err := spdkTestHeader(c, req.op, spdkOK, uint64(len(identity)), 0); err != nil {
				return
			}
			if _, err := io.WriteString(c, identity); err != nil {
				return
			}
			continue
		}
		if req.op == spdkPut || req.op == spdkPutImmutable {
			data, total, checksum, err := spdkTestReadUpload(c)
			if err != nil {
				return // No terminating frame: no publication.
			}
			if (req.size != math.MaxUint64 && req.size != total) || uint64(len(data)) != total || checksum != uint64(crc32.Checksum(data, spdkCRCTable)) {
				_ = spdkTestHeader(c, req.op, spdkCorrupt, 0, 0)
				continue
			}
			s.mu.Lock()
			_, exists := s.objects[req.key]
			if !exists || req.op != spdkPutImmutable {
				s.objects[req.key] = spdkTestObject{data: data, mtime: uint64(time.Now().UnixNano())}
			}
			s.mu.Unlock()
			status := spdkOK
			if exists && req.op == spdkPutImmutable {
				status = spdkExists
			}
			if err := spdkTestHeader(c, req.op, status, 0, 0); err != nil {
				return
			}
			continue
		}
		s.mu.Lock()
		obj, exists := s.objects[req.key]
		s.mu.Unlock()
		switch req.op {
		case spdkGet, spdkStat:
			if !exists {
				if err := spdkTestHeader(c, req.op, spdkNotFound, 0, 0); err != nil {
					return
				}
				continue
			}
			if err := spdkTestHeader(c, req.op, spdkOK, uint64(len(obj.data)), uint64(crc32.Checksum(obj.data, spdkCRCTable))); err != nil {
				return
			}
			if req.op == spdkGet {
				if err := spdkWriteAll(c, obj.data); err != nil {
					return
				}
			} else if err := binary.Write(c, binary.BigEndian, obj.mtime); err != nil {
				return
			}
		case spdkDelete:
			status := spdkNotFound
			s.mu.Lock()
			if _, ok := s.objects[req.key]; ok {
				delete(s.objects, req.key)
				status = spdkOK
			}
			s.mu.Unlock()
			if err := spdkTestHeader(c, req.op, status, 0, 0); err != nil {
				return
			}
		case spdkList:
			if err := spdkTestHeader(c, req.op, spdkOK, 0, 0); err != nil {
				return
			}
			s.mu.Lock()
			objects := make(map[string]spdkTestObject)
			for key, obj := range s.objects {
				if strings.HasPrefix(key, req.key) {
					objects[key] = obj
				}
			}
			s.mu.Unlock()
			for key, obj := range objects {
				if err := spdkTestListRecord(c, key, uint64(len(obj.data)), obj.mtime, uint64(crc32.Checksum(obj.data, spdkCRCTable))); err != nil {
					return
				}
			}
			if err := binary.Write(c, binary.BigEndian, uint32(0)); err != nil {
				return
			}
		default:
			s.t.Errorf("unexpected op %d", req.op)
			return
		}
	}
}

func spdkTestHeader(w io.Writer, op, status uint16, size, checksum uint64) error {
	var raw [32]byte
	binary.BigEndian.PutUint32(raw[:4], 0x43535031)
	binary.BigEndian.PutUint16(raw[4:6], op)
	binary.BigEndian.PutUint16(raw[6:8], status)
	binary.BigEndian.PutUint64(raw[16:24], size)
	binary.BigEndian.PutUint64(raw[24:32], checksum)
	return spdkWriteAll(w, raw[:])
}

func spdkTestReadUpload(r io.Reader) ([]byte, uint64, uint64, error) {
	var out bytes.Buffer
	for {
		var raw [4]byte
		if _, err := io.ReadFull(r, raw[:]); err != nil {
			return nil, 0, 0, err
		}
		n := binary.BigEndian.Uint32(raw[:])
		if n == 0 {
			break
		}
		if n > 1<<20 {
			return nil, 0, 0, errors.New("oversized upload frame")
		}
		if _, err := io.CopyN(&out, r, int64(n)); err != nil {
			return nil, 0, 0, err
		}
	}
	var trailer [16]byte
	if _, err := io.ReadFull(r, trailer[:]); err != nil {
		return nil, 0, 0, err
	}
	return out.Bytes(), binary.BigEndian.Uint64(trailer[:8]), binary.BigEndian.Uint64(trailer[8:]), nil
}

func spdkTestListRecord(w io.Writer, key string, size, mtime, checksum uint64) error {
	var raw [28]byte
	binary.BigEndian.PutUint32(raw[:4], uint32(len(key)))
	binary.BigEndian.PutUint64(raw[4:12], size)
	binary.BigEndian.PutUint64(raw[12:20], mtime)
	binary.BigEndian.PutUint64(raw[20:28], checksum)
	if err := spdkWriteAll(w, raw[:]); err != nil {
		return err
	}
	return spdkWriteAll(w, []byte(key))
}

func spdkReadObject(t *testing.T, b *SPDK, key string) []byte {
	t.Helper()
	r, err := b.Get(context.Background(), key)
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(r)
	closeErr := r.Close()
	if err != nil || closeErr != nil {
		t.Fatalf("read: %v close: %v", err, closeErr)
	}
	return data
}

func TestSPDKObjectOperations(t *testing.T) {
	if crc32.Checksum([]byte("123456789"), spdkCRCTable) != 0xe3069283 {
		t.Fatal("wire checksum differs from standard CRC32C")
	}
	s := newSPDKTestServer(t)
	b := s.backend(t, 4)
	ctx := context.Background()
	if b.StorageIdentity() != s.identity {
		t.Fatal("identity does not come from HELLO")
	}
	if _, ok := any(b).(FileOpener); ok {
		t.Fatal("Unix stream backend claims FileOpener")
	}
	if _, ok := any(b).(FileImporter); ok {
		t.Fatal("Unix stream backend claims FileImporter")
	}
	payload := bytes.Repeat([]byte("bounded-stream-transfer\x00"), 100000)
	for _, size := range []int64{int64(len(payload)), -1} {
		if err := b.Put(ctx, "prefix/../prefix/item", bytes.NewReader(payload), size); err != nil {
			t.Fatal(err)
		}
		if got := spdkReadObject(t, b, "prefix/item"); !bytes.Equal(got, payload) {
			t.Fatal("stream content changed")
		}
	}
	if err := b.PutImmutable(ctx, "prefix/item", strings.NewReader("replacement"), -1); !errors.Is(err, ErrExists) {
		t.Fatalf("immutable overwrite: %v", err)
	}
	if got := spdkReadObject(t, b, "prefix/item"); !bytes.Equal(got, payload) {
		t.Fatal("immutable upload replaced object")
	}
	obj, err := b.Stat(ctx, "prefix/item")
	if err != nil || obj.Size != int64(len(payload)) || obj.Key != "prefix/item" || obj.ModTime.IsZero() || obj.ETag != fmt.Sprintf("crc32c:%08x", crc32.Checksum(payload, spdkCRCTable)) {
		t.Fatalf("stat=%+v err=%v", obj, err)
	}
	for _, key := range []string{"prefix/zero", "prefix-other", "elsewhere"} {
		if err := b.PutImmutable(ctx, key, strings.NewReader(""), 0); err != nil {
			t.Fatal(err)
		}
	}
	if got := spdkReadObject(t, b, "prefix/zero"); len(got) != 0 {
		t.Fatal("empty object not empty")
	}
	objects, err := b.List(ctx, "prefix/")
	if err != nil || len(objects) != 2 || objects[0].Key != "prefix/item" || objects[1].Key != "prefix/zero" {
		t.Fatalf("lexical list=%+v err=%v", objects, err)
	}
	objects, err = b.List(ctx, "prefix")
	if err != nil || len(objects) != 3 {
		t.Fatalf("lexical prefix list=%+v err=%v", objects, err)
	}
	if err := b.Put(ctx, "prefix/item", strings.NewReader("new"), 3); err != nil {
		t.Fatal(err)
	}
	if got := string(spdkReadObject(t, b, "prefix/item")); got != "new" {
		t.Fatalf("mutable replacement=%q", got)
	}
	if err := b.Delete(ctx, "prefix/item"); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Get(ctx, "prefix/item"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing get: %v", err)
	}
	if _, err := b.Stat(ctx, "missing"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing stat: %v", err)
	}
	if err := b.Delete(ctx, "missing"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("missing delete: %v", err)
	}
}

func TestSPDKImmutableConcurrentPublish(t *testing.T) {
	s := newSPDKTestServer(t)
	b := s.backend(t, 8)
	start := make(chan struct{})
	errorsCh := make(chan error, 16)
	for i := 0; i < cap(errorsCh); i++ {
		go func(i int) {
			<-start
			errorsCh <- b.PutImmutable(context.Background(), "shared", strings.NewReader(fmt.Sprintf("writer-%02d", i)), -1)
		}(i)
	}
	close(start)
	wins := 0
	for i := 0; i < cap(errorsCh); i++ {
		err := <-errorsCh
		if err == nil {
			wins++
		} else if !errors.Is(err, ErrExists) {
			t.Fatal(err)
		}
	}
	if wins != 1 || !strings.HasPrefix(string(spdkReadObject(t, b, "shared")), "writer-") {
		t.Fatalf("publication winners=%d", wins)
	}
}

type spdkFailReader struct {
	done bool
	err  error
}

func (r *spdkFailReader) Read(p []byte) (int, error) {
	if r.done {
		return 0, r.err
	}
	r.done = true
	return copy(p, "partial"), nil
}

type spdkCancelReader struct{ cancel context.CancelFunc }

func (r spdkCancelReader) Read(p []byte) (int, error) {
	r.cancel()
	return copy(p, "cancelled bytes"), nil
}

func TestSPDKIncompleteUploadsDoNotPublish(t *testing.T) {
	s := newSPDKTestServer(t)
	b := s.backend(t, 2)
	sourceErr := errors.New("source failed")
	for _, tc := range []struct {
		name string
		r    io.Reader
		size int64
	}{
		{"too-short", strings.NewReader("data"), 5},
		{"too-long", strings.NewReader("data"), 3},
		{"reader-error", &spdkFailReader{err: sourceErr}, -1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := b.Put(context.Background(), "new-"+tc.name, tc.r, tc.size); err == nil {
				t.Fatal("invalid upload succeeded")
			}
			if _, err := b.Stat(context.Background(), "new-"+tc.name); !errors.Is(err, ErrNotFound) {
				t.Fatalf("partial object published: %v", err)
			}
		})
	}
	if err := b.Put(context.Background(), "existing", strings.NewReader("original"), -1); err != nil {
		t.Fatal(err)
	}
	if err := b.Put(context.Background(), "existing", &spdkFailReader{err: sourceErr}, -1); !errors.Is(err, sourceErr) {
		t.Fatalf("reader error lost: %v", err)
	}
	if got := string(spdkReadObject(t, b, "existing")); got != "original" {
		t.Fatalf("failed replacement changed original to %q", got)
	}
	ctx, cancel := context.WithCancel(context.Background())
	if err := b.Put(ctx, "cancelled", spdkCancelReader{cancel}, -1); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled put: %v", err)
	}
	if _, err := b.Stat(context.Background(), "cancelled"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("cancelled object published: %v", err)
	}
}

type spdkLastReadError struct {
	*bytes.Reader
	err error
}

func (r spdkLastReadError) Read(p []byte) (int, error) {
	n, err := r.Reader.Read(p)
	if r.Len() == 0 {
		return n, r.err
	}
	return n, err
}

func TestSPDKUploadFrameBoundariesAndFinalReadError(t *testing.T) {
	s := newSPDKTestServer(t)
	b := s.backend(t, 1)
	ctx := context.Background()
	// Exercise full wire frames, short tails, empty uploads and pool reuse in
	// both directions. The Unix peer validates the whole length and CRC.
	for _, length := range []int{spdkMaxFrame + 1, 0, spdkMaxFrame - 1, 1, spdkMaxFrame, 2*spdkMaxFrame + 137} {
		payload := bytes.Repeat([]byte{byte(length), 0x3b, 0xa7}, length/3+1)[:length]
		for _, size := range []int64{int64(length), -1} {
			key := fmt.Sprintf("frame-boundary/%d/%d", length, size)
			if err := b.Put(ctx, key, bytes.NewReader(payload), size); err != nil {
				t.Fatal(err)
			}
			if got := spdkReadObject(t, b, key); !bytes.Equal(got, payload) {
				t.Fatalf("length=%d size=%d: content changed", length, size)
			}
		}
	}
	s.seed("existing", []byte("original"))
	payload := bytes.Repeat([]byte("x"), 2*spdkMaxFrame+71)
	sourceErr := errors.New("failure with final bytes")
	for _, key := range []string{"unpublished", "existing"} {
		input := spdkLastReadError{Reader: bytes.NewReader(payload), err: sourceErr}
		if err := b.Put(ctx, key, input, int64(len(payload))); !errors.Is(err, sourceErr) {
			t.Fatalf("final input error lost: %v", err)
		}
	}
	if _, err := b.Stat(ctx, "unpublished"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("failed upload published: %v", err)
	}
	if got := string(spdkReadObject(t, b, "existing")); got != "original" {
		t.Fatalf("failed replacement changed existing object to %q", got)
	}
}

func TestSPDKGetIntegrityAndTruncation(t *testing.T) {
	for _, mode := range []string{"corrupt", "truncated"} {
		t.Run(mode, func(t *testing.T) {
			s := newSPDKTestServer(t)
			b := s.backend(t, 1)
			s.seed("healthy", []byte("healthy object"))
			s.setHook(func(c net.Conn, req spdkTestRequest) bool {
				if req.op != spdkGet || req.key != "broken" {
					return false
				}
				data := []byte("expected bytes")
				_ = spdkTestHeader(c, req.op, spdkOK, uint64(len(data)), uint64(crc32.Checksum(data, spdkCRCTable)))
				if mode == "corrupt" {
					data[0] ^= 1
					_ = spdkWriteAll(c, data)
				} else {
					_ = spdkWriteAll(c, data[:3])
					_ = c.Close()
				}
				return true
			})
			r, err := b.Get(context.Background(), "broken")
			if err != nil {
				t.Fatal(err)
			}
			_, err = io.ReadAll(r)
			_ = r.Close()
			if err == nil || (mode == "truncated" && !errors.Is(err, io.ErrUnexpectedEOF)) {
				t.Fatalf("broken stream: %v", err)
			}
			if got := string(spdkReadObject(t, b, "healthy")); got != "healthy object" {
				t.Fatalf("connection after bad stream: %q", got)
			}
		})
	}
}

func TestSPDKGetSlotCloseAndCancellation(t *testing.T) {
	s := newSPDKTestServer(t)
	b := s.backend(t, 1)
	s.seed("large", bytes.Repeat([]byte("x"), 4<<20))
	for _, mode := range []string{"early-close", "cancel-without-read"} {
		t.Run(mode, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			r, err := b.Get(ctx, "large")
			if err != nil {
				t.Fatal(err)
			}
			blocked, stop := context.WithTimeout(context.Background(), 30*time.Millisecond)
			defer stop()
			if _, err := b.Stat(blocked, "large"); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("reader did not retain slot: %v", err)
			}
			if mode == "early-close" {
				if err := r.Close(); err != nil {
					t.Fatal(err)
				}
			} else {
				cancel()
			}
			available, stop := context.WithTimeout(context.Background(), time.Second)
			defer stop()
			if _, err := b.Stat(available, "large"); err != nil {
				t.Fatalf("slot not released: %v", err)
			}
			_ = r.Close()
		})
	}
}

func TestSPDKConnectionLimitAndWaitCancellation(t *testing.T) {
	s := newSPDKTestServer(t)
	b := s.backend(t, 2)
	entered := make(chan struct{}, 4)
	unblock := make(chan struct{})
	s.setHook(func(c net.Conn, req spdkTestRequest) bool {
		if req.op != spdkStat {
			return false
		}
		entered <- struct{}{}
		select {
		case <-unblock:
		case <-s.closed:
		}
		_ = spdkTestHeader(c, req.op, spdkNotFound, 0, 0)
		return true
	})
	results := make(chan error, 2)
	for i := 0; i < 2; i++ {
		go func() { _, err := b.Stat(context.Background(), "held"); results <- err }()
	}
	for i := 0; i < 2; i++ {
		select {
		case <-entered:
		case <-time.After(time.Second):
			t.Fatal("connections did not arrive")
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if _, err := b.Stat(ctx, "waiting"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("pool waiter: %v", err)
	}
	if len(entered) != 0 {
		t.Fatal("request exceeded pool limit")
	}
	close(unblock)
	for i := 0; i < 2; i++ {
		if err := <-results; !errors.Is(err, ErrNotFound) {
			t.Fatal(err)
		}
	}
	s.mu.Lock()
	peak := s.peak
	s.mu.Unlock()
	if peak > 2 {
		t.Fatalf("open connections=%d limit=2", peak)
	}
}

func TestSPDKCloseInterruptsReadersAndWaiters(t *testing.T) {
	s := newSPDKTestServer(t)
	b := s.backend(t, 1)
	bodyStarted := make(chan struct{})
	s.setHook(func(c net.Conn, req spdkTestRequest) bool {
		if req.op != spdkGet {
			return false
		}
		_ = spdkTestHeader(c, req.op, spdkOK, 1, 0)
		close(bodyStarted)
		<-s.closed
		return true
	})
	r, err := b.Get(context.Background(), "blocked")
	if err != nil {
		t.Fatal(err)
	}
	<-bodyStarted
	readDone := make(chan error, 1)
	go func() { _, err := r.Read(make([]byte, 1)); readDone <- err }()
	waitDone := make(chan error, 1)
	go func() { _, err := b.Stat(context.Background(), "waiting"); waitDone <- err }()
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	for _, done := range []chan error{readDone, waitDone} {
		select {
		case err := <-done:
			if !errors.Is(err, os.ErrClosed) {
				t.Fatalf("close did not interrupt operation: %v", err)
			}
		case <-time.After(time.Second):
			t.Fatal("close left operation blocked")
		}
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := b.List(context.Background(), ""); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("request after Close: %v", err)
	}
}

func TestSPDKStorageIdentityPinnedAcrossConnections(t *testing.T) {
	s := newSPDKTestServer(t)
	b := s.backend(t, 1)
	s.seed("item", []byte("payload"))
	r, err := b.Get(context.Background(), "item")
	if err != nil {
		t.Fatal(err)
	}
	_ = r.Close() // Discard, forcing the next operation to negotiate again.
	s.mu.Lock()
	original := s.identity
	s.identity = "spdk-v1:replacement-empty-volume"
	s.mu.Unlock()
	if _, err := b.Stat(context.Background(), "item"); err == nil || !strings.Contains(err.Error(), "identity mismatch") {
		t.Fatalf("replacement store accepted: %v", err)
	}
	if b.StorageIdentity() != original {
		t.Fatal("failed handshake replaced cached identity")
	}
	if _, err := NewSPDK(context.Background(), SPDKConfig{Socket: s.socket, ExpectedIdentity: original}); err == nil {
		t.Fatal("configured identity mismatch accepted")
	}
	matched, err := NewSPDK(context.Background(), SPDKConfig{Socket: s.socket, ExpectedIdentity: "spdk-v1:replacement-empty-volume"})
	if err != nil {
		t.Fatal(err)
	}
	_ = matched.Close()
}

func TestSPDKMalformedResponseFailsClosed(t *testing.T) {
	for _, mode := range []string{"header", "oversized-object", "checksum-width", "list-key-length", "list-prefix", "list-duplicate", "list-truncated"} {
		t.Run(mode, func(t *testing.T) {
			s := newSPDKTestServer(t)
			b := s.backend(t, 1)
			s.setHook(func(c net.Conn, req spdkTestRequest) bool {
				if req.op == spdkHello {
					return false
				}
				switch mode {
				case "header":
					var bad [32]byte
					_, _ = c.Write(bad[:])
				case "oversized-object":
					_ = spdkTestHeader(c, req.op, spdkOK, math.MaxUint64, 0)
				case "checksum-width":
					_ = spdkTestHeader(c, req.op, spdkOK, 0, 1<<32)
				case "list-key-length":
					_ = spdkTestHeader(c, req.op, spdkOK, 0, 0)
					_ = binary.Write(c, binary.BigEndian, uint32(4097))
				case "list-prefix", "list-duplicate":
					_ = spdkTestHeader(c, req.op, spdkOK, 0, 0)
					key := "requested/item"
					if mode == "list-prefix" {
						key = "elsewhere/item"
					}
					_ = spdkTestListRecord(c, key, 0, 0, 0)
					_ = spdkTestListRecord(c, key, 0, 0, 0)
					_ = binary.Write(c, binary.BigEndian, uint32(0))
				case "list-truncated":
					_ = spdkTestHeader(c, req.op, spdkOK, 0, 0)
					_ = c.Close()
				}
				return true
			})
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			var err error
			if strings.HasPrefix(mode, "list-") {
				_, err = b.List(ctx, "requested/")
			} else {
				_, err = b.Get(ctx, "requested/item")
			}
			if err == nil {
				t.Fatal("malformed response accepted")
			}
		})
	}
}

func TestSPDKValidationAndHandshakeCancellation(t *testing.T) {
	for _, cfg := range []SPDKConfig{{}, {Socket: "relative"}, {Socket: "/tmp/socket", MaxConns: -1}, {Socket: "/tmp/socket", MaxConns: 1025}, {Socket: "/tmp/socket", ExpectedIdentity: "bad\nidentity"}} {
		if err := cfg.Validate(); err == nil {
			t.Fatalf("invalid config accepted: %+v", cfg)
		}
	}
	s := newSPDKTestServer(t)
	b := s.backend(t, 1)
	for _, key := range []string{"", "/absolute", "../escape", "back\\slash", "nul\x00byte", strings.Repeat("x", 4097)} {
		if err := b.Put(context.Background(), key, strings.NewReader(""), 0); err == nil {
			t.Fatalf("invalid key accepted: %q", key)
		}
	}
	if _, err := b.List(context.Background(), "../"); err == nil {
		t.Fatal("invalid prefix accepted")
	}
	if err := b.Put(context.Background(), "item", nil, 0); err == nil {
		t.Fatal("nil reader accepted")
	}
	if err := b.Put(context.Background(), "item", strings.NewReader(""), -2); err == nil {
		t.Fatal("invalid size accepted")
	}
	entered := make(chan struct{}, 1)
	s.setHook(func(c net.Conn, req spdkTestRequest) bool {
		if req.op != spdkHello {
			return false
		}
		entered <- struct{}{}
		<-s.closed
		return true
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { _, err := NewSPDK(ctx, SPDKConfig{Socket: s.socket}); done <- err }()
	<-entered
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("HELLO cancellation: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("HELLO did not observe cancellation")
	}
}

func TestSPDKReaderCloseAndCancellationConcurrentWithRead(t *testing.T) {
	for _, mode := range []string{"close", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			s := newSPDKTestServer(t)
			b := s.backend(t, 1)
			reading := make(chan struct{})
			var first atomic.Bool
			s.setHook(func(c net.Conn, req spdkTestRequest) bool {
				if req.op != spdkGet || !first.CompareAndSwap(false, true) {
					return false
				}
				_ = spdkTestHeader(c, req.op, spdkOK, 1024, 0)
				close(reading)
				<-s.closed
				return true
			})
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			r, err := b.Get(ctx, "blocked")
			if err != nil {
				t.Fatal(err)
			}
			<-reading
			result := make(chan error, 1)
			go func() { _, err := io.ReadAll(r); result <- err }()
			if mode == "close" {
				_ = r.Close()
			} else {
				cancel()
			}
			select {
			case err := <-result:
				if err == nil || (mode == "cancel" && !errors.Is(err, context.Canceled)) {
					t.Fatalf("interrupted read: %v", err)
				}
			case <-time.After(time.Second):
				t.Fatal("read did not unblock")
			}
			_ = r.Close()
			if len(b.slots) != 0 {
				t.Fatal("interrupted reader retained its slot")
			}
		})
	}
}

func TestSPDKInputOwnership(t *testing.T) {
	s := newSPDKTestServer(t)
	b := s.backend(t, 1)
	input := &spdkOwnedInput{Reader: strings.NewReader("owned by caller")}
	if err := b.Put(context.Background(), "owned", input, -1); err != nil {
		t.Fatal(err)
	}
	if input.closed {
		t.Fatal("Put closed caller input")
	}
	if !reflect.DeepEqual(spdkReadObject(t, b, "owned"), []byte("owned by caller")) {
		t.Fatal("input contents changed")
	}
}

type spdkOwnedInput struct {
	io.Reader
	closed bool
}

func (r *spdkOwnedInput) Close() error { r.closed = true; return nil }
