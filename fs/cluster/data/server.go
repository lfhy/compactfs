package data

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/zeebo/xxh3"
	bolt "go.etcd.io/bbolt"
)

type ServerConfig struct {
	NodeID             string
	StorageIncarnation string
	Backend            backend.Backend
	StagingDir         string
	MaxObjectBytes     int64
	MaxConcurrent      int
	// AdmissionWait bounds how long a new transfer waits for a bounded
	// operation slot before returning the pre-admission ErrBusy refusal. Zero
	// uses DefaultAdmissionWait; negative is invalid.
	AdmissionWait time.Duration
	// AdmissionQueue bounds the number of requests waiting for a slot. Zero
	// uses DefaultAdmissionQueue.
	AdmissionQueue int
	// RequestTimeout bounds guard/lock admission, body I/O and response flush.
	// Zero uses DefaultRequestTimeout; callers may choose a larger bound.
	RequestTimeout time.Duration
	Authorize      func(*http.Request, Operation, Transfer) error
	// Transform optionally encodes a locally stored raw representation into
	// the exact target descriptor. A nil callback keeps old Data nodes fully
	// compatible; Placement falls back to the ordinary payload PUT path.
	Transform    func(context.Context, Descriptor, Descriptor, []byte) ([]byte, error)
	SignReceipt  func(Receipt) (string, error)
	SignResponse func(*http.Request, Operation, Transfer, http.Header) error
	// MaintenancePath enables a durable object catalog and authenticated GC.
	// Caller must stop HTTP handlers before Close. Empty disables management.
	MaintenancePath string
	ProtectionTTL   time.Duration
	MinGCAge        time.Duration
	Gate            func(context.Context) error
	// Guard owns admission through the complete response, including ordinary
	// transfers and maintenance. Updates take its corresponding write lock.
	Guard func(context.Context, func() error) error
}

const (
	DefaultRequestTimeout = 2 * time.Minute
	// DefaultAdmissionWait turns the bounded Data slots into a short FIFO
	// admission queue. A multi-file whole-file batch can issue many more
	// replica PUTs than one Data process has slots; refusing every excess
	// request after authorization caused avoidable 503 storms at the
	// production 16-slot default. The wait stays bounded and the refusal still
	// happens before the body is read, the object lock is taken or staging is
	// touched.
	DefaultAdmissionWait = 2 * time.Second
	// DefaultAdmissionQueue caps waiting requests independently of the slot
	// count so a client storm cannot create unbounded goroutines.
	DefaultAdmissionQueue = 4096
)

// Server does not own its Backend. Each active transfer borrows one bounded
// scratch buffer and PUT owns one temporary file, deleted before the handler
// returns.
type Server struct {
	cfg               ServerConfig
	immutable         backend.ImmutablePutter
	slots             chan struct{}
	waiters           chan struct{}
	gets              atomic.Uint64
	puts              atomic.Uint64
	readBytes         atomic.Uint64
	writtenBytes      atomic.Uint64
	integrityFailures atomic.Uint64
	inventory         *bolt.DB
	inventoryBatcher  *inventoryBatcher
	objectLocks       [128]chan struct{}
}

type Stats struct {
	Gets              uint64 `json:"gets"`
	Puts              uint64 `json:"puts"`
	ReadBytes         uint64 `json:"read_bytes"`
	WrittenBytes      uint64 `json:"written_bytes"`
	IntegrityFailures uint64 `json:"integrity_failures"`
	InFlight          int    `json:"in_flight"`
}

func NewServer(cfg ServerConfig) (*Server, error) {
	if cfg.NodeID == "" || cfg.StorageIncarnation == "" || cfg.Backend == nil || cfg.Authorize == nil {
		return nil, errors.New("data server requires node, storage incarnation, backend and authorization")
	}
	immutable, ok := cfg.Backend.(backend.ImmutablePutter)
	if !ok {
		return nil, errors.New("data server backend must provide immutable publication")
	}
	if cfg.MaxObjectBytes == 0 {
		cfg.MaxObjectBytes = DefaultMaxObjectBytes
	}
	if cfg.MaxObjectBytes < 1 || cfg.MaxObjectBytes > 1<<30 {
		return nil, errors.New("invalid data object limit")
	}
	if cfg.MaxConcurrent == 0 {
		cfg.MaxConcurrent = DefaultConcurrency
	}
	if cfg.MaxConcurrent < 1 || cfg.MaxConcurrent > 4096 {
		return nil, errors.New("invalid data concurrency")
	}
	if cfg.AdmissionWait == 0 {
		cfg.AdmissionWait = DefaultAdmissionWait
	}
	if cfg.AdmissionWait < 0 || cfg.AdmissionWait > 30*time.Second {
		return nil, errors.New("data admission wait must be 0..30s")
	}
	if cfg.AdmissionQueue == 0 {
		cfg.AdmissionQueue = DefaultAdmissionQueue
	}
	if cfg.AdmissionQueue < 1 || cfg.AdmissionQueue > 65536 {
		return nil, errors.New("invalid data admission queue")
	}
	if cfg.RequestTimeout == 0 {
		cfg.RequestTimeout = DefaultRequestTimeout
	}
	if cfg.RequestTimeout < 0 {
		return nil, errors.New("data request timeout must be positive")
	}
	if cfg.StagingDir == "" {
		cfg.StagingDir = os.TempDir()
	}
	if err := os.MkdirAll(cfg.StagingDir, 0o700); err != nil {
		return nil, err
	}
	if cfg.ProtectionTTL == 0 {
		cfg.ProtectionTTL = 10 * time.Minute
	}
	if cfg.MinGCAge == 0 {
		cfg.MinGCAge = 10 * time.Minute
	}
	if cfg.ProtectionTTL < 0 || cfg.MinGCAge < 0 {
		return nil, ErrInvalid
	}
	if cfg.MaintenancePath != "" && (cfg.Guard == nil || cfg.SignResponse == nil) {
		return nil, errors.New("data maintenance requires generation guard and signed responses")
	}
	s := &Server{cfg: cfg, immutable: immutable, slots: make(chan struct{}, cfg.MaxConcurrent), waiters: make(chan struct{}, cfg.AdmissionQueue)}
	for i := range s.objectLocks {
		s.objectLocks[i] = make(chan struct{}, 1)
	}
	if err := s.openInventory(); err != nil {
		return nil, err
	}
	if s.inventory != nil {
		s.inventoryBatcher = newInventoryBatcher(s.inventory, cfg.ProtectionTTL)
	}
	return s, nil
}

func (s *Server) Stats() Stats {
	return Stats{Gets: s.gets.Load(), Puts: s.puts.Load(), ReadBytes: s.readBytes.Load(), WrittenBytes: s.writtenBytes.Load(), IntegrityFailures: s.integrityFailures.Load(), InFlight: len(s.slots)}
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), s.cfg.RequestTimeout)
	defer cancel()
	r = r.WithContext(ctx)
	finishIO := boundTransferIO(ctx, w)
	defer finishIO()
	serve := func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		s.serve(w, r)
		// Small receipts/objects can remain buffered after Write returns. Keep
		// the operation owned until their bytes reach the network writer.
		if err := http.NewResponseController(w).Flush(); err != nil && !errors.Is(err, http.ErrNotSupported) {
			panic(http.ErrAbortHandler)
		}
		return nil
	}
	var err error
	if s.cfg.Guard != nil {
		err = s.cfg.Guard(ctx, serve)
	} else {
		err = serve()
	}
	if err != nil {
		if ctx.Err() != nil {
			// Returning without a response would let net/http emit an implicit
			// success after cleanup clears the expired connection deadline.
			panic(http.ErrAbortHandler)
		}
		writeError(w, err)
	}
}

// The HTTP server owns the connection. Cancellation interrupts its blocked
// network I/O; cleanup joins the callback before clearing keepalive deadlines.
func boundTransferIO(ctx context.Context, w http.ResponseWriter) func() {
	control := http.NewResponseController(w)
	if deadline, ok := ctx.Deadline(); ok {
		_ = control.SetReadDeadline(deadline)
		_ = control.SetWriteDeadline(deadline)
	}
	done := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		defer close(done)
		_ = control.SetReadDeadline(time.Now())
		_ = control.SetWriteDeadline(time.Now())
	})
	return func() {
		if !stop() {
			<-done
		}
		_ = control.SetReadDeadline(time.Time{})
		_ = control.SetWriteDeadline(time.Time{})
	}
}

func (s *Server) serve(w http.ResponseWriter, r *http.Request) {
	if s.serveManagement(w, r) {
		return
	}
	if r.Method != http.MethodGet && r.Method != http.MethodPut && r.Method != http.MethodHead && r.Method != http.MethodPost {
		w.Header().Set("Allow", "GET, PUT, HEAD, POST")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if r.URL.RawQuery != "" || !strings.HasPrefix(r.URL.Path, "/v1/data/") {
		http.NotFound(w, r)
		return
	}
	id := strings.TrimPrefix(r.URL.Path, "/v1/data/")
	t, err := RequestTransfer(r)
	if err != nil || t.Descriptor.Validate(s.cfg.MaxObjectBytes) != nil || id != t.Descriptor.ObjectID || t.NodeID != s.cfg.NodeID || t.StorageIncarnation != s.cfg.StorageIncarnation {
		http.Error(w, "invalid object request", http.StatusBadRequest)
		return
	}
	op := Read
	if r.Method == http.MethodPut || r.Method == http.MethodHead {
		op = Write
	} else if r.Method == http.MethodPost {
		op = Transform
	}
	if err := s.cfg.Authorize(r, op, t); err != nil {
		if code := authorizationCode(err); code != "" {
			w.Header().Set(AuthorizationCodeHeader, code)
		}
		http.Error(w, "data authorization failed", http.StatusForbidden)
		return
	}
	if s.cfg.Gate != nil {
		if err := s.cfg.Gate(r.Context()); err != nil {
			http.Error(w, "data authority unavailable", http.StatusServiceUnavailable)
			return
		}
	}
	release, err := acquireAdmission(r.Context(), s.slots, s.waiters, s.cfg.AdmissionWait)
	if err != nil {
		if errors.Is(err, ErrBusy) {
			w.Header().Set("Retry-After", "1")
			http.Error(w, ErrBusy.Error(), http.StatusServiceUnavailable)
		}
		return
	}
	defer release()
	if r.Method == http.MethodHead {
		err = s.probe(w, r, t)
	} else if op == Write {
		unlock, lockErr := s.lockObject(r.Context(), t.Descriptor.ObjectID)
		if lockErr != nil {
			writeError(w, lockErr)
			return
		}
		defer unlock()
		err = s.put(w, r, t)
	} else if op == Transform {
		if s.cfg.Transform == nil {
			err = backend.ErrNotSupported
		} else {
			unlock, lockErr := s.lockObject(r.Context(), t.Descriptor.ObjectID)
			if lockErr != nil {
				writeError(w, lockErr)
				return
			}
			defer unlock()
			err = s.transform(w, r, t)
		}
	} else {
		err = s.get(w, r, t)
	}
	if err != nil {
		writeError(w, err)
	}
}

// probe authenticates a prospective upload endpoint without touching object
// storage, staging a body, or issuing a durable receipt. A response signer is
// required because successful reachability alone does not identify the node.
func (s *Server) probe(w http.ResponseWriter, r *http.Request, t Transfer) error {
	if r.ContentLength != 0 || t.UploadID == "" || t.AttemptID == "" || s.cfg.SignResponse == nil {
		return ErrInvalid
	}
	transfer, err := encodeHeader(t)
	if err != nil {
		return err
	}
	descriptor, err := encodeHeader(t.Descriptor)
	if err != nil {
		return err
	}
	w.Header().Set(TransferHeader, transfer)
	w.Header().Set(DescriptorHeader, descriptor)
	w.Header().Set(NodeHeader, s.cfg.NodeID)
	w.Header().Set(StorageHeader, s.cfg.StorageIncarnation)
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", "0")
	w.Header().Set("Content-Encoding", "identity")
	if err := s.cfg.SignResponse(r, Write, t, w.Header()); err != nil {
		return err
	}
	w.WriteHeader(http.StatusOK)
	return nil
}

func (s *Server) put(w http.ResponseWriter, r *http.Request, t Transfer) error {
	if r.Header.Get("Content-Type") != "application/octet-stream" || (r.Header.Get("Content-Encoding") != "" && r.Header.Get("Content-Encoding") != "identity") || r.ContentLength != t.Descriptor.EncodedSize {
		return ErrInvalid
	}
	if t.UploadID == "" || t.AttemptID == "" {
		return ErrInvalid
	}
	tmp, err := os.CreateTemp(s.cfg.StagingDir, "compactfs-data-*")
	if err != nil {
		return err
	}
	defer func() { _ = tmp.Close(); _ = os.Remove(tmp.Name()) }()
	h := xxh3.New()
	buf := acquireTransferBuffer()
	defer releaseTransferBuffer(buf)
	n, err := io.CopyBuffer(io.MultiWriter(tmp, h), io.LimitReader(contextReader{r.Context(), r.Body}, t.Descriptor.EncodedSize+1), buf)
	if err != nil {
		return err
	}
	if n != t.Descriptor.EncodedSize || hashSum(h) != t.Descriptor.EncodedHash {
		s.integrityFailures.Add(1)
		return ErrIntegrity
	}
	if err := r.Context().Err(); err != nil {
		return err
	}
	if _, err = tmp.Seek(0, io.SeekStart); err != nil {
		return err
	}
	// Persist the exact descriptor intent first. A crash after publishing bytes
	// therefore leaves a discoverable, precisely authorized GC candidate.
	b, _ := json.Marshal(t.Descriptor)
	err = s.immutable.PutImmutable(r.Context(), descriptorKey(t.Descriptor.ObjectID), bytes.NewReader(b), int64(len(b)))
	if errors.Is(err, backend.ErrExists) {
		var existing Descriptor
		existing, err = s.loadDescriptor(r.Context(), t.Descriptor.ObjectID)
		if err == nil && existing != t.Descriptor {
			err = ErrConflict
		}
	}
	if err != nil {
		return err
	}
	intentProtectedUntil, err := s.recordInventory(r.Context(), t.Descriptor, time.Now().UTC(), true)
	if err != nil {
		return err
	}
	// The verified staging inode is immutable from here onward. A durable file
	// import can publish it directly, avoiding a second full disk copy. Storage
	// backends without that capability retain the bounded streaming path.
	err = backend.ErrNotSupported
	if importer, ok := s.cfg.Backend.(backend.FileImporter); ok {
		err = importer.ImportFile(r.Context(), ObjectKey(t.Descriptor), tmp, n)
	}
	if errors.Is(err, backend.ErrNotSupported) {
		if _, err = tmp.Seek(0, io.SeekStart); err != nil {
			return err
		}
		err = s.immutable.PutImmutable(r.Context(), ObjectKey(t.Descriptor), contextReader{r.Context(), tmp}, n)
	}
	if errors.Is(err, backend.ErrExists) {
		err = s.verifyExisting(r.Context(), t.Descriptor, buf)
	}
	if err != nil {
		return err
	}
	// The descriptor intent lease was committed before payload publication.
	// Keep a second synchronous catalog commit only when publication consumed
	// part of the configured protection window. The retained floor is TTL, or
	// RequestTimeout when TTL is larger: successful publication must keep at
	// least that much protection before the receipt is allowed to escape.
	if s.inventory != nil {
		protectedFloor := s.cfg.ProtectionTTL
		if protectedFloor > s.cfg.RequestTimeout {
			protectedFloor = s.cfg.RequestTimeout
		}
		if !intentProtectedUntil.After(time.Now().UTC().Add(protectedFloor)) {
			if _, err := s.recordInventory(r.Context(), t.Descriptor, time.Now().UTC(), true); err != nil {
				return err
			}
		}
	}
	receipt := Receipt{Transfer: t, DurableAt: time.Now().UTC()}
	if s.cfg.SignReceipt != nil {
		receipt.Signature, err = s.cfg.SignReceipt(receipt)
		if err != nil {
			return err
		}
	}
	s.puts.Add(1)
	s.writtenBytes.Add(uint64(n))
	w.Header().Set("Content-Type", "application/json")
	if s.cfg.SignResponse != nil {
		if err = s.cfg.SignResponse(r, Write, t, w.Header()); err != nil {
			return err
		}
	}
	return json.NewEncoder(w).Encode(receipt)
}

// transform reads the immutable raw source already present on this Data
// node, encodes it locally and publishes the caller-supplied target
// representation. The target descriptor is still checked byte-for-byte, so a
// codec implementation which is not deterministic with the Meta-side
// candidate simply causes the optional path to fail closed and the caller can
// use the ordinary verified PUT path.
func (s *Server) transform(w http.ResponseWriter, r *http.Request, target Transfer) error {
	if r.ContentLength != 0 || target.UploadID == "" || target.AttemptID == "" || target.Descriptor.Codec == "raw" {
		return ErrInvalid
	}
	source, err := NewRawDescriptor(target.Descriptor.NamespaceID, target.Descriptor.RawHash, target.Descriptor.RawSize)
	if err != nil {
		return err
	}
	stored, err := s.loadDescriptor(r.Context(), source.ObjectID)
	if err != nil {
		return err
	}
	if stored != source || target.Descriptor.NamespaceID != source.NamespaceID || target.Descriptor.RawHash != source.RawHash || target.Descriptor.RawSize != source.RawSize {
		return ErrConflict
	}
	body, err := s.cfg.Backend.Get(r.Context(), ObjectKey(source))
	if err != nil {
		return err
	}
	raw := make([]byte, int(source.RawSize))
	_, readErr := io.ReadFull(contextReader{r.Context(), body}, raw)
	closeErr := body.Close()
	if err := errors.Join(readErr, closeErr); err != nil {
		return err
	}
	if chunk.Hash(raw) != source.RawHash {
		return ErrIntegrity
	}
	encoded, err := s.cfg.Transform(r.Context(), source, target.Descriptor, raw)
	if err != nil {
		return err
	}
	if int64(len(encoded)) != target.Descriptor.EncodedSize || chunk.Hash(encoded) != target.Descriptor.EncodedHash {
		return ErrIntegrity
	}
	if err := s.publishTransformed(r.Context(), target.Descriptor, encoded); err != nil {
		return err
	}
	receipt := Receipt{Transfer: target, DurableAt: time.Now().UTC()}
	if s.cfg.SignReceipt != nil {
		receipt.Signature, err = s.cfg.SignReceipt(receipt)
		if err != nil {
			return err
		}
	}
	s.puts.Add(1)
	s.writtenBytes.Add(uint64(len(encoded)))
	w.Header().Set("Content-Type", "application/json")
	if s.cfg.SignResponse != nil {
		if err = s.cfg.SignResponse(r, Transform, target, w.Header()); err != nil {
			return err
		}
	}
	return json.NewEncoder(w).Encode(receipt)
}

// publishTransformed has the same descriptor-first and inventory protection
// ordering as PUT. It intentionally uses ImmutablePutter directly: the bytes
// were produced from a local source and never arrived through an untrusted
// request body, so a staging inode would only add a second local copy.
func (s *Server) publishTransformed(ctx context.Context, d Descriptor, payload []byte) error {
	intent, err := json.Marshal(d)
	if err != nil {
		return err
	}
	err = s.immutable.PutImmutable(ctx, descriptorKey(d.ObjectID), bytes.NewReader(intent), int64(len(intent)))
	if errors.Is(err, backend.ErrExists) {
		var existing Descriptor
		existing, err = s.loadDescriptor(ctx, d.ObjectID)
		if err == nil && existing != d {
			err = ErrConflict
		}
	}
	if err != nil {
		return err
	}
	protectedUntil, err := s.recordInventory(ctx, d, time.Now().UTC(), true)
	if err != nil {
		return err
	}
	err = s.immutable.PutImmutable(ctx, ObjectKey(d), bytes.NewReader(payload), int64(len(payload)))
	if errors.Is(err, backend.ErrExists) {
		buf := acquireTransferBuffer()
		err = s.verifyExisting(ctx, d, buf)
		releaseTransferBuffer(buf)
	}
	if err != nil {
		return err
	}
	if s.inventory != nil {
		floor := s.cfg.ProtectionTTL
		if floor > s.cfg.RequestTimeout {
			floor = s.cfg.RequestTimeout
		}
		if !protectedUntil.After(time.Now().UTC().Add(floor)) {
			_, err = s.recordInventory(ctx, d, time.Now().UTC(), true)
			if err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *Server) get(w http.ResponseWriter, r *http.Request, t Transfer) error {
	d, err := s.loadDescriptor(r.Context(), t.Descriptor.ObjectID)
	if err != nil {
		return err
	}
	if d != t.Descriptor {
		return ErrConflict
	}
	info, err := s.cfg.Backend.Stat(r.Context(), ObjectKey(d))
	if err != nil {
		return err
	}
	if info.Size != d.EncodedSize {
		return ErrIntegrity
	}
	body, err := s.cfg.Backend.Get(r.Context(), ObjectKey(d))
	if err != nil {
		return err
	}
	defer body.Close()
	meta, _ := encodeHeader(d)
	w.Header().Set(DescriptorHeader, meta)
	w.Header().Set(NodeHeader, s.cfg.NodeID)
	w.Header().Set(StorageHeader, s.cfg.StorageIncarnation)
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", fmt.Sprint(d.EncodedSize))
	w.Header().Set("Content-Encoding", "identity")
	if s.cfg.SignResponse != nil {
		if err = s.cfg.SignResponse(r, Read, t, w.Header()); err != nil {
			return err
		}
	}
	s.gets.Add(1)
	buf := acquireTransferBuffer()
	defer releaseTransferBuffer(buf)
	n, err := io.CopyBuffer(w, io.LimitReader(contextReader{r.Context(), body}, d.EncodedSize), buf)
	s.readBytes.Add(uint64(n))
	if err != nil || n != d.EncodedSize {
		// Headers/body may already have been sent. Abort rather than append a
		// JSON/HTTP error to an incomplete object response.
		panic(http.ErrAbortHandler)
	}
	return nil
}

func (s *Server) loadDescriptor(ctx context.Context, id string) (Descriptor, error) {
	var d Descriptor
	r, err := s.cfg.Backend.Get(ctx, descriptorKey(id))
	if err != nil {
		return d, err
	}
	defer r.Close()
	b, err := io.ReadAll(io.LimitReader(r, maxMetadataBytes+1))
	if err != nil {
		return d, err
	}
	if len(b) > maxMetadataBytes {
		return d, ErrIntegrity
	}
	if json.Unmarshal(b, &d) != nil || d.ObjectID != id || d.Validate(s.cfg.MaxObjectBytes) != nil {
		return d, ErrIntegrity
	}
	return d, nil
}

func (s *Server) verifyExisting(ctx context.Context, d Descriptor, buf []byte) error {
	r, err := s.cfg.Backend.Get(ctx, ObjectKey(d))
	if err != nil {
		return err
	}
	defer r.Close()
	h := xxh3.New()
	n, err := io.CopyBuffer(h, io.LimitReader(contextReader{ctx, r}, d.EncodedSize+1), buf)
	if err != nil {
		return err
	}
	if n != d.EncodedSize || hashSum(h) != d.EncodedHash {
		return ErrConflict
	}
	return nil
}

func hashSum(h *xxh3.Hasher) string { b := h.Sum128().Bytes(); return hex.EncodeToString(b[:]) }

type contextReader struct {
	ctx context.Context
	r   io.Reader
}

func (r contextReader) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.r.Read(p)
}

func writeError(w http.ResponseWriter, err error) {
	status := http.StatusInternalServerError
	switch {
	case errors.Is(err, ErrInvalid):
		status = http.StatusBadRequest
	case errors.Is(err, backend.ErrNotFound):
		status = http.StatusNotFound
	case errors.Is(err, ErrConflict):
		status = http.StatusConflict
	case errors.Is(err, ErrIntegrity):
		status = http.StatusUnprocessableEntity
	case errors.Is(err, context.Canceled):
		return
	case errors.Is(err, backend.ErrNotSupported):
		status = http.StatusNotImplemented
	}
	http.Error(w, http.StatusText(status), status)
}

var _ http.Handler = (*Server)(nil)
