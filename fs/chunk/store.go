package chunk

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"sync/atomic"
	"time"

	"github.com/lfhy/compactfs/codec"
	"github.com/lfhy/compactfs/fs/backend"
	"github.com/lfhy/compactfs/fs/cache"
	"github.com/lfhy/compactfs/utils"
)

// Metrics is a cumulative snapshot of chunk-store activity. Durations are in
// nanoseconds so callers can calculate throughput without depending on a
// particular presentation format.
type Metrics struct {
	PutOps                  int64
	PutBytes                int64
	PutNanos                int64
	PutErrors               int64
	EncodeOps               int64
	EncodeBytes             int64
	EncodeNanos             int64
	EncodeErrors            int64
	EncodeBufferAllocations int64
	EncodeBufferReuses      int64
	EncodeBufferPoolBytes   int64
	BackendStatOps          int64
	BackendStatNanos        int64
	BackendStatErrors       int64
	BackendPutOps           int64
	BackendPutBytes         int64
	BackendPutNanos         int64
	BackendPutErrors        int64
	BackendImportOps        int64
	BackendImportBytes      int64
	BackendImportNanos      int64
	BackendImportFallbacks  int64
	BackendRangeOps         int64
	BackendRangeBytes       int64
	BackendGetOps           int64
	BackendGetBytes         int64
	BackendGetNanos         int64
	BackendGetErrors        int64
	CacheGetOps             int64
	CacheGetBytes           int64
	CacheGetNanos           int64
	CacheGetErrors          int64
	CacheHits               int64
	CacheMisses             int64
	CachePutOps             int64
	CachePutBytes           int64
	CachePutNanos           int64
	CachePutErrors          int64
	DecodeOps               int64
	DecodeBytes             int64
	DecodeNanos             int64
	DecodeErrors            int64
}

type storeMetrics struct {
	putOps                  atomic.Int64
	putBytes                atomic.Int64
	putNanos                atomic.Int64
	putErrors               atomic.Int64
	encodeOps               atomic.Int64
	encodeBytes             atomic.Int64
	encodeNanos             atomic.Int64
	encodeErrors            atomic.Int64
	encodeBufferAllocations atomic.Int64
	encodeBufferReuses      atomic.Int64
	encodeBufferPoolBytes   atomic.Int64
	backendStatOps          atomic.Int64
	backendStatNanos        atomic.Int64
	backendStatErrors       atomic.Int64
	backendPutOps           atomic.Int64
	backendPutBytes         atomic.Int64
	backendPutNanos         atomic.Int64
	backendPutErrors        atomic.Int64
	backendImportOps        atomic.Int64
	backendImportBytes      atomic.Int64
	backendImportNanos      atomic.Int64
	backendImportFallbacks  atomic.Int64
	backendRangeOps         atomic.Int64
	backendRangeBytes       atomic.Int64
	backendGetOps           atomic.Int64
	backendGetBytes         atomic.Int64
	backendGetNanos         atomic.Int64
	backendGetErrors        atomic.Int64
	cacheGetOps             atomic.Int64
	cacheGetBytes           atomic.Int64
	cacheGetNanos           atomic.Int64
	cacheGetErrors          atomic.Int64
	cacheHits               atomic.Int64
	cacheMisses             atomic.Int64
	cachePutOps             atomic.Int64
	cachePutBytes           atomic.Int64
	cachePutNanos           atomic.Int64
	cachePutErrors          atomic.Int64
	decodeOps               atomic.Int64
	decodeBytes             atomic.Int64
	decodeNanos             atomic.Int64
	decodeErrors            atomic.Int64
}

func (m *storeMetrics) snapshot() Metrics {
	return Metrics{
		PutOps: m.putOps.Load(), PutBytes: m.putBytes.Load(), PutNanos: m.putNanos.Load(), PutErrors: m.putErrors.Load(),
		EncodeOps: m.encodeOps.Load(), EncodeBytes: m.encodeBytes.Load(), EncodeNanos: m.encodeNanos.Load(), EncodeErrors: m.encodeErrors.Load(),
		EncodeBufferAllocations: m.encodeBufferAllocations.Load(), EncodeBufferReuses: m.encodeBufferReuses.Load(), EncodeBufferPoolBytes: m.encodeBufferPoolBytes.Load(),
		BackendStatOps: m.backendStatOps.Load(), BackendStatNanos: m.backendStatNanos.Load(), BackendStatErrors: m.backendStatErrors.Load(),
		BackendPutOps: m.backendPutOps.Load(), BackendPutBytes: m.backendPutBytes.Load(), BackendPutNanos: m.backendPutNanos.Load(), BackendPutErrors: m.backendPutErrors.Load(),
		BackendImportOps: m.backendImportOps.Load(), BackendImportBytes: m.backendImportBytes.Load(), BackendImportNanos: m.backendImportNanos.Load(), BackendImportFallbacks: m.backendImportFallbacks.Load(),
		BackendRangeOps: m.backendRangeOps.Load(), BackendRangeBytes: m.backendRangeBytes.Load(),
		BackendGetOps: m.backendGetOps.Load(), BackendGetBytes: m.backendGetBytes.Load(), BackendGetNanos: m.backendGetNanos.Load(), BackendGetErrors: m.backendGetErrors.Load(),
		CacheGetOps: m.cacheGetOps.Load(), CacheGetBytes: m.cacheGetBytes.Load(), CacheGetNanos: m.cacheGetNanos.Load(), CacheGetErrors: m.cacheGetErrors.Load(),
		CacheHits: m.cacheHits.Load(), CacheMisses: m.cacheMisses.Load(),
		CachePutOps: m.cachePutOps.Load(), CachePutBytes: m.cachePutBytes.Load(), CachePutNanos: m.cachePutNanos.Load(), CachePutErrors: m.cachePutErrors.Load(),
		DecodeOps: m.decodeOps.Load(), DecodeBytes: m.decodeBytes.Load(), DecodeNanos: m.decodeNanos.Load(), DecodeErrors: m.decodeErrors.Load(),
	}
}

// Store owns immutable compressed chunks and performs content-addressed
// deduplication. The hash is always over raw bytes, so codec changes do not
// silently alias incompatible data.
type Store struct {
	// Admission owns one complete top-level upload, including all CDC leaves and
	// retries. Put, PutFile and PutFileWithHash share the same admission boundary.
	Admission      func(context.Context) (func(), error)
	encodedBuffers encodedBufferPool
	Backend        backend.Backend
	// Chunking is immutable while the store is serving requests. Core validates
	// and fixes it in the volume format before starting any worker.
	Chunking ChunkingOptions
	Codec    codec.Codec
	Fallback codec.Codec
	Cache    *cache.Cache
	// SkipWriteCache avoids storing a second encoded copy when a durable raw
	// writeback cache already owns newly written data. Backend reads may still
	// populate Cache for objects whose raw copy has been evicted.
	SkipWriteCache bool
	// Decoders contains codecs that may be referenced by existing chunk
	// metadata even when Codec has since changed. Built-in gzip and zstd
	// decoders are supplied automatically; this map is for application codecs.
	Decoders map[string]codec.Codec
	// MaxAttempts is the total number of attempts for one immutable chunk. A
	// value below two disables retries. The filesystem config supplies a
	// bounded default for asynchronous write-back.
	MaxAttempts int
	// RetryBackoff is the delay before the second attempt. Each subsequent
	// delay doubles and is capped at one second.
	RetryBackoff time.Duration
	metrics      storeMetrics
}

// CheckCodec reports whether this store can decode a persisted ref name. The
// check includes caller-provided decoders and the frozen built-in registry; it
// deliberately does not substitute the current primary encoder.
func (s *Store) CheckCodec(name string) error {
	if s == nil || s.Codec == nil {
		return errors.New("chunk store codec is required")
	}
	if s.Decoders != nil && s.Decoders[name] != nil {
		return nil
	}
	if name != "" && s.Fallback != nil && s.Fallback.Name() == name && s.Codec.Name() != name {
		return nil
	}
	if _, known := CanonicalCodec(name); known {
		return nil
	}
	return fmt.Errorf("%w %q", ErrUnknownCodec, name)
}

// Metrics returns a lock-free cumulative activity snapshot for this store.
func (s *Store) Metrics() Metrics {
	if s == nil {
		return Metrics{}
	}
	return s.metrics.snapshot()
}

func (s *Store) Put(ctx context.Context, raw []byte) (Ref, error) {
	return s.put(ctx, raw, nil, "")
}

// ErrChecksumMismatch means staged bytes no longer match their content address.
var ErrChecksumMismatch = errors.New("chunk checksum mismatch")

func (s *Store) put(ctx context.Context, raw []byte, source *os.File, expectedHash string) (Ref, error) {
	if s != nil && s.Admission != nil {
		release, err := s.Admission(ctx)
		if err != nil {
			return Ref{}, err
		}
		defer release()
	}
	if s != nil && (s.Chunking.Mode == FastCDC || s.Chunking.Mode == "cdc") && len(raw) > 0 {
		return s.putContent(ctx, raw, source, expectedHash)
	}
	return s.putLeaf(ctx, raw, source, expectedHash)
}

func (s *Store) putLeaf(ctx context.Context, raw []byte, source *os.File, expectedHash string) (Ref, error) {
	if s == nil || s.Backend == nil || s.Codec == nil {
		return Ref{}, errors.New("chunk store backend and codec are required")
	}
	started := time.Now()
	s.metrics.putOps.Add(1)
	s.metrics.putBytes.Add(int64(len(raw)))
	defer func() { s.metrics.putNanos.Add(time.Since(started).Nanoseconds()) }()
	if err := ctx.Err(); err != nil {
		s.metrics.putErrors.Add(1)
		return Ref{}, err
	}
	// Immutable input only needs one hash across all encoding/upload retries.
	// Verify staged data before publishing any backend or encoded-cache object.
	hash := Hash(raw)
	if expectedHash != "" && hash != expectedHash {
		s.metrics.putErrors.Add(1)
		return Ref{}, fmt.Errorf("%w: expected %s, got %s", ErrChecksumMismatch, expectedHash, hash)
	}
	attempts := s.MaxAttempts
	if attempts <= 0 {
		attempts = 1
	}
	var lastErr error
	for attempt := 0; attempt < attempts; attempt++ {
		ref, err := s.putOnce(ctx, raw, source, hash)
		if err == nil {
			return ref, nil
		}
		lastErr = err
		if attempt+1 >= attempts || !retryable(ctx, err) {
			break
		}
		if err := waitRetry(ctx, s.RetryBackoff, attempt); err != nil {
			return Ref{}, err
		}
	}
	s.metrics.putErrors.Add(1)
	return Ref{}, lastErr
}

func (s *Store) putOnce(ctx context.Context, raw []byte, source *os.File, hash string) (Ref, error) {
	key, err := Key(hash)
	if err != nil {
		return Ref{}, err
	}
	statStarted := time.Now()
	s.metrics.backendStatOps.Add(1)
	object, statErr := s.Backend.Stat(ctx, key)
	s.metrics.backendStatNanos.Add(time.Since(statStarted).Nanoseconds())
	if statErr == nil {
		storedCodec, detectErr := s.existingCodec(ctx, key, object.Size, int64(len(raw)))
		if detectErr != nil {
			return Ref{}, detectErr
		}
		return Ref{Hash: hash, RawSize: int64(len(raw)), StoredSize: object.Size, Codec: storedCodec}, nil
	} else if !errors.Is(statErr, backend.ErrNotFound) {
		s.metrics.backendStatErrors.Add(1)
		return Ref{}, statErr
	}
	data, storedCodec := raw, "raw"
	storedSize := int64(len(raw))
	objectSource := source
	switch s.Codec.(type) {
	case codec.Raw, *codec.Raw:
		// No encoder, prediction, RPC, or duplicate full-chunk buffer. Backend
		// Put consumes this slice synchronously; the caller retains ownership.
	default:
		result, resultErr := s.tryFileResult(ctx, raw, source)
		if resultErr != nil && (s.Fallback == nil || !retryable(ctx, resultErr)) {
			return Ref{}, resultErr
		}
		if result != nil {
			defer result.Close()
			stats := result.Stats
			if stats.RawSize != int64(len(raw)) || stats.StoredSize < 0 || stats.Name == "" {
				return Ref{}, errors.New("invalid encoded file metadata")
			}
			if stats.Name == "raw" {
				if stats.StoredSize != int64(len(raw)) {
					return Ref{}, errors.New("invalid raw file result")
				}
			} else {
				if result.File == nil {
					return Ref{}, errors.New("encoded result file is missing")
				}
				info, err := result.File.Stat()
				if err != nil || !info.Mode().IsRegular() || info.Size() != stats.StoredSize {
					return Ref{}, errors.New("encoded result file size mismatch")
				}
				if stats.StoredSize < int64(len(raw)) {
					storedCodec, storedSize, objectSource = stats.Name, stats.StoredSize, result.File
					data = nil
					if s.Cache != nil && !s.SkipWriteCache {
						mapped, release, err := utils.FileBytes(result.File, int(storedSize))
						if err != nil {
							return Ref{}, err
						}
						defer release()
						data = mapped
					}
				}
			}
			break
		}
		compressed := s.getEncodedBuffer()
		defer s.putEncodedBuffer(compressed)
		s.metrics.encodeOps.Add(1)
		s.metrics.encodeBytes.Add(int64(len(raw)))
		encodeStarted := time.Now()
		var stats codec.Stats
		var err error
		if resultErr != nil {
			stats, err = s.Fallback.Encode(ctx, raw, compressed)
		} else if encoder, ok := s.Codec.(codec.FileEncoder); ok && source != nil {
			stats, err = encoder.EncodeFile(ctx, source, compressed)
		} else {
			stats, err = s.Codec.Encode(ctx, raw, compressed)
		}
		s.metrics.encodeNanos.Add(time.Since(encodeStarted).Nanoseconds())
		if resultErr == nil && err != nil && s.Fallback != nil && retryable(ctx, err) {
			s.metrics.encodeErrors.Add(1)
			compressed.Reset()
			s.metrics.encodeOps.Add(1)
			s.metrics.encodeBytes.Add(int64(len(raw)))
			encodeStarted = time.Now()
			stats, err = s.Fallback.Encode(ctx, raw, compressed)
			s.metrics.encodeNanos.Add(time.Since(encodeStarted).Nanoseconds())
		}
		if err != nil {
			s.metrics.encodeErrors.Add(1)
			return Ref{}, fmt.Errorf("encode chunk %s: %w", hash, err)
		}
		data = compressed.Bytes()
		storedCodec = stats.Name
		if storedCodec == "" {
			storedCodec = s.Codec.Name()
		}
		if storedCodec == "raw" && compressed.Len() == 0 {
			if stats.RawSize != int64(len(raw)) || stats.StoredSize != int64(len(raw)) {
				return Ref{}, errors.New("invalid raw file encoder result")
			}
			data = raw
		} else if int64(len(data)) >= int64(len(raw)) {
			data = raw
			storedCodec = "raw"
		}
		if storedCodec != "raw" && stats.StoredSize != int64(len(data)) {
			return Ref{}, fmt.Errorf("codec size mismatch: stats=%d data=%d", stats.StoredSize, len(data))
		}
		storedSize = int64(len(data))
		if storedCodec != "raw" {
			objectSource = nil
		}
	}
	if s.Cache != nil && !s.SkipWriteCache {
		// This is the encoded object cache. Durable raw writeback, when enabled,
		// happens before Encode in the fs/writeback layers.
		s.metrics.cachePutOps.Add(1)
		s.metrics.cachePutBytes.Add(int64(len(data)))
		cacheStarted := time.Now()
		cacheErr := s.Cache.Put(ctx, hash, data)
		s.metrics.cachePutNanos.Add(time.Since(cacheStarted).Nanoseconds())
		if cacheErr != nil {
			s.metrics.cachePutErrors.Add(1)
		}
	}
	s.metrics.backendPutOps.Add(1)
	s.metrics.backendPutBytes.Add(storedSize)
	backendStarted := time.Now()
	imported := false
	if objectSource != nil {
		if importer, ok := s.Backend.(backend.FileImporter); ok {
			started := time.Now()
			err = importer.ImportFile(ctx, key, objectSource, storedSize)
			s.metrics.backendImportNanos.Add(time.Since(started).Nanoseconds())
			switch {
			case err == nil:
				imported = true
				s.metrics.backendImportOps.Add(1)
				s.metrics.backendImportBytes.Add(storedSize)
			case errors.Is(err, backend.ErrNotSupported):
				s.metrics.backendImportFallbacks.Add(1)
				err = nil
			}
		}
	}
	if !imported && err == nil {
		reader := func() io.Reader {
			if data != nil {
				return bytes.NewReader(data)
			}
			return io.NewSectionReader(objectSource, 0, storedSize)
		}
		if putter, ok := s.Backend.(backend.ImmutablePutter); ok {
			err = putter.PutImmutable(ctx, key, reader(), storedSize)
			if errors.Is(err, backend.ErrNotSupported) {
				err = s.Backend.Put(ctx, key, reader(), storedSize)
			}
		} else {
			err = s.Backend.Put(ctx, key, reader(), storedSize)
		}
	}
	s.metrics.backendPutNanos.Add(time.Since(backendStarted).Nanoseconds())
	if errors.Is(err, backend.ErrExists) {
		// Another writer may have won with another encoding. Preserve its
		// published inode and return the actual representation.
		object, statErr := s.Backend.Stat(ctx, key)
		if statErr != nil {
			return Ref{}, statErr
		}
		name, detectErr := s.existingCodec(ctx, key, object.Size, int64(len(raw)))
		if detectErr != nil {
			return Ref{}, detectErr
		}
		return Ref{Hash: hash, RawSize: int64(len(raw)), StoredSize: object.Size, Codec: name}, nil
	}
	if err != nil {
		s.metrics.backendPutErrors.Add(1)
		return Ref{}, fmt.Errorf("store chunk %s: %w", hash, err)
	}
	return Ref{Hash: hash, RawSize: int64(len(raw)), StoredSize: storedSize, Codec: storedCodec}, nil
}

func (s *Store) tryFileResult(ctx context.Context, raw []byte, source *os.File) (*codec.FileResult, error) {
	encoder, ok := s.Codec.(codec.FileResultEncoder)
	if !ok || source == nil {
		return nil, nil
	}
	started := time.Now()
	result, err := encoder.EncodeFileResult(ctx, source)
	if errors.Is(err, codec.ErrUnavailable) {
		if result != nil {
			_ = result.Close()
		}
		return nil, nil
	}
	s.metrics.encodeOps.Add(1)
	s.metrics.encodeBytes.Add(int64(len(raw)))
	s.metrics.encodeNanos.Add(time.Since(started).Nanoseconds())
	if err != nil {
		if result != nil {
			_ = result.Close()
		}
		s.metrics.encodeErrors.Add(1)
		return nil, fmt.Errorf("encode file result: %w", err)
	}
	if result == nil {
		return nil, errors.New("file encoder returned no result")
	}
	return result, nil
}

func retryable(ctx context.Context, err error) bool {
	if err == nil || ctx.Err() != nil {
		return false
	}
	return !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded)
}

func waitRetry(ctx context.Context, backoff time.Duration, attempt int) error {
	if backoff <= 0 {
		backoff = 50 * time.Millisecond
	}
	if attempt > 0 {
		for i := 0; i < attempt && backoff < time.Second; i++ {
			backoff *= 2
		}
	}
	if backoff > time.Second {
		backoff = time.Second
	}
	timer := time.NewTimer(backoff)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *Store) Get(ctx context.Context, ref Ref, dst io.Writer) error {
	if s == nil || s.Backend == nil || s.Codec == nil {
		return errors.New("chunk store backend and codec are required")
	}
	if ref.Codec == CDCCodec {
		return s.getContent(ctx, ref, dst)
	}
	if ref.Manifest != "" {
		return errors.New("leaf chunk has unexpected manifest")
	}
	if err := s.CheckCodec(ref.Codec); err != nil {
		return err
	}
	key, err := Key(ref.Hash)
	if err != nil {
		return err
	}
	if s.Cache != nil {
		s.metrics.cacheGetOps.Add(1)
		started := time.Now()
		file, hit, cacheErr := s.Cache.Open(ctx, ref.Hash)
		s.metrics.cacheGetNanos.Add(time.Since(started).Nanoseconds())
		if cacheErr != nil {
			s.metrics.cacheGetErrors.Add(1)
		} else if hit {
			s.metrics.cacheHits.Add(1)
			counted := &readCountingWriter{dst: dst}
			size, decodeErr := s.readObject(ctx, ref, file, counted, false)
			_ = file.Close()
			s.metrics.cacheGetBytes.Add(size)
			if decodeErr == nil {
				return nil
			}
			_ = s.Cache.Remove(ref.Hash)
			// A failed destination may have consumed bytes: falling back then would
			// duplicate output. Corrupt cached inputs that publish no bytes can retry.
			if counted.n != 0 {
				return decodeErr
			}
		} else {
			s.metrics.cacheMisses.Add(1)
		}
	}
	s.metrics.backendGetOps.Add(1)
	started := time.Now()
	reader, err := s.Backend.Get(ctx, key)
	s.metrics.backendGetNanos.Add(time.Since(started).Nanoseconds())
	if err != nil {
		s.metrics.backendGetErrors.Add(1)
		return err
	}
	defer reader.Close()
	size, err := s.readObject(ctx, ref, reader, dst, true)
	s.metrics.backendGetBytes.Add(size)
	return err
}

type readCountingWriter struct {
	dst io.Writer
	n   int64
}

func (w *readCountingWriter) Write(data []byte) (int, error) {
	n, err := w.dst.Write(data)
	w.n += int64(n)
	return n, err
}

func (s *Store) readObject(ctx context.Context, ref Ref, source io.Reader, dst io.Writer, fill bool) (int64, error) {
	decoder, err := s.decoder(ref.Codec)
	if err != nil {
		return 0, err
	}
	raw := IsRawCodec(ref.Codec)
	if raw && s.Cache == nil && ref.RawSize >= 0 && ref.StoredSize == ref.RawSize {
		if output, ok := dst.(*bytes.Buffer); ok && ref.RawSize <= int64(output.Available()) {
			if _, file := source.(*os.File); !file {
				size, err := readRawBuffer(ctx, source, output, int(ref.RawSize))
				if err != nil && fill {
					s.metrics.backendGetErrors.Add(1)
				}
				return size, err
			}
		}
	}
	if !raw {
		if file, ok := source.(*os.File); ok {
			if fd, ok := decoder.(codec.FileDecoder); ok {
				info, err := file.Stat()
				if err != nil {
					return 0, err
				}
				started := time.Now()
				err = fd.DecodeFile(ctx, file, ref.RawSize, dst)
				if !errors.Is(err, codec.ErrUnavailable) {
					s.metrics.decodeOps.Add(1)
					s.metrics.decodeBytes.Add(info.Size())
					s.metrics.decodeNanos.Add(time.Since(started).Nanoseconds())
					if err != nil {
						s.metrics.decodeErrors.Add(1)
					} else if fill && s.Cache != nil {
						encoded, release, mapErr := utils.FileBytes(file, int(info.Size()))
						if mapErr == nil {
							s.fillReadCache(ctx, ref.Hash, bytes.NewReader(encoded), info.Size())
							release()
						} else {
							s.metrics.cachePutErrors.Add(1)
						}
					}
					return info.Size(), err
				}
			}
		}
	}
	var data []byte
	release := func() {}
	if file, ok := source.(*os.File); ok {
		info, statErr := file.Stat()
		if statErr != nil {
			return 0, statErr
		}
		if info.Size() < 0 || info.Size() > int64(^uint(0)>>1) {
			return 0, errors.New("invalid object file size")
		}
		data, release, err = utils.FileBytes(file, int(info.Size()))
	} else {
		data, err = io.ReadAll(source)
	}
	if err == nil {
		defer release()
	}
	if err != nil {
		if fill {
			s.metrics.backendGetErrors.Add(1)
		}
		return int64(len(data)), err
	}
	if fill && s.Cache != nil {
		s.fillReadCache(ctx, ref.Hash, bytes.NewReader(data), int64(len(data)))
	}
	if raw {
		_, err = io.Copy(dst, bytes.NewReader(data))
		return int64(len(data)), err
	}
	s.metrics.decodeOps.Add(1)
	s.metrics.decodeBytes.Add(int64(len(data)))
	started := time.Now()
	err = decoder.Decode(ctx, bytes.NewReader(data), dst)
	s.metrics.decodeNanos.Add(time.Since(started).Nanoseconds())
	if err != nil {
		s.metrics.decodeErrors.Add(1)
	}
	return int64(len(data)), err
}

func (s *Store) fillReadCache(ctx context.Context, hash string, source io.Reader, size int64) {
	s.metrics.cachePutOps.Add(1)
	s.metrics.cachePutBytes.Add(size)
	started := time.Now()
	err := s.Cache.PutReader(ctx, hash, source, size)
	s.metrics.cachePutNanos.Add(time.Since(started).Nanoseconds())
	if err != nil {
		s.metrics.cachePutErrors.Add(1)
	}
}

func (s *Store) decoder(name string) (codec.Codec, error) {
	if s.Decoders != nil {
		if decoder := s.Decoders[name]; decoder != nil {
			return decoder, nil
		}
	}
	if name != "" && s.Fallback != nil && s.Fallback.Name() == name && s.Codec.Name() != name {
		return s.Fallback, nil
	}
	canonical, known := CanonicalCodec(name)
	if !known {
		return nil, fmt.Errorf("%w %q", ErrUnknownCodec, name)
	}
	switch canonical {
	case "raw":
		return codec.Raw{}, nil
	case "gzip":
		decoder, err := codec.NewGzip(0)
		if err != nil {
			return nil, err
		}
		return decoder, nil
	case "zstd":
		decoder, err := codec.NewZstd(0)
		if err != nil {
			return nil, err
		}
		return decoder, nil
	case "lz4":
		return codec.LZ4{}, nil
	case "minlz":
		return &codec.MinLZ{}, nil
	default:
		return nil, fmt.Errorf("%w %q", ErrUnknownCodec, name)
	}
}

// existingCodec identifies an object found by its raw-content hash. The
// raw objects are identified by the invariant that compression is never kept
// when it is not smaller; compressed objects are identified by frame magic for
// deduplication. An unrecognized compressed frame is rejected rather than
// decoded with the currently selected codec.
func (s *Store) existingCodec(ctx context.Context, key string, storedSize, rawSize int64) (string, error) {
	if storedSize >= rawSize {
		return "raw", nil
	}
	r, err := s.Backend.Get(ctx, key)
	if err != nil {
		return "", fmt.Errorf("detect stored codec %s: %w", key, err)
	}
	defer r.Close()
	var prefix [10]byte
	n, readErr := io.ReadFull(r, prefix[:])
	if n >= 2 && prefix[0] == 0x1f && prefix[1] == 0x8b {
		return "gzip", nil
	}
	if n >= 4 && bytes.Equal(prefix[:4], []byte{0x28, 0xb5, 0x2f, 0xfd}) {
		return "zstd", nil
	}
	if n >= 4 && bytes.Equal(prefix[:4], []byte{4, 0x22, 0x4d, 0x18}) {
		return "lz4", nil
	}
	if n == len(prefix) && bytes.Equal(prefix[:9], []byte{0xff, 6, 0, 0, 'M', 'i', 'n', 'L', 'z'}) && prefix[9]&0xc0 == 0 && prefix[9]&15 <= 13 {
		return "minlz", nil
	}
	if readErr != nil && !errors.Is(readErr, io.EOF) && !errors.Is(readErr, io.ErrUnexpectedEOF) {
		return "", fmt.Errorf("detect stored codec %s: %w", key, readErr)
	}
	return "", fmt.Errorf("%w: unrecognized stored frame for %s", ErrUnknownCodec, key)
}
