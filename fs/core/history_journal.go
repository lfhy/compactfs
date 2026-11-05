package core

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"sync"
	"syscall"
	"time"

	"github.com/lfhy/compactfs/fs/cache/writer"
	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/meta"
	"github.com/minio/minlz"
)

const journalWriteHeader = 53
const maxJournalWrites = 256
const maxJournalFiles = 256

var errJournalFallback = errors.New("history image requires backend mode")

type journalFile struct {
	baseBytes int64
	patches   int64
}
type historyJournal struct {
	log           *writer.Journal
	mu            sync.Mutex
	files         map[uint64]*journalFile
	writes        int
	metadataBytes int64
	limit         int64
	lastWrite     time.Time
	cancel        context.CancelFunc
	done          chan struct{}
	ready         bool
	failed        bool
	rawBytes      int64
	codec         string
	encodeBuffer  []byte
	checkpoints   int64
	checkpointNS  int64
	backendNS     int64
	packNS        int64
	metadataNS    int64
	resetNS       int64
}

// HistoryIOStats separates local log space and work from backend chunk metrics.
type HistoryIOStats struct {
	Mode                string `json:"mode"`
	JournalCodec        string `json:"journal_codec,omitempty"`
	JournalBytes        int64  `json:"journal_bytes"`
	JournalLogicalBytes int64  `json:"journal_logical_bytes"`
	JournalLimit        int64  `json:"journal_limit"`
	BufferedWrites      int    `json:"buffered_writes"`
	EncodeBufferBytes   int    `json:"encode_buffer_bytes"`
	Checkpoints         int64  `json:"checkpoints"`
	CheckpointNanos     int64  `json:"checkpoint_nanos"`
	BackendWaitNanos    int64  `json:"backend_wait_nanos"`
	PackNanos           int64  `json:"pack_nanos"`
	MetadataNanos       int64  `json:"metadata_nanos"`
	ResetNanos          int64  `json:"reset_nanos"`
}

func (f *FileSystem) historyIOStats() *HistoryIOStats {
	if f.history == nil {
		return nil
	}
	s := &HistoryIOStats{Mode: "backend"}
	if j := f.history.journal; j != nil {
		j.mu.Lock()
		s.Mode, s.JournalCodec = "journal", j.codec
		if s.JournalCodec == "" {
			s.JournalCodec = "minlz"
		}
		s.JournalLogicalBytes, s.JournalLimit, s.BufferedWrites = j.rawBytes+32, j.limit, j.writes
		s.EncodeBufferBytes, s.Checkpoints = cap(j.encodeBuffer), j.checkpoints
		s.CheckpointNanos, s.BackendWaitNanos = j.checkpointNS, j.backendNS
		s.PackNanos, s.MetadataNanos, s.ResetNanos = j.packNS, j.metadataNS, j.resetNS
		j.mu.Unlock()
		s.JournalBytes = j.log.Bytes()
	}
	return s
}

func (f *FileSystem) startHistoryJournal(config *HistoryConfig) error {
	ctx := context.Background()
	active, found, err := f.namespace.Store().ActiveHistoryJournal(ctx)
	if err != nil {
		return err
	}
	if config == nil || config.Mode != "journal" {
		if found {
			return errors.New("unconsumed history journal: enable history mode journal with the original writeback cache")
		}
		return nil
	}
	limit := config.JournalBytes
	if limit == 0 {
		limit = 64 << 20
	}
	log, err := f.staging.OpenJournal(limit)
	if err != nil {
		return err
	}
	j := &historyJournal{log: log, files: make(map[uint64]*journalFile), limit: limit, done: make(chan struct{})}
	j.codec = config.JournalCodec
	f.history.journal = j
	// A journal in a replacement/empty cache cannot recover an active epoch.
	if found && log.ID() != active {
		return errors.New("history journal does not match metadata; restore the original writeback cache")
	}
	if !log.Empty() || found {
		if err := f.recoverHistoryJournal(ctx); err != nil {
			return fmt.Errorf("recover history journal: %w", err)
		}
	}
	j.ready = true
	ctx, j.cancel = context.WithCancel(context.Background())
	go func() {
		defer close(j.done)
		ticker := time.NewTicker(50 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if err := j.log.Sync(); err != nil {
					f.diag.error(LogEntry{Kind: "history", Operation: "journal-sync"}, err)
				}
				j.mu.Lock()
				idle := j.writes > 0 && time.Since(j.lastWrite) > time.Second
				j.mu.Unlock()
				if idle {
					checkpoint, cancel := context.WithTimeout(ctx, 30*time.Second)
					if err := f.syncHistoryJournal(checkpoint, true); err != nil && ctx.Err() == nil {
						f.diag.error(LogEntry{Kind: "history", Operation: "checkpoint"}, err)
					}
					cancel()
				}
			}
		}
	}()
	return nil
}

func (h *Handle) writeJournalHistory(ctx context.Context, data []byte, off int64) error {
	if len(data) == 0 {
		return nil
	}
	if off < 0 || off > math.MaxInt64-int64(len(data)) {
		return syscall.EFBIG
	}
	f := h.fs
	for {
		unlock := f.lockHistory(h.inode)
		err := h.appendJournalWrite(ctx, data, off)
		unlock()
		if errors.Is(err, errJournalFallback) {
			// Keep the checkpoint and fallback mutation under one gate. A new
			// journal write between them would otherwise redo an older state
			// over the already-confirmed backend fallback after a crash.
			f.history.topology.Lock()
			err = f.checkpointHistoryJournalLocked(ctx)
			if err == nil {
				err = h.writeBackendHistoryLocked(ctx, data, off)
			}
			f.history.topology.Unlock()
			return err
		}
		if !errors.Is(err, writer.ErrJournalFull) {
			return err
		}
		if err := f.syncHistoryJournal(ctx, true); err != nil {
			return err
		}
	}
}

func (h *Handle) appendJournalWrite(ctx context.Context, data []byte, off int64) error {
	f, j := h.fs, h.fs.history.journal
	j.mu.Lock()
	if err := ctx.Err(); err != nil {
		j.mu.Unlock()
		return err
	}
	file := j.files[h.inode]
	if j.failed || j.writes >= maxJournalWrites || (file == nil && len(j.files) >= maxJournalFiles) {
		j.mu.Unlock()
		return writer.ErrJournalFull
	}
	payload := int64(journalWriteHeader + len(data))
	if payload+16 > j.limit-32 {
		j.mu.Unlock()
		return errJournalFallback
	}
	if j.rawBytes+payload+8 > j.limit-32 {
		j.mu.Unlock()
		return writer.ErrJournalFull
	}
	if file == nil {
		v, err := f.historyImage(ctx, h.inode, "checkpoint", "", 0, 0)
		if err != nil {
			j.mu.Unlock()
			return err
		}
		v.ID, v.Time = 1, time.Now().UTC() // local base, never an allocated version ID
		base, err := v.MarshalBinary()
		if err != nil {
			j.mu.Unlock()
			return err
		}
		base = append([]byte{1}, base...)
		if int64(len(base))+payload+16 > j.limit-32 || int64(len(base))+256 > min(int64(8<<20), f.history.retention.MaxBytes) {
			j.mu.Unlock()
			return errJournalFallback
		}
		if j.rawBytes+int64(len(base))+payload+16 > j.limit-32 {
			j.mu.Unlock()
			return writer.ErrJournalFull
		}
		if err := j.log.Reserve(int64(len(base))); err != nil {
			j.mu.Unlock()
			return err
		}
		if err := j.log.Reserve(payload); err != nil {
			j.log.Release(int64(len(base)))
			j.mu.Unlock()
			return err
		}
		if len(j.files) == 0 {
			if err := f.namespace.Store().BeginHistoryJournal(ctx, j.log.ID()); err != nil {
				j.log.Release(payload)
				j.log.Release(int64(len(base)))
				j.mu.Unlock()
				return err
			}
		}
		if err := j.log.Append(base); err != nil {
			j.log.Release(payload)
			j.mu.Unlock()
			return err
		}
		file = &journalFile{baseBytes: int64(len(base))}
		j.files[h.inode] = file
		j.rawBytes += int64(len(base)) + 8
	} else {
		if err := j.log.Reserve(payload); err != nil {
			j.mu.Unlock()
			return err
		}
	}
	// Bound the temporary version manifests as well as raw journal bytes.
	refBytes := int64(256)
	if f.chunks.Chunking.Mode == chunk.FastCDC {
		parts := min(chunk.MaxParts, f.splitter.Size/f.chunks.Chunking.MinSize)
		refBytes += int64(parts) * 64
	}
	estimate := file.baseBytes + 256 + file.patches*refBytes
	if j.metadataBytes+estimate > min(int64(8<<20), f.history.retention.MaxBytes) {
		j.log.Release(payload)
		j.mu.Unlock()
		return writer.ErrJournalFull
	}
	j.metadataBytes += estimate
	j.writes++
	file.patches += int64((len(data)+f.splitter.Size-1)/f.splitter.Size + 1)
	j.rawBytes += payload + 8
	j.mu.Unlock()
	old, err := f.Attr(h.inode)
	if err != nil {
		j.mu.Lock()
		j.failed = true
		j.mu.Unlock()
		j.log.Release(payload)
		return err
	}
	when := time.Now().UTC()
	if err := h.writeBuffered(ctx, data, off); err != nil {
		j.mu.Lock()
		j.failed = true
		j.mu.Unlock()
		j.log.Release(payload)
		return err
	}
	current, err := f.Attr(h.inode)
	if err != nil {
		j.mu.Lock()
		j.failed = true
		j.mu.Unlock()
		j.log.Release(payload)
		return err
	}
	var header [journalWriteHeader]byte
	header[0] = 2
	for i, value := range []uint64{h.inode, uint64(off), uint64(old.Size), uint64(old.ModTime.UnixNano()), uint64(current.ModTime.UnixNano()), uint64(when.UnixNano())} {
		binary.LittleEndian.PutUint64(header[1+8*i:], value)
	}
	binary.LittleEndian.PutUint32(header[49:], uint32(len(data)))
	j.mu.Lock()
	defer j.mu.Unlock()
	stored := data
	if j.codec != "raw" && len(data) >= 256 {
		length := minlz.MaxEncodedLen(len(data))
		if length > 0 {
			if cap(j.encodeBuffer) < length {
				j.encodeBuffer = make([]byte, length)
			}
			if encoded := minlz.TryEncode(j.encodeBuffer, data, minlz.LevelSuperFast); len(encoded) > 0 && len(encoded) < len(data) {
				stored, header[0] = encoded, 3
			}
		}
	}
	if err := j.log.AppendReserved(payload, header[:], stored); err != nil {
		return err
	}
	j.lastWrite = time.Now()
	return nil
}

type journalWrite struct {
	inode                   uint64
	offset, oldSize, length int64
	oldTime, newTime, when  time.Time
	data                    []byte // borrowed only during Scan callback
	patches                 []meta.HistoryPatch
}

func journalWriteInfo(data []byte, limit int64) (journalWrite, error) {
	var w journalWrite
	if len(data) < journalWriteHeader || (data[0] != 2 && data[0] != 3) {
		return w, errors.New("invalid history journal write")
	}
	rawLength := int64(binary.LittleEndian.Uint32(data[49:]))
	if rawLength <= 0 || rawLength > limit-journalWriteHeader {
		return w, errors.New("invalid history journal decoded length")
	}
	w.inode = binary.LittleEndian.Uint64(data[1:])
	w.offset = int64(binary.LittleEndian.Uint64(data[9:]))
	w.oldSize = int64(binary.LittleEndian.Uint64(data[17:]))
	w.length = rawLength
	w.oldTime = time.Unix(0, int64(binary.LittleEndian.Uint64(data[25:]))).UTC()
	w.newTime = time.Unix(0, int64(binary.LittleEndian.Uint64(data[33:]))).UTC()
	w.when = time.Unix(0, int64(binary.LittleEndian.Uint64(data[41:]))).UTC()
	w.data = data[journalWriteHeader:]
	if data[0] == 3 {
		ok, n, err := minlz.IsMinLZ(w.data)
		if err != nil || !ok || int64(n) != rawLength {
			return w, errors.New("invalid minlz journal length")
		}
	} else if int64(len(w.data)) != rawLength {
		return w, errors.New("invalid raw journal length")
	}
	if w.inode <= 1 || w.oldSize < 0 || w.offset < 0 || w.offset > math.MaxInt64-rawLength {
		return w, errors.New("invalid history journal range")
	}
	return w, nil
}

func decodeJournalWrite(data, decoded []byte, limit int64) (journalWrite, error) {
	w, err := journalWriteInfo(data, limit)
	if err == nil && data[0] == 3 {
		w.data, err = minlz.Decode(decoded, w.data)
	}
	return w, err
}

func decodeJournalBase(data []byte) (meta.HistoryVersion, error) {
	var v meta.HistoryVersion
	if len(data) == 0 || data[0] != 1 {
		return v, errors.New("invalid history journal base")
	}
	if err := v.UnmarshalBinary(data[1:]); err != nil {
		return v, err
	}
	if len(v.Patches) != 0 || v.Entry.Kind != meta.KindFile {
		return v, errors.New("journal base must be a backend file image")
	}
	return v, nil
}

func (f *FileSystem) recoverHistoryJournal(ctx context.Context) error {
	j := f.history.journal
	committed, err := f.namespace.Store().HistoryJournalCommitted(ctx, j.log.ID())
	if err != nil {
		return err
	}
	if committed {
		return j.log.Reset()
	}
	bases := make(map[uint64]meta.HistoryVersion)
	// Restore a known base before redo, so a partially published unconfirmed
	// write cannot leave a longer size or stale bytes beyond the last record.
	if err := j.log.Scan(ctx, func(data []byte) error {
		if len(data) == 0 || data[0] != 1 {
			return nil
		}
		v, err := decodeJournalBase(data)
		if err != nil {
			return err
		}
		if err := f.validateHistoryVersion(v); err != nil {
			return err
		}
		if _, duplicate := bases[v.Entry.Inode]; duplicate || len(bases) >= maxJournalFiles {
			return errors.New("duplicate or excessive journal bases")
		}
		old, err := f.namespace.Get(v.Entry.Inode)
		if err != nil {
			return err
		}
		if old.Parent != v.Entry.Parent || old.Name != v.Entry.Name {
			return errors.New("journal inode path changed before checkpoint")
		}
		if err := f.namespace.Update(ctx, v.Entry); err != nil {
			return err
		}
		for _, ref := range old.Chunks {
			f.retireStaged(ref)
		}
		bases[v.Entry.Inode] = v
		return nil
	}); err != nil {
		return err
	}
	f.quota.Reconcile(f.namespace.Snapshot())
	lastTimes := make(map[uint64]time.Time)
	var decoded []byte
	if err := j.log.Scan(ctx, func(data []byte) error {
		if len(data) > 0 && data[0] == 1 {
			return nil
		}
		w, err := decodeJournalWrite(data, decoded, j.limit)
		if err != nil {
			return err
		}
		if data[0] == 3 {
			decoded = w.data
		}
		if _, exists := bases[w.inode]; !exists {
			return errors.New("journal write has no base")
		}
		if err := (&Handle{fs: f, inode: w.inode}).writeBuffered(ctx, w.data, w.offset); err != nil {
			return err
		}
		state := f.stagedFile(w.inode)
		state.mu.Lock()
		state.modTime = w.newTime
		state.mu.Unlock()
		lastTimes[w.inode] = w.newTime
		return nil
	}); err != nil {
		return err
	}
	if err := f.syncBackendData(ctx); err != nil {
		return err
	}
	for inode, modTime := range lastTimes {
		if _, err := f.namespace.Modify(ctx, inode, func(e *meta.Entry) error { e.ModTime = modTime; return nil }); err != nil {
			return err
		}
	}
	return f.checkpointHistoryJournalLocked(ctx)
}

func (f *FileSystem) syncHistoryJournal(ctx context.Context, backend bool) error {
	if f.history == nil || f.history.journal == nil {
		return nil
	}
	f.history.topology.Lock()
	defer f.history.topology.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if backend {
		return f.checkpointHistoryJournalLocked(ctx)
	}
	if err := f.history.journal.log.Sync(); err != nil {
		return err
	}
	return f.syncHistoryMetadata(ctx)
}

// checkpointHistoryJournalLocked runs under the exclusive topology gate. It
// drains final current windows once, packs all deltas into full-size objects,
// atomically commits versions+epoch, and only then releases local journal space.
func (f *FileSystem) checkpointHistoryJournalLocked(ctx context.Context) error {
	if f.history == nil || f.history.journal == nil {
		return nil
	}
	j := f.history.journal
	started := time.Now()
	if err := j.log.Sync(); err != nil {
		return err
	}
	backendStarted := time.Now()
	if err := f.syncBackendData(ctx); err != nil {
		return err
	}
	backendNS := time.Since(backendStarted).Nanoseconds()
	if j.log.Empty() {
		_, active, err := f.namespace.Store().ActiveHistoryJournal(ctx)
		if err != nil || !active {
			return err
		}
	}
	committed, err := f.namespace.Store().HistoryJournalCommitted(ctx, j.log.ID())
	if err != nil {
		return err
	}
	var packNS, metadataNS int64
	if !committed {
		packStarted := time.Now()
		versions, err := f.packHistoryJournal(ctx)
		if err != nil {
			return err
		}
		// Each version is independent. Drop superseded records within this
		// epoch before publishing, according to the configured per-inode limit.
		counts := make(map[uint64]int)
		keep := make([]meta.HistoryVersion, 0, len(versions))
		for i := len(versions) - 1; i >= 0; i-- {
			v := versions[i]
			if counts[v.Entry.Inode] < f.history.retention.MaxVersions {
				keep = append(keep, v)
				counts[v.Entry.Inode]++
			}
		}
		for i, k := 0, len(keep)-1; i < k; i, k = i+1, k-1 {
			keep[i], keep[k] = keep[k], keep[i]
		}
		packNS = time.Since(packStarted).Nanoseconds()
		metadataStarted := time.Now()
		if err := f.namespace.Store().RecordHistoryJournal(ctx, j.log.ID(), keep, f.history.retention); err != nil {
			return err
		}
		metadataNS = time.Since(metadataStarted).Nanoseconds()
	}
	resetStarted := time.Now()
	if err := j.log.Reset(); err != nil {
		return err
	}
	j.mu.Lock()
	j.files = make(map[uint64]*journalFile)
	j.writes, j.metadataBytes = 0, 0
	j.rawBytes = 0
	j.checkpoints++
	j.checkpointNS += time.Since(started).Nanoseconds()
	j.backendNS += backendNS
	j.packNS += packNS
	j.metadataNS += metadataNS
	j.resetNS += time.Since(resetStarted).Nanoseconds()
	j.failed = false
	j.mu.Unlock()
	return nil
}

func (f *FileSystem) packHistoryJournal(ctx context.Context) ([]meta.HistoryVersion, error) {
	j := f.history.journal
	bases := make(map[uint64]meta.HistoryVersion)
	// Only an entire append-only epoch may borrow final windows. A later
	// overwrite would otherwise replace bytes needed by an earlier preimage.
	appendOnly := make(map[uint64]bool)
	var decoded []byte
	if err := j.log.Scan(ctx, func(data []byte) error {
		if len(data) > 0 && data[0] == 1 {
			v, err := decodeJournalBase(data)
			if err != nil {
				return err
			}
			if _, exists := bases[v.Entry.Inode]; exists || len(bases) >= maxJournalFiles {
				return errors.New("invalid journal base count")
			}
			bases[v.Entry.Inode], appendOnly[v.Entry.Inode] = v, true
			return nil
		}
		w, err := journalWriteInfo(data, j.limit)
		if err != nil {
			return err
		}
		if _, exists := bases[w.inode]; !exists {
			return errors.New("invalid journal write sequence")
		}
		appendOnly[w.inode] = appendOnly[w.inode] && w.offset == w.oldSize
		return nil
	}); err != nil {
		return nil, err
	}
	final := make(map[uint64]meta.Entry)
	for inode, eligible := range appendOnly {
		if eligible {
			entry, err := f.namespace.Get(inode)
			if err != nil {
				return nil, err
			}
			final[inode] = entry
		}
	}
	// A single verified raw window is enough even across unaligned epochs.
	// Prefer retained raw cache over decoding the backend copy.
	var cached chunk.Ref
	var current []byte
	var windowBuffer []byte
	var comparisonBuffer []byte
	borrow := func(w journalWrite, entry meta.Entry, compressed bool) ([]meta.HistoryPatch, error) {
		if compressed && w.offset%int64(f.splitter.Size)+w.length > int64(f.splitter.Size) {
			return nil, nil // decode once for writes spanning several windows
		}
		var patches []meta.HistoryPatch
		for consumed := 0; int64(consumed) < w.length; {
			offset := w.offset + int64(consumed)
			index, within := int(offset/int64(f.splitter.Size)), offset%int64(f.splitter.Size)
			if index >= len(entry.Chunks) {
				return nil, nil // incomplete/failed mutation: retain the log payload
			}
			ref := entry.Chunks[index]
			count := min(w.length-int64(consumed), int64(f.splitter.Size)-within)
			if ref.Hash == "" || ref.Codec == chunk.StagedCodec || within+count > ref.RawSize {
				return nil, nil
			}
			if ref != cached {
				var err error
				current, windowBuffer, err = f.readHistoryWindow(ctx, ref, windowBuffer)
				if err != nil {
					return nil, err
				}
				if int64(len(current)) != ref.RawSize || chunk.Hash(current) != ref.Hash {
					return nil, chunk.ErrChecksumMismatch
				}
				cached = ref
			}
			if compressed {
				// Re-encoding a verified existing range is much cheaper than
				// expanding very repetitive journal data. Equal encoded bytes
				// prove the same plaintext. Other valid encodings fall back to
				// decode-and-compare; correctness never needs determinism.
				length := minlz.MaxEncodedLen(int(count))
				if length <= 0 {
					return nil, nil
				}
				if cap(comparisonBuffer) < length {
					comparisonBuffer = make([]byte, length)
				}
				encoded := minlz.TryEncode(comparisonBuffer, current[within:within+count], minlz.LevelSuperFast)
				if len(encoded) == 0 || !bytes.Equal(encoded, w.data) {
					return nil, nil
				}
			} else if !bytes.Equal(current[within:within+count], w.data[consumed:consumed+int(count)]) {
				return nil, nil
			}
			patches = append(patches, meta.HistoryPatch{Offset: offset, DataOffset: within, Length: count, Ref: ref})
			consumed += int(count)
		}
		return patches, nil
	}
	var writes []journalWrite
	pack := make([]byte, 0, f.splitter.Size)
	type patchIndex struct{ write, patch int }
	var pending []patchIndex
	flush := func() error {
		if len(pack) == 0 {
			return nil
		}
		ref, err := f.chunks.Put(ctx, pack)
		if err != nil {
			return err
		}
		for _, p := range pending {
			writes[p.write].patches[p.patch].Ref = ref
		}
		pack, pending = pack[:0], pending[:0]
		return nil
	}
	err := j.log.Scan(ctx, func(data []byte) error {
		if len(data) > 0 && data[0] == 1 {
			return nil
		}
		w, err := journalWriteInfo(data, j.limit)
		if err != nil {
			return err
		}
		if _, exists := bases[w.inode]; !exists || len(writes) >= maxJournalWrites {
			return errors.New("invalid journal write sequence")
		}
		if entry, eligible := final[w.inode]; eligible {
			patches, err := borrow(w, entry, data[0] == 3)
			if err != nil {
				return err
			}
			if len(patches) != 0 {
				w.patches, w.data = patches, nil
				writes = append(writes, w)
				return nil
			}
		}
		if data[0] == 3 {
			w.data, err = minlz.Decode(decoded, w.data)
			if err != nil {
				return err
			}
			decoded = w.data
			if entry, eligible := final[w.inode]; eligible {
				patches, err := borrow(w, entry, false)
				if err != nil {
					return err
				}
				if len(patches) != 0 {
					w.patches, w.data = patches, nil
					writes = append(writes, w)
					return nil
				}
			}
		}
		payload := w.data
		w.data = nil
		index := len(writes)
		writes = append(writes, w)
		var consumed int64
		for len(payload) > 0 {
			count := min(len(payload), cap(pack)-len(pack))
			patch := meta.HistoryPatch{Offset: w.offset + consumed, DataOffset: int64(len(pack)), Length: int64(count)}
			writes[index].patches = append(writes[index].patches, patch)
			pending = append(pending, patchIndex{index, len(writes[index].patches) - 1})
			pack = append(pack, payload[:count]...)
			consumed += int64(count)
			payload = payload[count:]
			if len(pack) == cap(pack) {
				if err := flush(); err != nil {
					return err
				}
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if err := flush(); err != nil {
		return nil, err
	}
	versions := make([]meta.HistoryVersion, 0, len(writes))
	for _, w := range writes {
		v := bases[w.inode]
		if v.Entry.Size != w.oldSize {
			return nil, errors.New("history journal preimage size mismatch")
		}
		v.Entry.Size, v.Entry.ModTime = w.oldSize, w.oldTime
		v.ID, v.Time, v.Operation, v.Offset, v.Length = 0, w.when, "write", w.offset, 0
		for _, patch := range w.patches {
			v.Length += patch.Length
		}
		v.Patches = append([]meta.HistoryPatch(nil), v.Patches...)
		versions = append(versions, v)
		v.Entry.Size = max(w.oldSize, w.offset+v.Length)
		v.Entry.ModTime = w.newTime
		v.Patches = append([]meta.HistoryPatch(nil), v.Patches...)
		for _, patch := range w.patches {
			if n := len(v.Patches); n > 0 && v.Patches[n-1].Ref == patch.Ref && v.Patches[n-1].Offset+v.Patches[n-1].Length == patch.Offset && v.Patches[n-1].DataOffset+v.Patches[n-1].Length == patch.DataOffset {
				v.Patches[n-1].Length += patch.Length
			} else {
				v.Patches = append(v.Patches, patch)
			}
		}
		bases[w.inode] = v
	}
	return versions, nil
}

// readHistoryWindow reuses an owned buffer for raw-cache reads. Backend decoded
// data may be shared, so it must never become that mutable buffer on the next
// window. The caller verifies the hash before borrowing any reference.
func (f *FileSystem) readHistoryWindow(ctx context.Context, ref chunk.Ref, buffer []byte) ([]byte, []byte, error) {
	if ref.RawSize <= 0 || ref.RawSize > int64(f.splitter.Size) {
		return nil, buffer, errors.New("invalid history raw window size")
	}
	file, found, err := f.staging.OpenChunk(ref.Hash)
	if err != nil {
		return nil, buffer, err
	}
	if !found {
		data, err := f.readBackendChunk(ctx, ref)
		return data, buffer, err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return nil, buffer, err
	}
	if info.Size() != ref.RawSize {
		return nil, buffer, errors.New("history raw window size mismatch")
	}
	if cap(buffer) < f.splitter.Size {
		buffer = make([]byte, f.splitter.Size)
	}
	data := buffer[:ref.RawSize]
	_, err = file.ReadAt(data, 0)
	return data, buffer, err
}

func (f *FileSystem) stopHistoryJournal() error {
	if f.history == nil || f.history.journal == nil {
		return nil
	}
	j := f.history.journal
	if j.cancel != nil {
		j.cancel()
		<-j.done
	}
	if !j.ready {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	return f.syncHistoryJournal(ctx, true)
}
