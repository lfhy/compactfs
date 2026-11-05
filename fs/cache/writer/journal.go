package writer

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"

	"github.com/lfhy/compactfs/utils"
)

const journalHeaderSize = 32
const journalFrameSize = 8
const journalMagic = "CPFSHJ01"

var ErrJournalFull = errors.New("history journal checkpoint required")
var journalCRC = crc32.MakeTable(crc32.Castagnoli)

// Journal is an append-only, bounded local write-ahead file owned by a Store.
// Append copies bytes into the OS; Sync establishes power-loss durability.
// Callers reserve capacity before changing memory, then append or release it.
// A successful Reset atomically installs a new epoch, after its consumer has
// durably committed both data and its epoch marker elsewhere.
type Journal struct {
	mu       sync.Mutex
	file     *os.File
	path     string
	id       [16]byte
	capacity int64
	used     int64
	reserved int64
	dirty    bool
	err      error
	small    [4096]byte
}

// OpenJournal shares the raw store's exclusive owner lock. The caller must
// close the journal before closing Store. A partial final frame is discarded;
// corruption in a complete frame is an error, never silently skipped.
func (s *Store) OpenJournal(capacity int64) (*Journal, error) {
	if capacity < journalHeaderSize+journalFrameSize {
		return nil, errors.New("history journal capacity is too small")
	}
	j := &Journal{path: filepath.Join(s.root, ".history-journal"), capacity: capacity}
	file, err := os.OpenFile(j.path, os.O_RDWR|os.O_CREATE, 0o600)
	if err != nil {
		return nil, err
	}
	j.file = file
	info, err := file.Stat()
	if err == nil && info.Size() == 0 {
		err = j.resetLocked()
	} else if err == nil {
		var header [journalHeaderSize]byte
		_, err = file.ReadAt(header[:], 0)
		if err == nil && (string(header[:8]) != journalMagic || binary.LittleEndian.Uint32(header[28:]) != crc32.Checksum(header[:28], journalCRC)) {
			err = errors.New("invalid history journal header")
		}
		copy(j.id[:], header[8:24])
		j.used = journalHeaderSize
		if err == nil {
			err = j.scanLocked(context.Background(), info.Size(), true, nil)
		}
	}
	if err != nil {
		_ = j.file.Close()
		return nil, err
	}
	return j, nil
}

func (j *Journal) ID() [16]byte { j.mu.Lock(); defer j.mu.Unlock(); return j.id }
func (j *Journal) Bytes() int64 { j.mu.Lock(); defer j.mu.Unlock(); return j.used }
func (j *Journal) Empty() bool  { return j.Bytes() == journalHeaderSize }

// Reserve includes frame overhead. A failed reservation has no side effects.
func (j *Journal) Reserve(payload int64) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.err != nil {
		return j.err
	}
	n := payload + journalFrameSize
	if payload <= 0 || payload > int64(^uint32(0)) || n > j.capacity-j.used-j.reserved {
		return ErrJournalFull
	}
	j.reserved += n
	return nil
}

func (j *Journal) Release(payload int64) {
	j.mu.Lock()
	j.reserved -= payload + journalFrameSize
	j.mu.Unlock()
}

// Append consumes one reservation of exactly the combined payload size.
// Slices need only stay valid until Append returns, avoiding a Go heap copy
// of the request's data. A write failure poisons this journal until reopen.
func (j *Journal) Append(parts ...[]byte) error {
	var reserved int64
	for _, p := range parts {
		reserved += int64(len(p))
	}
	return j.AppendReserved(reserved, parts...)
}

// AppendReserved consumes a prior reservation even if encoding reduced the
// payload. Actual bytes must not exceed the original reserved payload size.
func (j *Journal) AppendReserved(reserved int64, parts ...[]byte) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	var length int64
	var sum uint32
	for _, p := range parts {
		length += int64(len(p))
		sum = crc32.Update(sum, journalCRC, p)
	}
	if reserved < length || reserved+journalFrameSize > j.reserved {
		return errors.New("history journal append lacks reservation")
	}
	j.reserved -= reserved + journalFrameSize
	if j.err != nil {
		return j.err
	}
	var header [journalFrameSize]byte
	binary.LittleEndian.PutUint32(header[:4], uint32(length))
	binary.LittleEndian.PutUint32(header[4:], sum)
	offset := j.used
	if length+journalFrameSize <= int64(len(j.small)) {
		buffer := j.small[:int(length)+journalFrameSize]
		copy(buffer, header[:])
		i := journalFrameSize
		for _, p := range parts {
			i += copy(buffer[i:], p)
		}
		n, err := j.file.WriteAt(buffer, offset)
		if err == nil && n != len(buffer) {
			err = io.ErrShortWrite
		}
		if err != nil {
			j.err = err
			return err
		}
		j.used, j.dirty = offset+int64(n), true
		return nil
	}
	for _, p := range append([][]byte{header[:]}, parts...) {
		n, err := j.file.WriteAt(p, offset)
		if err == nil && n != len(p) {
			err = io.ErrShortWrite
		}
		if err != nil {
			j.err = err
			return err
		}
		offset += int64(n)
	}
	j.used, j.dirty = offset, true
	return nil
}

// Scan holds the journal lock; visit must not reenter Journal or retain data.
func (j *Journal) Scan(ctx context.Context, visit func([]byte) error) error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.err != nil {
		return j.err
	}
	return j.scanLocked(ctx, j.used, false, visit)
}

func (j *Journal) scanLocked(ctx context.Context, end int64, recoverTail bool, visit func([]byte) error) error {
	offset := int64(journalHeaderSize)
	var buffer []byte
	for offset < end {
		if err := ctx.Err(); err != nil {
			return err
		}
		var header [journalFrameSize]byte
		_, err := j.file.ReadAt(header[:], offset)
		length := int64(binary.LittleEndian.Uint32(header[:4]))
		if err != nil || length > end-offset-journalFrameSize {
			if !recoverTail {
				return io.ErrUnexpectedEOF
			}
			if err := j.file.Truncate(offset); err != nil {
				return err
			}
			j.dirty = true
			break
		}
		if length == 0 || length > j.capacity-journalHeaderSize-journalFrameSize {
			return errors.New("invalid history journal frame size")
		}
		if int64(cap(buffer)) < length {
			buffer = make([]byte, int(length))
		} else {
			buffer = buffer[:int(length)]
		}
		if _, err := j.file.ReadAt(buffer, offset+journalFrameSize); err != nil {
			return err
		}
		if crc32.Checksum(buffer, journalCRC) != binary.LittleEndian.Uint32(header[4:]) {
			return errors.New("history journal checksum mismatch")
		}
		if visit != nil {
			if err := visit(buffer); err != nil {
				return err
			}
		}
		offset += journalFrameSize + length
	}
	if recoverTail {
		j.used = offset
	}
	return nil
}

func (j *Journal) Sync() error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.err != nil {
		return j.err
	}
	if !j.dirty {
		return nil
	}
	if err := j.file.Sync(); err != nil {
		j.err = err
		return err
	}
	j.dirty = false
	return nil
}

func (j *Journal) Reset() error {
	j.mu.Lock()
	defer j.mu.Unlock()
	if j.err != nil {
		return j.err
	}
	if j.reserved != 0 {
		return errors.New("history journal reset has in-flight reservations")
	}
	err := j.resetLocked()
	if err != nil {
		j.err = err
	}
	return err
}

func (j *Journal) resetLocked() error {
	var header [journalHeaderSize]byte
	copy(header[:], journalMagic)
	if _, err := rand.Read(header[8:24]); err != nil {
		return err
	}
	binary.LittleEndian.PutUint32(header[28:], crc32.Checksum(header[:28], journalCRC))
	file, err := os.CreateTemp(filepath.Dir(j.path), ".history-next-*")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	defer func() {
		if file != nil {
			_ = file.Close()
		}
	}()
	if _, err := file.Write(header[:]); err != nil {
		return err
	}
	if err := file.Sync(); err != nil {
		return err
	}
	if err := os.Rename(file.Name(), j.path); err != nil {
		return err
	}
	if err := utils.SyncDir(filepath.Dir(j.path)); err != nil {
		return err
	}
	old := j.file
	j.file, file = file, nil
	copy(j.id[:], header[8:24])
	j.used, j.dirty = journalHeaderSize, false
	return old.Close()
}

func (j *Journal) Close() error {
	err := j.Sync()
	j.mu.Lock()
	defer j.mu.Unlock()
	return errors.Join(err, j.file.Close())
}
