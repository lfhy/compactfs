package metadata

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"github.com/lfhy/compactfs/utils"
)

const (
	logMagic       = "CPLG"
	logVersion     = byte(1)
	opPut          = byte(1)
	opDelete       = byte(2)
	opBatch        = byte(3)
	logHeaderBytes = 20 // magic, version, op, bucket length, key length, value length
)

type SyncPolicy uint8

const (
	SyncAlways SyncPolicy = iota + 1
	SyncInterval
	SyncNever
)

type LogOptions struct {
	Mode           os.FileMode
	SyncPolicy     SyncPolicy
	SyncInterval   time.Duration
	StrictRecovery bool
}

// LogEngine is an append-only metadata engine. Transactions append one
// checksummed binary batch to a sequential log and update an in-memory index.
// Recovery replays complete batches and truncates an incomplete tail left by a
// crash, so a partially written multi-key transaction is never published.
type LogEngine struct {
	mu          sync.RWMutex
	file        *os.File
	path        string
	data        map[string]map[string][]byte
	policy      SyncPolicy
	interval    time.Duration
	lastSync    time.Time
	dirDirty    bool
	closed      bool
	recoverTail bool
}

func OpenLog(path string, options LogOptions) (*LogEngine, error) {
	if options.Mode == 0 {
		options.Mode = 0o600
	}
	if options.SyncPolicy == 0 {
		options.SyncPolicy = SyncInterval
	}
	if options.SyncInterval <= 0 {
		options.SyncInterval = 50 * time.Millisecond
	}
	if err := utils.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, fmt.Errorf("create metadata directory: %w", err)
	}
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, options.Mode)
	if err != nil {
		return nil, fmt.Errorf("open metadata log: %w", err)
	}
	engine := &LogEngine{
		file:        file,
		path:        path,
		data:        make(map[string]map[string][]byte),
		policy:      options.SyncPolicy,
		interval:    options.SyncInterval,
		recoverTail: !options.StrictRecovery,
	}
	if err := engine.replay(); err != nil {
		_ = file.Close()
		return nil, err
	}
	if err := utils.SyncDir(filepath.Dir(path)); err != nil {
		_ = file.Close()
		return nil, err
	}
	engine.lastSync = time.Now()
	return engine, nil
}

func (e *LogEngine) View(ctx context.Context, fn func(ReadTx) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	e.mu.RLock()
	defer e.mu.RUnlock()
	if e.closed {
		return errors.New("metadata log is closed")
	}
	return fn(logReadTx{data: e.data})
}

func (e *LogEngine) Update(ctx context.Context, fn func(Tx) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return errors.New("metadata log is closed")
	}
	tx := newLogTx(e.data)
	if err := fn(tx); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(tx.ops) == 0 {
		return nil
	}
	start, err := e.file.Seek(0, io.SeekEnd)
	if err != nil {
		return err
	}
	record, err := encodeRecord(logOp{op: opBatch, batch: tx.ops})
	if err != nil {
		return err
	}
	if _, err := e.file.Write(record); err != nil {
		_ = e.rollback(start)
		return fmt.Errorf("append metadata record: %w", err)
	}
	if e.shouldSync() {
		if err := e.syncLocked(); err != nil {
			_ = e.rollback(start)
			return fmt.Errorf("sync metadata log: %w", err)
		}
		e.lastSync = time.Now()
	}
	for _, op := range tx.ops {
		e.apply(op)
	}
	return nil
}

func (e *LogEngine) Sync(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return errors.New("metadata log is closed")
	}
	if err := e.syncLocked(); err != nil {
		return err
	}
	e.lastSync = time.Now()
	return nil
}

// Compact rewrites only the current key/value state into a new log. Callers
// can run CompactAsync from a maintenance goroutine; normal updates are
// briefly serialized while the active log is swapped.
func (e *LogEngine) Compact(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return errors.New("metadata log is closed")
	}
	tmpPath := e.path + ".compact"
	tmp, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_TRUNC|os.O_RDWR, 0o600)
	if err != nil {
		return fmt.Errorf("create compacted metadata log: %w", err)
	}
	removeTmp := true
	defer func() {
		_ = tmp.Close()
		if removeTmp {
			_ = os.Remove(tmpPath)
		}
	}()
	var buckets []string
	for bucket := range e.data {
		buckets = append(buckets, bucket)
	}
	sort.Strings(buckets)
	for _, bucket := range buckets {
		var keys []string
		for key := range e.data[bucket] {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		for _, key := range keys {
			record, err := encodeRecord(logOp{op: opPut, bucket: []byte(bucket), key: []byte(key), value: e.data[bucket][key]})
			if err != nil {
				return err
			}
			if _, err := tmp.Write(record); err != nil {
				return err
			}
		}
	}
	if err := tmp.Sync(); err != nil {
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	replacement, err := os.OpenFile(tmpPath, os.O_RDWR|os.O_APPEND, 0o600)
	if err != nil {
		return err
	}
	if err := os.Rename(tmpPath, e.path); err != nil {
		_ = replacement.Close()
		return err
	}
	removeTmp = false
	previous := e.file
	e.file = replacement
	e.dirDirty = true
	syncErr := e.syncLocked()
	closeErr := previous.Close()
	if syncErr != nil {
		return syncErr
	}
	if closeErr != nil {
		return closeErr
	}
	e.lastSync = time.Now()
	return nil
}

func (e *LogEngine) CompactAsync(ctx context.Context) <-chan error {
	result := make(chan error, 1)
	go func() {
		result <- e.Compact(ctx)
		close(result)
	}()
	return result
}

func (e *LogEngine) Close() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closed {
		return nil
	}
	if err := e.syncLocked(); err != nil {
		return err
	}
	e.closed = true
	return e.file.Close()
}

func (e *LogEngine) syncLocked() error {
	if err := e.file.Sync(); err != nil {
		return err
	}
	if e.dirDirty {
		if err := utils.SyncDir(filepath.Dir(e.path)); err != nil {
			return err
		}
		e.dirDirty = false
	}
	return nil
}

func (e *LogEngine) shouldSync() bool {
	switch e.policy {
	case SyncAlways:
		return true
	case SyncNever:
		return false
	default:
		return time.Since(e.lastSync) >= e.interval
	}
}

func (e *LogEngine) rollback(offset int64) error {
	if err := e.file.Truncate(offset); err != nil {
		return err
	}
	_, err := e.file.Seek(0, io.SeekEnd)
	return err
}

func (e *LogEngine) apply(op logOp) {
	if op.op == opBatch {
		for _, item := range op.batch {
			e.apply(item)
		}
		return
	}
	bucket := string(op.bucket)
	if e.data[bucket] == nil {
		e.data[bucket] = make(map[string][]byte)
	}
	if op.op == opDelete {
		delete(e.data[bucket], string(op.key))
		return
	}
	e.data[bucket][string(op.key)] = append([]byte(nil), op.value...)
}

func (e *LogEngine) replay() error {
	if _, err := e.file.Seek(0, io.SeekStart); err != nil {
		return err
	}
	var offset int64
	for {
		op, next, err := readRecord(e.file, offset)
		if errors.Is(err, io.EOF) {
			break
		}
		if errors.Is(err, io.ErrUnexpectedEOF) {
			if !e.recoverTail {
				return fmt.Errorf("truncated metadata log at offset %d", offset)
			}
			if err := e.file.Truncate(offset); err != nil {
				return err
			}
			break
		}
		if err != nil {
			return fmt.Errorf("replay metadata log at offset %d: %w", offset, err)
		}
		e.apply(op)
		offset = next
	}
	_, err := e.file.Seek(0, io.SeekEnd)
	return err
}

type logOp struct {
	op     byte
	bucket []byte
	key    []byte
	value  []byte
	batch  []logOp
}

type logTx struct {
	base    map[string]map[string][]byte
	writes  map[string]map[string][]byte
	deletes map[string]map[string]struct{}
	ops     []logOp
}

func newLogTx(base map[string]map[string][]byte) *logTx {
	return &logTx{
		base:    base,
		writes:  make(map[string]map[string][]byte),
		deletes: make(map[string]map[string]struct{}),
	}
}

func (tx *logTx) Get(bucket, key []byte) ([]byte, error) {
	bucketName, keyName := string(bucket), string(key)
	if keys := tx.deletes[bucketName]; keys != nil {
		if _, deleted := keys[keyName]; deleted {
			return nil, ErrNotFound
		}
	}
	if values := tx.writes[bucketName]; values != nil {
		if value, ok := values[keyName]; ok {
			return append([]byte(nil), value...), nil
		}
	}
	value, ok := tx.base[bucketName][keyName]
	if !ok {
		return nil, ErrNotFound
	}
	return append([]byte(nil), value...), nil
}

func (tx *logTx) ForEach(bucket, prefix []byte, fn func(key, value []byte) error) error {
	bucketName := string(bucket)
	keys := make(map[string]struct{})
	for key := range tx.base[bucketName] {
		if len(prefix) == 0 || hasPrefix([]byte(key), prefix) {
			keys[key] = struct{}{}
		}
	}
	for key := range tx.writes[bucketName] {
		if len(prefix) == 0 || hasPrefix([]byte(key), prefix) {
			keys[key] = struct{}{}
		}
	}
	for key := range tx.deletes[bucketName] {
		delete(keys, key)
	}
	ordered := make([]string, 0, len(keys))
	for key := range keys {
		ordered = append(ordered, key)
	}
	sort.Strings(ordered)
	for _, key := range ordered {
		value, err := tx.Get(bucket, []byte(key))
		if err != nil {
			if errors.Is(err, ErrNotFound) {
				continue
			}
			return err
		}
		if err := fn([]byte(key), value); err != nil {
			return err
		}
	}
	return nil
}

func (tx *logTx) Put(bucket, key, value []byte) error {
	bucketName, keyName := string(bucket), string(key)
	if tx.writes[bucketName] == nil {
		tx.writes[bucketName] = make(map[string][]byte)
	}
	delete(tx.deletes[bucketName], keyName)
	tx.writes[bucketName][keyName] = append([]byte(nil), value...)
	tx.ops = append(tx.ops, logOp{op: opPut, bucket: append([]byte(nil), bucket...), key: append([]byte(nil), key...), value: append([]byte(nil), value...)})
	return nil
}

func (tx *logTx) Delete(bucket, key []byte) error {
	bucketName, keyName := string(bucket), string(key)
	if tx.deletes[bucketName] == nil {
		tx.deletes[bucketName] = make(map[string]struct{})
	}
	delete(tx.writes[bucketName], keyName)
	tx.deletes[bucketName][keyName] = struct{}{}
	tx.ops = append(tx.ops, logOp{op: opDelete, bucket: append([]byte(nil), bucket...), key: append([]byte(nil), key...)})
	return nil
}

func encodeRecord(op logOp) ([]byte, error) {
	if op.op == opBatch {
		if len(op.bucket) != 0 || len(op.key) != 0 {
			return nil, errors.New("metadata batch record cannot have a key")
		}
		value, err := encodeBatch(op.batch)
		if err != nil {
			return nil, err
		}
		op.value = value
	}
	if len(op.bucket) > int(^uint16(0)) || len(op.key) > int(^uint32(0)) {
		return nil, errors.New("metadata record key is too large")
	}
	if op.op != opPut && op.op != opDelete && op.op != opBatch {
		return nil, errors.New("unknown metadata log operation")
	}
	header := make([]byte, logHeaderBytes)
	copy(header[:4], logMagic)
	header[4] = logVersion
	header[5] = op.op
	binary.BigEndian.PutUint16(header[6:8], uint16(len(op.bucket)))
	binary.BigEndian.PutUint32(header[8:12], uint32(len(op.key)))
	binary.BigEndian.PutUint64(header[12:20], uint64(len(op.value)))
	payload := make([]byte, 0, len(op.bucket)+len(op.key)+len(op.value)+4)
	payload = append(payload, op.bucket...)
	payload = append(payload, op.key...)
	payload = append(payload, op.value...)
	checksum := crc32.ChecksumIEEE(append(append(append([]byte{}, header[4:]...), payload...), nil...))
	result := append(header, payload...)
	var crc [4]byte
	binary.BigEndian.PutUint32(crc[:], checksum)
	return append(result, crc[:]...), nil
}

func readRecord(r io.Reader, offset int64) (logOp, int64, error) {
	header := make([]byte, logHeaderBytes)
	if _, err := io.ReadFull(r, header); err != nil {
		return logOp{}, offset, err
	}
	if string(header[:4]) != logMagic || header[4] != logVersion {
		return logOp{}, offset, errors.New("invalid metadata log header")
	}
	bucketLen := int(binary.BigEndian.Uint16(header[6:8]))
	keyLen := int(binary.BigEndian.Uint32(header[8:12]))
	valueLen64 := binary.BigEndian.Uint64(header[12:20])
	if valueLen64 > uint64(int(^uint(0)>>1)) {
		return logOp{}, offset, errors.New("metadata record value is too large")
	}
	payloadLen := bucketLen + keyLen + int(valueLen64)
	payload := make([]byte, payloadLen+4)
	if _, err := io.ReadFull(r, payload); err != nil {
		return logOp{}, offset, err
	}
	checksum := crc32.ChecksumIEEE(append(append([]byte{}, header[4:]...), payload[:payloadLen]...))
	if binary.BigEndian.Uint32(payload[payloadLen:]) != checksum {
		return logOp{}, offset, errors.New("metadata log checksum mismatch")
	}
	if header[5] != opPut && header[5] != opDelete && header[5] != opBatch {
		return logOp{}, offset, errors.New("unknown metadata log operation")
	}
	op := logOp{op: header[5], bucket: append([]byte(nil), payload[:bucketLen]...), key: append([]byte(nil), payload[bucketLen:bucketLen+keyLen]...)}
	if valueLen64 > 0 {
		op.value = append([]byte(nil), payload[bucketLen+keyLen:payloadLen]...)
	}
	if op.op == opBatch {
		if bucketLen != 0 || keyLen != 0 {
			return logOp{}, offset, errors.New("metadata batch record has a key")
		}
		batch, err := decodeBatch(op.value)
		if err != nil {
			return logOp{}, offset, err
		}
		op.batch = batch
		op.value = nil
	}
	return op, offset + int64(logHeaderBytes+len(payload)), nil
}

func encodeBatch(ops []logOp) ([]byte, error) {
	if len(ops) == 0 {
		return nil, errors.New("metadata batch is empty")
	}
	data := appendUvarint(nil, uint64(len(ops)))
	for _, op := range ops {
		if op.op != opPut && op.op != opDelete {
			return nil, errors.New("metadata batch contains invalid operation")
		}
		if len(op.bucket) > int(^uint16(0)) || len(op.key) > int(^uint32(0)) {
			return nil, errors.New("metadata batch key is too large")
		}
		data = append(data, op.op)
		var length [14]byte
		binary.BigEndian.PutUint16(length[:2], uint16(len(op.bucket)))
		binary.BigEndian.PutUint32(length[2:6], uint32(len(op.key)))
		binary.BigEndian.PutUint64(length[6:14], uint64(len(op.value)))
		data = append(data, length[:]...)
		data = append(data, op.bucket...)
		data = append(data, op.key...)
		data = append(data, op.value...)
	}
	return data, nil
}

func decodeBatch(data []byte) ([]logOp, error) {
	count, n := binary.Uvarint(data)
	if n <= 0 || count == 0 {
		return nil, errors.New("invalid metadata batch count")
	}
	offset := n
	if count > uint64(len(data)) {
		return nil, errors.New("metadata batch count is too large")
	}
	ops := make([]logOp, 0, int(count))
	for index := uint64(0); index < count; index++ {
		if len(data)-offset < 15 {
			return nil, errors.New("truncated metadata batch operation")
		}
		opcode := data[offset]
		offset++
		bucketLen := int(binary.BigEndian.Uint16(data[offset : offset+2]))
		keyLen := int(binary.BigEndian.Uint32(data[offset+2 : offset+6]))
		valueLen64 := binary.BigEndian.Uint64(data[offset+6 : offset+14])
		offset += 14
		if valueLen64 > uint64(len(data)-offset) {
			return nil, errors.New("truncated metadata batch value")
		}
		valueLen := int(valueLen64)
		if bucketLen > len(data)-offset || keyLen > len(data)-offset-bucketLen || valueLen > len(data)-offset-bucketLen-keyLen {
			return nil, errors.New("invalid metadata batch lengths")
		}
		if opcode != opPut && opcode != opDelete {
			return nil, errors.New("unknown metadata batch operation")
		}
		op := logOp{op: opcode}
		op.bucket = append([]byte(nil), data[offset:offset+bucketLen]...)
		offset += bucketLen
		op.key = append([]byte(nil), data[offset:offset+keyLen]...)
		offset += keyLen
		op.value = append([]byte(nil), data[offset:offset+valueLen]...)
		offset += valueLen
		ops = append(ops, op)
	}
	if offset != len(data) {
		return nil, errors.New("trailing metadata batch bytes")
	}
	return ops, nil
}

type logReadTx struct{ data map[string]map[string][]byte }

func (tx logReadTx) Get(bucket, key []byte) ([]byte, error) {
	value, ok := tx.data[string(bucket)][string(key)]
	if !ok {
		return nil, ErrNotFound
	}
	return append([]byte(nil), value...), nil
}

func (tx logReadTx) ForEach(bucket, prefix []byte, fn func(key, value []byte) error) error {
	return (memoryReadTx{bucket: tx.data}).ForEach(bucket, prefix, fn)
}

var _ Engine = (*LogEngine)(nil)
var _ Syncer = (*LogEngine)(nil)
var _ Compactor = (*LogEngine)(nil)
