package meta

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
)

const (
	nativeFileName      = "native.wal"
	nativeMagic         = "CPFSNAT1"
	nativeVersion       = uint32(1)
	nativeHeaderSize    = 64
	nativeFrameSize     = 32
	nativeMaxKey        = 1 << 20
	nativeMaxValue      = 64 << 20
	nativeMaxPayload    = 128 << 20
	nativeMaxOperations = 1 << 20
)

var nativeCRC = crc32.MakeTable(crc32.Castagnoli)

// The header declares the entire checkpoint boundary. Unlike an unconfirmed
// WAL tail, an incomplete checkpoint can never be silently discarded.
func nativeHeader(checkpointEnd, checkpointRecords uint64) []byte {
	b := make([]byte, nativeHeaderSize)
	copy(b, nativeMagic)
	binary.BigEndian.PutUint32(b[8:12], nativeVersion)
	binary.BigEndian.PutUint32(b[12:16], nativeHeaderSize)
	binary.BigEndian.PutUint64(b[16:24], checkpointEnd)
	binary.BigEndian.PutUint64(b[24:32], checkpointRecords)
	binary.BigEndian.PutUint32(b[60:], crc32.Checksum(b[:60], nativeCRC))
	return b
}
func nativeReadHeader(file *os.File) (uint64, uint64, error) {
	b := make([]byte, nativeHeaderSize)
	if _, err := file.ReadAt(b, 0); err != nil {
		return 0, 0, fmt.Errorf("read native metadata header: %w", err)
	}
	if string(b[:8]) != nativeMagic || binary.BigEndian.Uint32(b[8:12]) != nativeVersion || binary.BigEndian.Uint32(b[12:16]) != nativeHeaderSize || binary.BigEndian.Uint32(b[60:]) != crc32.Checksum(b[:60], nativeCRC) || !bytes.Equal(b[32:60], make([]byte, 28)) {
		return 0, 0, errors.New("unknown or corrupt native metadata header")
	}
	end, count := binary.BigEndian.Uint64(b[16:24]), binary.BigEndian.Uint64(b[24:32])
	if end < nativeHeaderSize || end > uint64(^uint64(0)>>1) || (count == 0) != (end == nativeHeaderSize) || count > (end-nativeHeaderSize)/nativeFrameSize {
		return 0, 0, errors.New("invalid native checkpoint boundary")
	}
	return end, count, nil
}

// Detection is read-only and never creates a lock/file in an unrelated directory.
func isNativeDirectory(directory string) (bool, error) {
	info, err := os.Lstat(filepath.Join(directory, nativeFileName))
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !info.Mode().IsRegular() {
		return false, errors.New("native metadata WAL is not a regular file")
	}
	file, err := os.Open(filepath.Join(directory, nativeFileName))
	if err != nil {
		return false, err
	}
	defer file.Close()
	_, _, err = nativeReadHeader(file)
	return err == nil, err
}

func nativeEncodeFrame(seq uint64, ops []nativeMutation) ([]byte, error) {
	if seq == 0 || len(ops) == 0 || len(ops) > nativeMaxOperations {
		return nil, errors.New("invalid native transaction sequence/count")
	}
	size := 4
	for _, op := range ops {
		if _, err := nativeKeyBoundary(op.key); err != nil {
			return nil, err
		}
		if len(op.value) > nativeMaxValue || (op.remove && len(op.value) != 0) {
			return nil, errors.New("invalid native transaction value")
		}
		if size > nativeMaxPayload-13-len(op.key)-len(op.value) {
			return nil, errors.New("native transaction exceeds 128 MiB")
		}
		size += 13 + len(op.key) + len(op.value)
	}
	frame := make([]byte, nativeFrameSize+size)
	copy(frame[:4], "NTX1")
	binary.BigEndian.PutUint32(frame[4:8], nativeVersion)
	binary.BigEndian.PutUint64(frame[8:16], uint64(size))
	binary.BigEndian.PutUint64(frame[16:24], seq)
	binary.BigEndian.PutUint32(frame[24:28], crc32.Checksum(frame[:24], nativeCRC))
	payload := frame[nativeFrameSize:]
	binary.BigEndian.PutUint32(payload[:4], uint32(len(ops)))
	offset := 4
	for _, op := range ops {
		payload[offset] = 1
		if op.remove {
			payload[offset] = 2
		}
		binary.BigEndian.PutUint32(payload[offset+1:offset+5], uint32(len(op.key)))
		binary.BigEndian.PutUint64(payload[offset+5:offset+13], uint64(len(op.value)))
		offset += 13
		offset += copy(payload[offset:], op.key)
		offset += copy(payload[offset:], op.value)
	}
	binary.BigEndian.PutUint32(frame[28:32], crc32.Checksum(payload, nativeCRC))
	return frame, nil
}

func nativeDecodePayload(payload []byte) ([]nativeMutation, error) {
	if len(payload) < 4 {
		return nil, errors.New("truncated native transaction count")
	}
	count := uint64(binary.BigEndian.Uint32(payload[:4]))
	if count == 0 || count > nativeMaxOperations || count > uint64((len(payload)-4)/16) {
		return nil, errors.New("invalid native transaction operation count")
	}
	ops := make([]nativeMutation, 0, int(count))
	offset := 4
	for i := uint64(0); i < count; i++ {
		if len(payload)-offset < 13 {
			return nil, errors.New("truncated native transaction operation")
		}
		opcode := payload[offset]
		keyLen := uint64(binary.BigEndian.Uint32(payload[offset+1 : offset+5]))
		valueLen := binary.BigEndian.Uint64(payload[offset+5 : offset+13])
		offset += 13
		if (opcode != 1 && opcode != 2) || keyLen < 3 || keyLen > 65535+2+nativeMaxKey || valueLen > nativeMaxValue || keyLen > uint64(len(payload)-offset) || valueLen > uint64(len(payload)-offset)-keyLen || (opcode == 2 && valueLen != 0) {
			return nil, errors.New("invalid native transaction lengths/opcode")
		}
		key := string(payload[offset : offset+int(keyLen)])
		offset += int(keyLen)
		if _, err := nativeKeyBoundary(key); err != nil {
			return nil, err
		}
		value := bytes.Clone(payload[offset : offset+int(valueLen)])
		offset += int(valueLen)
		ops = append(ops, nativeMutation{key: key, value: value, remove: opcode == 2})
	}
	if offset != len(payload) {
		return nil, errors.New("trailing native transaction bytes")
	}
	return ops, nil
}

func nativeReplay(file *os.File) (*nativeNode, uint64, error) {
	return nativeReplayMode(file, true)
}

func nativeReplayReadOnly(file *os.File) (*nativeNode, uint64, error) {
	return nativeReplayMode(file, false)
}

func nativeReplayMode(file *os.File, truncateTail bool) (*nativeNode, uint64, error) {
	checkpointEnd, checkpointCount, err := nativeReadHeader(file)
	if err != nil {
		return nil, 0, err
	}
	info, err := file.Stat()
	if err != nil {
		return nil, 0, err
	}
	if uint64(info.Size()) < checkpointEnd {
		return nil, 0, errors.New("truncated native checkpoint")
	}
	var root *nativeNode
	// Open has not published an engine or started readers. One private owner
	// may reuse paths across every verified frame; it never escapes this replay.
	var owner nativeTreeOwner
	var seq uint64
	offset := int64(nativeHeaderSize)
	checkpointSeen := checkpointEnd == nativeHeaderSize
	for offset < info.Size() {
		remaining := info.Size() - offset
		if remaining < nativeFrameSize {
			if uint64(offset) < checkpointEnd {
				return nil, 0, errors.New("truncated native checkpoint frame")
			}
			if !truncateTail {
				return nil, 0, fmt.Errorf("incomplete native transaction tail at %d", offset)
			}
			if err := file.Truncate(offset); err != nil {
				return nil, 0, err
			}
			break
		}
		header := make([]byte, nativeFrameSize)
		if _, err := file.ReadAt(header, offset); err != nil {
			return nil, 0, err
		}
		if string(header[:4]) != "NTX1" || binary.BigEndian.Uint32(header[4:8]) != nativeVersion || binary.BigEndian.Uint32(header[24:28]) != crc32.Checksum(header[:24], nativeCRC) {
			return nil, 0, fmt.Errorf("corrupt native transaction header at %d", offset)
		}
		size := binary.BigEndian.Uint64(header[8:16])
		nextSeq := binary.BigEndian.Uint64(header[16:24])
		if size < 4 || size > nativeMaxPayload || seq == ^uint64(0) || nextSeq != seq+1 {
			return nil, 0, fmt.Errorf("invalid native transaction size/sequence at %d", offset)
		}
		if size > uint64(remaining-nativeFrameSize) {
			if uint64(offset) < checkpointEnd {
				return nil, 0, errors.New("truncated native checkpoint transaction")
			}
			if !truncateTail {
				return nil, 0, fmt.Errorf("incomplete native transaction payload at %d", offset)
			}
			if err := file.Truncate(offset); err != nil {
				return nil, 0, err
			}
			break
		}
		next := offset + nativeFrameSize + int64(size)
		if uint64(offset) < checkpointEnd && uint64(next) > checkpointEnd {
			return nil, 0, errors.New("native checkpoint ends inside transaction")
		}
		payload := make([]byte, int(size))
		if _, err := file.ReadAt(payload, offset+nativeFrameSize); err != nil {
			return nil, 0, err
		}
		if binary.BigEndian.Uint32(header[28:32]) != crc32.Checksum(payload, nativeCRC) {
			return nil, 0, fmt.Errorf("native transaction checksum mismatch at %d", offset)
		}
		ops, err := nativeDecodePayload(payload)
		if err != nil {
			return nil, 0, fmt.Errorf("decode native transaction at %d: %w", offset, err)
		}
		for _, op := range ops {
			if op.remove {
				root = owner.delete(root, op.key)
			} else {
				root = owner.put(root, op.key, op.value)
			}
		}
		seq = nextSeq
		offset = next
		if uint64(offset) == checkpointEnd {
			if seq != checkpointCount {
				return nil, 0, errors.New("native checkpoint record count mismatch")
			}
			checkpointSeen = true
		}
	}
	if !checkpointSeen {
		return nil, 0, errors.New("incomplete native checkpoint")
	}
	return root, seq, nil
}

func nativeWriteFull(file nativeFile, data []byte) error {
	for len(data) > 0 {
		n, err := file.Write(data)
		if n < 0 || n > len(data) {
			return errors.New("invalid native metadata write count")
		}
		data = data[n:]
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
	}
	return nil
}
