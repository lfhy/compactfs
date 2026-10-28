package metadata

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"time"

	"github.com/lfhy/gzipfs/chunk"
)

const CurrentVersion = 1

const (
	entriesBucket = "entries"
	stateBucket   = "state"
	stateVersion  = "version"
	stateNextIno  = "next_inode"
)

type Kind uint8

const (
	KindDirectory Kind = 1
	KindFile      Kind = 2
)

type Entry struct {
	Inode   uint64
	Parent  uint64
	Name    string
	Kind    Kind
	Mode    uint32
	UID     uint32
	GID     uint32
	Size    int64
	ModTime time.Time
	Chunks  []chunk.Ref
}

type Snapshot struct {
	Version   int
	NextInode uint64
	Entries   map[uint64]Entry
}

func NewSnapshot() Snapshot {
	now := time.Now().UTC()
	return Snapshot{
		Version:   CurrentVersion,
		NextInode: 2,
		Entries: map[uint64]Entry{
			1: {Inode: 1, Kind: KindDirectory, Mode: 0o755, ModTime: now},
		},
	}
}

func (s Snapshot) Validate() error {
	if s.Version != CurrentVersion {
		return fmt.Errorf("unsupported metadata version %d", s.Version)
	}
	if s.NextInode < 2 {
		return errors.New("next inode must be at least 2")
	}
	root, ok := s.Entries[1]
	if !ok || root.Kind != KindDirectory || root.Parent != 0 {
		return errors.New("metadata root entry is invalid")
	}
	for inode, entry := range s.Entries {
		if entry.Inode != inode || entry.Name == "." || entry.Name == ".." {
			return fmt.Errorf("metadata entry %d is invalid", inode)
		}
		if inode != 1 {
			parent, ok := s.Entries[entry.Parent]
			if !ok || parent.Kind != KindDirectory {
				return fmt.Errorf("entry %d has invalid parent %d", inode, entry.Parent)
			}
		}
		if entry.Kind == KindDirectory && len(entry.Chunks) != 0 {
			return fmt.Errorf("directory %d has chunks", inode)
		}
		if entry.Kind != KindDirectory && entry.Kind != KindFile {
			return fmt.Errorf("entry %d has unknown kind %d", inode, entry.Kind)
		}
		if entry.Size < 0 {
			return fmt.Errorf("entry %d has negative size", inode)
		}
	}
	return nil
}

// Store is the high-level metadata persistence contract used by the daemon.
type Store interface {
	Load(ctx context.Context) (Snapshot, error)
	Save(ctx context.Context, snapshot Snapshot) error
}

// EngineStore persists namespace entries as independent binary records inside
// an Engine. It does not serialize the complete namespace as JSON or rewrite a
// monolithic manifest for every write.
type EngineStore struct {
	Engine Engine
}

func NewStore(ctx context.Context, engine Engine) (*EngineStore, error) {
	if engine == nil {
		return nil, errors.New("metadata engine is nil")
	}
	store := &EngineStore{Engine: engine}
	snapshot, err := store.Load(ctx)
	if err != nil {
		return nil, err
	}
	if len(snapshot.Entries) == 0 {
		if err := store.Save(ctx, NewSnapshot()); err != nil {
			return nil, err
		}
	}
	return store, nil
}

func (s *EngineStore) Load(ctx context.Context) (Snapshot, error) {
	if s == nil || s.Engine == nil {
		return Snapshot{}, errors.New("metadata engine is nil")
	}
	snapshot := Snapshot{Entries: make(map[uint64]Entry)}
	err := s.Engine.View(ctx, func(view ReadTx) error {
		versionBytes, err := view.Get([]byte(stateBucket), []byte(stateVersion))
		if errors.Is(err, ErrNotFound) {
			snapshot = NewSnapshot()
			return nil
		}
		if err != nil {
			return err
		}
		nextBytes, err := view.Get([]byte(stateBucket), []byte(stateNextIno))
		if err != nil {
			return err
		}
		if len(versionBytes) != 8 || len(nextBytes) != 8 {
			return errors.New("invalid metadata state record")
		}
		snapshot.Version = int(binary.BigEndian.Uint64(versionBytes))
		snapshot.NextInode = binary.BigEndian.Uint64(nextBytes)
		return view.ForEach([]byte(entriesBucket), nil, func(key, value []byte) error {
			if len(key) != 8 {
				return errors.New("invalid metadata inode key")
			}
			entry, err := decodeEntry(value)
			if err != nil {
				return err
			}
			inode := binary.BigEndian.Uint64(key)
			if entry.Inode != inode {
				return errors.New("metadata inode key does not match entry")
			}
			snapshot.Entries[inode] = entry
			return nil
		})
	})
	if err != nil {
		return Snapshot{}, err
	}
	if err := snapshot.Validate(); err != nil {
		return Snapshot{}, err
	}
	return snapshot, nil
}

func (s *EngineStore) Save(ctx context.Context, snapshot Snapshot) error {
	if s == nil || s.Engine == nil {
		return errors.New("metadata engine is nil")
	}
	if err := snapshot.Validate(); err != nil {
		return err
	}
	return s.Engine.Update(ctx, func(tx Tx) error {
		var oldKeys [][]byte
		if err := tx.ForEach([]byte(entriesBucket), nil, func(key, _ []byte) error {
			oldKeys = append(oldKeys, append([]byte(nil), key...))
			return nil
		}); err != nil {
			return err
		}
		for _, key := range oldKeys {
			if err := tx.Delete([]byte(entriesBucket), key); err != nil {
				return err
			}
		}
		versionBytes := make([]byte, 8)
		nextBytes := make([]byte, 8)
		binary.BigEndian.PutUint64(versionBytes, uint64(snapshot.Version))
		binary.BigEndian.PutUint64(nextBytes, snapshot.NextInode)
		if err := tx.Put([]byte(stateBucket), []byte(stateVersion), versionBytes); err != nil {
			return err
		}
		if err := tx.Put([]byte(stateBucket), []byte(stateNextIno), nextBytes); err != nil {
			return err
		}
		for inode, entry := range snapshot.Entries {
			value, err := encodeEntry(entry)
			if err != nil {
				return err
			}
			key := make([]byte, 8)
			binary.BigEndian.PutUint64(key, inode)
			if err := tx.Put([]byte(entriesBucket), key, value); err != nil {
				return err
			}
		}
		return nil
	})
}

func encodeEntry(entry Entry) ([]byte, error) {
	if entry.Inode == 0 || entry.Name == "." || entry.Name == ".." {
		return nil, errors.New("invalid metadata entry")
	}
	data := make([]byte, 0, 128)
	data = appendUvarint(data, entry.Inode)
	data = appendUvarint(data, entry.Parent)
	data = appendUvarint(data, uint64(entry.Kind))
	data = appendUvarint(data, uint64(entry.Mode))
	data = appendUvarint(data, uint64(entry.UID))
	data = appendUvarint(data, uint64(entry.GID))
	data = appendUvarint(data, uint64(entry.Size))
	modTime := int64(0)
	if !entry.ModTime.IsZero() {
		modTime = entry.ModTime.UnixNano()
	}
	data = appendUvarint(data, uint64(modTime))
	data = appendString(data, entry.Name)
	data = appendUvarint(data, uint64(len(entry.Chunks)))
	for _, ref := range entry.Chunks {
		data = appendString(data, ref.Hash)
		data = appendUvarint(data, uint64(ref.RawSize))
		data = appendUvarint(data, uint64(ref.StoredSize))
		data = appendString(data, ref.Codec)
		data = appendString(data, ref.ContentType)
	}
	return data, nil
}

func decodeEntry(data []byte) (Entry, error) {
	var entry Entry
	offset := 0
	read := func() (uint64, error) {
		if offset >= len(data) {
			return 0, errors.New("invalid metadata varint")
		}
		value, n := binary.Uvarint(data[offset:])
		if n <= 0 {
			return 0, errors.New("invalid metadata varint")
		}
		offset += n
		return value, nil
	}
	readString := func() (string, error) {
		length, err := read()
		if err != nil || length > uint64(len(data)-offset) {
			return "", errors.New("invalid metadata string")
		}
		value := string(data[offset : offset+int(length)])
		offset += int(length)
		return value, nil
	}
	var err error
	if entry.Inode, err = read(); err != nil {
		return Entry{}, err
	}
	if entry.Parent, err = read(); err != nil {
		return Entry{}, err
	}
	kind, err := read()
	if err != nil {
		return Entry{}, err
	}
	entry.Kind = Kind(kind)
	mode, err := read()
	if err != nil {
		return Entry{}, err
	}
	entry.Mode = uint32(mode)
	uid, err := read()
	if err != nil {
		return Entry{}, err
	}
	entry.UID = uint32(uid)
	gid, err := read()
	if err != nil {
		return Entry{}, err
	}
	entry.GID = uint32(gid)
	size, err := read()
	if err != nil {
		return Entry{}, err
	}
	entry.Size = int64(size)
	modTime, err := read()
	if err != nil {
		return Entry{}, err
	}
	if int64(modTime) != 0 {
		entry.ModTime = time.Unix(0, int64(modTime)).UTC()
	}
	if entry.Name, err = readString(); err != nil {
		return Entry{}, err
	}
	chunkCount, err := read()
	if err != nil || chunkCount > 1<<32 {
		return Entry{}, errors.New("invalid metadata chunk count")
	}
	entry.Chunks = make([]chunk.Ref, 0, int(chunkCount))
	for i := uint64(0); i < chunkCount; i++ {
		ref := chunk.Ref{}
		if ref.Hash, err = readString(); err != nil {
			return Entry{}, err
		}
		raw, err := read()
		if err != nil {
			return Entry{}, err
		}
		stored, err := read()
		if err != nil {
			return Entry{}, err
		}
		ref.RawSize = int64(raw)
		ref.StoredSize = int64(stored)
		if ref.Codec, err = readString(); err != nil {
			return Entry{}, err
		}
		if ref.ContentType, err = readString(); err != nil {
			return Entry{}, err
		}
		entry.Chunks = append(entry.Chunks, ref)
	}
	if offset != len(data) {
		return Entry{}, errors.New("trailing metadata bytes")
	}
	return entry, nil
}

func appendUvarint(dst []byte, value uint64) []byte {
	var buf [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(buf[:], value)
	return append(dst, buf[:n]...)
}

func appendString(dst []byte, value string) []byte {
	dst = appendUvarint(dst, uint64(len(value)))
	return append(dst, value...)
}
