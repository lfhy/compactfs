package core

import (
	"context"
	"sort"

	"github.com/lfhy/compactfs/fs/chunk"
	"github.com/lfhy/compactfs/fs/meta"
)

// materializeHistory rebuilds only touched windows, before publishing the new
// inode. Packed patches remain immutable and can be shared by many versions.
func (f *FileSystem) materializeHistory(ctx context.Context, v meta.HistoryVersion) (meta.Entry, error) {
	entry := v.Entry
	entry.Chunks = append([]chunk.Ref(nil), entry.Chunks...)
	size := int64(f.splitter.Size)
	byWindow := make(map[int][]meta.HistoryPatch)
	for _, patch := range v.Patches {
		for i := patch.Offset / size; i <= (patch.Offset+patch.Length-1)/size; i++ {
			byWindow[int(i)] = append(byWindow[int(i)], patch)
		}
	}
	indices := make([]int, 0, len(byWindow))
	for i := range byWindow {
		indices = append(indices, i)
	}
	sort.Ints(indices)
	var cached chunk.Ref
	var packed []byte
	for _, index := range indices {
		start := int64(index) * size
		length := min(size, entry.Size-start)
		raw := make([]byte, int(length))
		if index < len(entry.Chunks) && entry.Chunks[index].Hash != "" {
			base, err := f.readBackendChunk(ctx, entry.Chunks[index])
			if err != nil {
				return meta.Entry{}, err
			}
			copy(raw, base)
		}
		for _, patch := range byWindow[index] {
			if cached != patch.Ref {
				var err error
				packed, err = f.readBackendChunk(ctx, patch.Ref)
				if err != nil {
					return meta.Entry{}, err
				}
				if chunk.Hash(packed) != patch.Ref.Hash {
					return meta.Entry{}, chunk.ErrChecksumMismatch
				}
				cached = patch.Ref
			}
			lo := max(start, patch.Offset)
			hi := min(start+length, patch.Offset+patch.Length)
			source := patch.DataOffset + lo - patch.Offset
			copy(raw[int(lo-start):int(hi-start)], packed[int(source):int(source+hi-lo)])
		}
		ref, err := f.chunks.Put(ctx, raw)
		if err != nil {
			return meta.Entry{}, err
		}
		for len(entry.Chunks) <= index {
			entry.Chunks = append(entry.Chunks, chunk.Ref{})
		}
		entry.Chunks[index] = ref
	}
	return entry, nil
}
