package raft

import "bytes"

const (
	entryDecodeCacheEntries = 8
	entryDecodeCacheBytes   = 1 << 20
)

type decodedEntry struct {
	index uint64
	raw   []byte
	entry Entry
}

// entryDecodeCache only saves decoding of an already validated byte sequence.
// The current WAL value must still be read inside a transaction on every use.
// Node.mu protects the cache; Open may use it before publishing the Node.
type entryDecodeCache struct {
	entries [entryDecodeCacheEntries]decodedEntry
	count   int
	bytes   int
}

func (c *entryDecodeCache) lookup(index uint64, raw []byte) (Entry, bool) {
	for i := 0; i < c.count; i++ {
		cached := &c.entries[i]
		if cached.index != index {
			continue
		}
		if !bytes.Equal(cached.raw, raw) {
			c.remove(i)
			return Entry{}, false
		}
		entry := cached.entry
		entry.Data = bytes.Clone(entry.Data)
		return entry, true
	}
	return Entry{}, false
}

// remember is called only after Unmarshal, index checking and validateEntry.
// raw is borrowed from bbolt and entry.Data belongs to the decoding caller;
// neither may be retained without a copy, even on the first cache miss.
func (c *entryDecodeCache) remember(index uint64, raw []byte, entry Entry) {
	if len(raw) > entryDecodeCacheBytes || len(entry.Data) > entryDecodeCacheBytes-len(raw) {
		return
	}
	size := len(raw) + len(entry.Data)
	for i := 0; i < c.count; i++ {
		if c.entries[i].index == index {
			c.remove(i)
			break
		}
	}
	for c.count == len(c.entries) || c.bytes > entryDecodeCacheBytes-size {
		c.remove(0)
	}
	entry.Data = bytes.Clone(entry.Data)
	c.entries[c.count] = decodedEntry{index: index, raw: bytes.Clone(raw), entry: entry}
	c.count++
	c.bytes += size
}

func (c *entryDecodeCache) remove(index int) {
	cached := &c.entries[index]
	c.bytes -= len(cached.raw) + len(cached.entry.Data)
	copy(c.entries[index:c.count-1], c.entries[index+1:c.count])
	c.count--
	c.entries[c.count] = decodedEntry{}
}
