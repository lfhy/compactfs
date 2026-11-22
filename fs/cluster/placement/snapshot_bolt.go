package placement

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"os"
)

// The native image is bbolt's on-disk format v2. bbolt does not export these
// constants, and its unsafe page access is not a parser for damaged input. Walk
// the fixed layout with bounded reads before giving the staging file to bbolt.
const (
	snapshotBoltMagic          = uint32(0xed0cdaed)
	snapshotBoltVersion        = uint32(2)
	snapshotBoltPageHeaderSize = uint64(16)
	snapshotBoltMetaSize       = uint64(64)
	snapshotBoltBranchPage     = uint16(0x01)
	snapshotBoltLeafPage       = uint16(0x02)
	snapshotBoltMetaPage       = uint16(0x04)
	snapshotBoltFreelistPage   = uint16(0x10)
	snapshotBoltBucketLeaf     = uint32(0x01)
	snapshotBoltNoFreelist     = ^uint64(0)
	snapshotBoltMaxPageSize    = uint64(16 << 20)
	snapshotBoltMaxPageSpan    = int64(64 << 20)
)

type snapshotBoltMeta struct {
	magic, version uint32
	pageSize       uint32
	flags          uint32
	root           uint64
	sequence       uint64
	freelist       uint64
	pgid           uint64
	txid           uint64
	checksum       uint64
}

func (m snapshotBoltMeta) sameLayout(other snapshotBoltMeta) bool {
	return m.magic == other.magic && m.version == other.version && m.pageSize == other.pageSize &&
		m.flags == other.flags && m.root == other.root && m.sequence == other.sequence &&
		m.freelist == other.freelist && m.pgid == other.pgid
}

// validateBoltSnapshot checks canonical bbolt meta pages and every allocated
// page's fixed structure without mmap or unsafe access. It is intentionally
// narrower than bbolt validation: tx.Check still verifies the tree, free page
// accounting and key ordering after this function makes those accesses safe.
func validateBoltSnapshot(ctx context.Context, filename string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	file, err := os.Open(filename)
	if err != nil {
		return err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return err
	}
	if info.Size() < int64(snapshotBoltPageHeaderSize+snapshotBoltMetaSize) {
		return errors.New("cluster index snapshot is shorter than a bbolt meta page")
	}
	page0 := make([]byte, snapshotBoltPageHeaderSize+snapshotBoltMetaSize)
	if err = readSnapshotAt(file, page0, 0); err != nil {
		return err
	}
	meta0, err := parseSnapshotBoltMeta(page0, 0)
	if err != nil {
		return err
	}
	pageSize := uint64(meta0.pageSize)
	if pageSize < 1024 || pageSize > snapshotBoltMaxPageSize || pageSize&(pageSize-1) != 0 {
		return errors.New("cluster index snapshot has an invalid bbolt page size")
	}
	if uint64(info.Size())%pageSize != 0 {
		return errors.New("cluster index snapshot is not a canonical bbolt image")
	}
	if meta0.pgid < 4 || meta0.pgid != uint64(info.Size())/pageSize {
		return errors.New("cluster index snapshot bbolt high-water mark differs from its file size")
	}
	if meta0.pgid > uint64(^uint(0)>>1) {
		return errors.New("cluster index snapshot bbolt page count exceeds the platform limit")
	}
	if pageSize > uint64(info.Size())-pageSize {
		return errors.New("cluster index snapshot is missing its second meta page")
	}
	page1 := make([]byte, snapshotBoltPageHeaderSize+snapshotBoltMetaSize)
	if err = readSnapshotAt(file, page1, int64(pageSize)); err != nil {
		return err
	}
	meta1, err := parseSnapshotBoltMeta(page1, 1)
	if err != nil {
		return err
	}
	if !meta0.sameLayout(meta1) {
		return errors.New("cluster index snapshot bbolt meta pages disagree")
	}
	// bbolt selects the highest valid txid; either physical meta page can be
	// active after an odd or even number of commits.
	active := meta0
	if meta1.txid > meta0.txid {
		active = meta1
	}
	if active.pgid != meta0.pgid || active.root < 2 || active.root >= active.pgid || active.freelist == snapshotBoltNoFreelist ||
		active.freelist < 2 || active.freelist >= active.pgid || active.root == active.freelist {
		return errors.New("cluster index snapshot has invalid root or freelist pages")
	}
	free, err := readSnapshotBoltFreelist(ctx, file, active, pageSize)
	if err != nil {
		return err
	}
	if free[active.root] || free[active.freelist] {
		return errors.New("cluster index snapshot root or freelist page is freed")
	}
	starts := make([]bool, active.pgid)
	for id := uint64(2); id < active.pgid; {
		if err := ctx.Err(); err != nil {
			return err
		}
		if free[id] {
			id++
			continue
		}
		page, err := readSnapshotBoltPage(file, id, pageSize, active.pgid)
		if err != nil {
			return err
		}
		flags := binary.NativeEndian.Uint16(page.bytes[8:10])
		if flags != snapshotBoltBranchPage && flags != snapshotBoltLeafPage &&
			(flags != snapshotBoltFreelistPage || id != active.freelist) {
			return fmt.Errorf("cluster index snapshot page %d has unexpected flags", id)
		}
		span := uint64(page.overflow) + 1
		for current := id; current < id+span; current++ {
			if free[current] {
				return fmt.Errorf("cluster index snapshot page %d span includes freed page %d", id, current)
			}
		}
		starts[id] = true
		id += span
	}
	if !starts[active.root] || !starts[active.freelist] {
		return errors.New("cluster index snapshot root or freelist is not a page start")
	}
	for id := uint64(2); id < active.pgid; {
		if err := ctx.Err(); err != nil {
			return err
		}
		if free[id] {
			id++
			continue
		}
		page, err := readSnapshotBoltPage(file, id, pageSize, active.pgid)
		if err != nil {
			return err
		}
		span := uint64(page.overflow) + 1
		if id+span > active.pgid {
			return fmt.Errorf("cluster index snapshot page %d span exceeds the bbolt high-water mark", id)
		}
		for current := id; current < id+span; current++ {
			if free[current] {
				return fmt.Errorf("cluster index snapshot page %d span includes freed page %d", id, current)
			}
		}
		if id == active.freelist {
			id += span
			continue
		}
		if err = validateSnapshotBoltPage(ctx, page.bytes, id, pageSize, active.pgid, free, starts); err != nil {
			return err
		}
		id += span
	}
	return walkSnapshotBoltTree(ctx, file, active, pageSize, free, starts)
}

func parseSnapshotBoltMeta(raw []byte, pageID uint64) (snapshotBoltMeta, error) {
	var meta snapshotBoltMeta
	if len(raw) < int(snapshotBoltPageHeaderSize+snapshotBoltMetaSize) {
		return meta, io.ErrUnexpectedEOF
	}
	if binary.NativeEndian.Uint64(raw[0:8]) != pageID || binary.NativeEndian.Uint16(raw[8:10]) != snapshotBoltMetaPage ||
		binary.NativeEndian.Uint16(raw[10:12]) != 0 || binary.NativeEndian.Uint32(raw[12:16]) != 0 {
		return meta, errors.New("cluster index snapshot has an invalid bbolt meta page header")
	}
	metaStart := int(snapshotBoltPageHeaderSize)
	meta.magic = binary.NativeEndian.Uint32(raw[metaStart:])
	meta.version = binary.NativeEndian.Uint32(raw[metaStart+4:])
	meta.pageSize = binary.NativeEndian.Uint32(raw[metaStart+8:])
	meta.flags = binary.NativeEndian.Uint32(raw[metaStart+12:])
	meta.root = binary.NativeEndian.Uint64(raw[metaStart+16:])
	meta.sequence = binary.NativeEndian.Uint64(raw[metaStart+24:])
	meta.freelist = binary.NativeEndian.Uint64(raw[metaStart+32:])
	meta.pgid = binary.NativeEndian.Uint64(raw[metaStart+40:])
	meta.txid = binary.NativeEndian.Uint64(raw[metaStart+48:])
	meta.checksum = binary.NativeEndian.Uint64(raw[metaStart+56:])
	if meta.magic != snapshotBoltMagic || meta.version != snapshotBoltVersion {
		return meta, errors.New("unsupported cluster index bbolt format")
	}
	hash := fnv.New64a()
	_, _ = hash.Write(raw[metaStart : metaStart+56])
	if meta.checksum != hash.Sum64() {
		return meta, errors.New("cluster index snapshot bbolt meta checksum mismatch")
	}
	return meta, nil
}

type snapshotBoltPageData struct {
	overflow uint32
	bytes    []byte
}

func readSnapshotBoltPage(file *os.File, id, pageSize, pgid uint64) (snapshotBoltPageData, error) {
	var page snapshotBoltPageData
	if id < 2 || id >= pgid || id > uint64(^uint64(0)>>1)/pageSize {
		return page, errors.New("cluster index snapshot page ID is out of range")
	}
	header := make([]byte, snapshotBoltPageHeaderSize)
	if err := readSnapshotAt(file, header, int64(id*pageSize)); err != nil {
		return page, err
	}
	if binary.NativeEndian.Uint64(header[0:8]) != id {
		return page, fmt.Errorf("cluster index snapshot page %d has a different page ID", id)
	}
	page.overflow = binary.NativeEndian.Uint32(header[12:16])
	span := uint64(page.overflow) + 1
	if span > pgid-id || span > uint64(snapshotBoltMaxPageSpan)/pageSize {
		return page, fmt.Errorf("cluster index snapshot page %d has an invalid span", id)
	}
	page.bytes = make([]byte, int(span*pageSize))
	if err := readSnapshotAt(file, page.bytes, int64(id*pageSize)); err != nil {
		return page, err
	}
	return page, nil
}

func readSnapshotBoltFreelist(ctx context.Context, file *os.File, meta snapshotBoltMeta, pageSize uint64) ([]bool, error) {
	page, err := readSnapshotBoltPage(file, meta.freelist, pageSize, meta.pgid)
	if err != nil {
		return nil, err
	}
	if binary.NativeEndian.Uint16(page.bytes[8:10]) != snapshotBoltFreelistPage {
		return nil, errors.New("cluster index snapshot freelist page has unexpected flags")
	}
	count := uint64(binary.NativeEndian.Uint16(page.bytes[10:12]))
	offset := uint64(snapshotBoltPageHeaderSize)
	if count == 0xffff {
		if len(page.bytes) < int(offset+8) {
			return nil, errors.New("cluster index snapshot freelist has a truncated count")
		}
		count = binary.NativeEndian.Uint64(page.bytes[offset : offset+8])
		offset += 8
	}
	if count > (uint64(len(page.bytes))-offset)/8 {
		return nil, errors.New("cluster index snapshot freelist count exceeds its page")
	}
	free := make([]bool, meta.pgid)
	for i := uint64(0); i < count; i++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		id := binary.NativeEndian.Uint64(page.bytes[offset+i*8 : offset+i*8+8])
		if id < 2 || id >= meta.pgid || id == meta.freelist || free[id] {
			return nil, errors.New("cluster index snapshot has an invalid or duplicate free page")
		}
		free[id] = true
	}
	return free, nil
}

func validateSnapshotBoltPage(ctx context.Context, page []byte, id, pageSize, pgid uint64, free, starts []bool) error {
	if len(page) < int(snapshotBoltPageHeaderSize) {
		return io.ErrUnexpectedEOF
	}
	flags := binary.NativeEndian.Uint16(page[8:10])
	count := uint64(binary.NativeEndian.Uint16(page[10:12]))
	tableEnd := snapshotBoltPageHeaderSize + count*16
	if tableEnd > uint64(len(page)) {
		return fmt.Errorf("cluster index snapshot page %d has an oversized element table", id)
	}
	for index := uint64(0); index < count; index++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		elem := snapshotBoltPageHeaderSize + index*16
		switch flags {
		case snapshotBoltBranchPage:
			pos := uint64(binary.NativeEndian.Uint32(page[elem : elem+4]))
			ksize := uint64(binary.NativeEndian.Uint32(page[elem+4 : elem+8]))
			data := elem + pos
			if ksize == 0 || data < tableEnd || data+ksize < data || data+ksize > uint64(len(page)) {
				return fmt.Errorf("cluster index snapshot page %d has an invalid branch element", id)
			}
			child := binary.NativeEndian.Uint64(page[elem+8 : elem+16])
			if child < 2 || child >= pgid || child == id || free[child] || !starts[child] {
				return fmt.Errorf("cluster index snapshot page %d has an invalid child page", id)
			}
		case snapshotBoltLeafPage:
			elemFlags := binary.NativeEndian.Uint32(page[elem : elem+4])
			pos := uint64(binary.NativeEndian.Uint32(page[elem+4 : elem+8]))
			ksize := uint64(binary.NativeEndian.Uint32(page[elem+8 : elem+12]))
			vsize := uint64(binary.NativeEndian.Uint32(page[elem+12 : elem+16]))
			data := elem + pos
			if ksize == 0 || data < tableEnd || data+ksize < data || data+ksize > uint64(len(page)) {
				return fmt.Errorf("cluster index snapshot page %d has an invalid leaf element", id)
			}
			value := data + ksize
			if elemFlags&^snapshotBoltBucketLeaf != 0 || vsize > uint64(len(page))-value {
				return fmt.Errorf("cluster index snapshot page %d has an invalid leaf element", id)
			}
			if elemFlags != snapshotBoltBucketLeaf {
				continue
			}
			if vsize < 16 {
				return fmt.Errorf("cluster index snapshot page %d has a truncated bucket header", id)
			}
			root := binary.NativeEndian.Uint64(page[value : value+8])
			if root == 0 {
				inline := page[value+16 : value+vsize]
				if err := validateSnapshotInlineBucket(ctx, inline, pageSize); err != nil {
					return fmt.Errorf("cluster index snapshot page %d inline bucket: %w", id, err)
				}
			} else if root < 2 || root >= pgid || root == id || free[root] || !starts[root] {
				return fmt.Errorf("cluster index snapshot page %d has an invalid bucket root", id)
			}
		default:
			return fmt.Errorf("cluster index snapshot page %d has unexpected flags", id)
		}
	}
	return nil
}

func walkSnapshotBoltTree(ctx context.Context, file *os.File, meta snapshotBoltMeta, pageSize uint64, free, starts []bool) error {
	type item struct {
		id    uint64
		depth int
	}
	stack := []item{{id: meta.root}}
	visited := make([]bool, meta.pgid)
	for len(stack) > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		current := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if current.depth > 256 || current.id < 2 || current.id >= meta.pgid || free[current.id] || !starts[current.id] || visited[current.id] {
			return errors.New("cluster index snapshot has a cyclic or invalid bucket tree")
		}
		visited[current.id] = true
		page, err := readSnapshotBoltPage(file, current.id, pageSize, meta.pgid)
		if err != nil {
			return err
		}
		flags := binary.NativeEndian.Uint16(page.bytes[8:10])
		count := uint64(binary.NativeEndian.Uint16(page.bytes[10:12]))
		tableEnd := snapshotBoltPageHeaderSize + count*16
		if tableEnd > uint64(len(page.bytes)) {
			return errors.New("cluster index snapshot bucket tree has an oversized element table")
		}
		for index := uint64(0); index < count; index++ {
			elem := snapshotBoltPageHeaderSize + index*16
			switch flags {
			case snapshotBoltBranchPage:
				child := binary.NativeEndian.Uint64(page.bytes[elem+8 : elem+16])
				stack = append(stack, item{id: child, depth: current.depth + 1})
			case snapshotBoltLeafPage:
				elemFlags := binary.NativeEndian.Uint32(page.bytes[elem : elem+4])
				if elemFlags != snapshotBoltBucketLeaf {
					continue
				}
				pos := uint64(binary.NativeEndian.Uint32(page.bytes[elem+4 : elem+8]))
				ksize := uint64(binary.NativeEndian.Uint32(page.bytes[elem+8 : elem+12]))
				data := elem + pos
				if data < tableEnd || data+ksize+16 > uint64(len(page.bytes)) {
					return errors.New("cluster index snapshot bucket tree has an invalid element")
				}
				root := binary.NativeEndian.Uint64(page.bytes[data+ksize : data+ksize+8])
				if root != 0 {
					stack = append(stack, item{id: root, depth: current.depth + 1})
				}
			default:
				return errors.New("cluster index snapshot bucket tree has unexpected page flags")
			}
		}
	}
	return nil
}

func validateSnapshotInlineBucket(ctx context.Context, page []byte, pageSize uint64) error {
	if len(page) < int(snapshotBoltPageHeaderSize) || len(page) > int(pageSize) {
		return errors.New("invalid inline bucket size")
	}
	if binary.NativeEndian.Uint64(page[0:8]) != 0 || binary.NativeEndian.Uint16(page[8:10]) != snapshotBoltLeafPage ||
		binary.NativeEndian.Uint32(page[12:16]) != 0 {
		return errors.New("invalid inline bucket page header")
	}
	count := uint64(binary.NativeEndian.Uint16(page[10:12]))
	tableEnd := snapshotBoltPageHeaderSize + count*16
	if tableEnd > uint64(len(page)) {
		return errors.New("inline bucket element table exceeds its value")
	}
	var previousKey []byte
	for index := uint64(0); index < count; index++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		elem := snapshotBoltPageHeaderSize + index*16
		elemFlags := binary.NativeEndian.Uint32(page[elem : elem+4])
		pos := uint64(binary.NativeEndian.Uint32(page[elem+4 : elem+8]))
		ksize := uint64(binary.NativeEndian.Uint32(page[elem+8 : elem+12]))
		vsize := uint64(binary.NativeEndian.Uint32(page[elem+12 : elem+16]))
		data := elem + pos
		if elemFlags != 0 || ksize == 0 || data < tableEnd || data+ksize+vsize < data || data+ksize+vsize > uint64(len(page)) {
			return errors.New("invalid inline bucket element")
		}
		key := page[data : data+ksize]
		if previousKey != nil && bytes.Compare(previousKey, key) >= 0 {
			return errors.New("inline bucket keys are not strictly ordered")
		}
		previousKey = key
	}
	return nil
}

func readSnapshotAt(file *os.File, buffer []byte, offset int64) error {
	n, err := file.ReadAt(buffer, offset)
	if err != nil {
		return err
	}
	if n != len(buffer) {
		return io.ErrUnexpectedEOF
	}
	return nil
}
