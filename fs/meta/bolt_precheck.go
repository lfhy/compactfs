package meta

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

// bbolt reads page IDs through mmap without first proving that the referenced
// span exists in the file. A truncated or inconsistent image can therefore
// SIGBUS inside tx.Check instead of returning an error. This precheck parses
// the two meta pages, freelist and every reachable B+tree/inline bucket page
// with bounded reads before bbolt maps the file. tx.Check still verifies page
// accounting and key ordering after this function makes those accesses safe.
const (
	boltMetaMagic          = uint32(0xED0CDAED)
	boltMetaVersion        = uint32(2)
	boltPageHeaderBytes    = uint64(16)
	boltMetaBytes          = uint64(64)
	boltMetaPageFlag       = uint16(0x04)
	boltBranchPageFlag     = uint16(0x01)
	boltLeafPageFlag       = uint16(0x02)
	boltFreelistPageFlag   = uint16(0x10)
	boltBucketLeafFlag     = uint32(0x01)
	boltPageSizeMin        = uint64(1024)
	boltPageSizeMax        = uint64(16 << 20)
	boltMaxPageSpan        = uint64(MaxHistoryRecordBytes) + boltPageSizeMax
	boltMaxTreeDepth       = 256
	boltPgidNoFreelist     = ^uint64(0)
	boltMetaPageHeaderSize = boltPageHeaderBytes + boltMetaBytes
)

type boltImageMeta struct {
	pageSize uint32
	flags    uint32
	root     uint64
	sequence uint64
	freelist uint64
	pgid     uint64
	txid     uint64
}

type boltImagePage struct {
	overflow uint32
	bytes    []byte
}

func precheckBoltImage(ctx context.Context, filename string, maxBytes int64, canonical bool) error {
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
	size := info.Size()
	if maxBytes > 0 && size > maxBytes {
		return errors.New("bbolt image exceeds size limit")
	}
	if size < int64(boltMetaPageHeaderSize) {
		return errors.New("truncated bbolt image")
	}
	rawMeta0 := make([]byte, int(boltMetaPageHeaderSize))
	if err := readBoltAt(file, rawMeta0, 0); err != nil {
		return fmt.Errorf("truncated bbolt meta page 0: %w", err)
	}
	meta0, err := parseBoltImageMeta(rawMeta0, 0)
	if err != nil {
		return err
	}
	pageSize := uint64(meta0.pageSize)
	if pageSize < boltPageSizeMin || pageSize > boltPageSizeMax || pageSize&(pageSize-1) != 0 {
		return errors.New("invalid bbolt page size")
	}
	if size%int64(pageSize) != 0 {
		return errors.New("bbolt image is not page aligned")
	}
	if uint64(size) < 2*pageSize {
		return errors.New("bbolt image is missing its second meta page")
	}
	rawMeta1 := make([]byte, int(boltMetaPageHeaderSize))
	if err := readBoltAt(file, rawMeta1, int64(pageSize)); err != nil {
		return fmt.Errorf("truncated bbolt meta page 1: %w", err)
	}
	meta1, err := parseBoltImageMeta(rawMeta1, 1)
	if err != nil {
		return err
	}
	if meta1.pageSize != meta0.pageSize {
		return errors.New("inconsistent bbolt meta page sizes")
	}
	active := meta0
	if meta1.txid > meta0.txid {
		active = meta1
	}
	if active.pgid < 4 || active.root < 2 || active.root >= active.pgid ||
		active.freelist != boltPgidNoFreelist && (active.freelist < 2 || active.freelist >= active.pgid || active.freelist == active.root) {
		return errors.New("invalid bbolt root, freelist or high-water mark")
	}
	filePages := uint64(size) / pageSize
	if active.pgid > filePages {
		return errors.New("bbolt image is shorter than its high-water mark")
	}
	if canonical && active.pgid != filePages {
		return errors.New("canonical bbolt image has trailing pages")
	}
	if active.pgid > uint64(^uint(0)>>1) {
		return errors.New("bbolt page count exceeds the platform limit")
	}
	free := make([]bool, active.pgid)
	if active.freelist != boltPgidNoFreelist {
		if err := readBoltImageFreelist(ctx, file, active, pageSize, free); err != nil {
			return err
		}
	}
	visited := make([]bool, active.pgid)
	type treePage struct {
		id    uint64
		depth int
	}
	stack := []treePage{{id: active.root}}
	for len(stack) > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		item := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if item.depth > boltMaxTreeDepth || item.id < 2 || item.id >= active.pgid || free[item.id] || visited[item.id] {
			return errors.New("bbolt image contains an invalid or cyclic bucket tree")
		}
		page, err := readBoltImagePage(file, item.id, pageSize, active.pgid)
		if err != nil {
			return err
		}
		span := uint64(page.overflow) + 1
		for id := item.id; id < item.id+span; id++ {
			if free[id] || visited[id] {
				return fmt.Errorf("bbolt page %d has an overlapping or freed span", item.id)
			}
			visited[id] = true
		}
		children, err := validateBoltImagePage(ctx, page.bytes, item.id, pageSize, active.pgid, free, visited)
		if err != nil {
			return err
		}
		for _, child := range children {
			stack = append(stack, treePage{id: child, depth: item.depth + 1})
		}
	}
	return nil
}

func parseBoltImageMeta(raw []byte, pageID uint64) (boltImageMeta, error) {
	var meta boltImageMeta
	if len(raw) < int(boltMetaPageHeaderSize) {
		return meta, io.ErrUnexpectedEOF
	}
	if binary.NativeEndian.Uint64(raw[0:8]) != pageID || binary.NativeEndian.Uint16(raw[8:10]) != boltMetaPageFlag ||
		binary.NativeEndian.Uint16(raw[10:12]) != 0 || binary.NativeEndian.Uint32(raw[12:16]) != 0 {
		return meta, fmt.Errorf("invalid bbolt meta page %d header", pageID)
	}
	body := raw[boltPageHeaderBytes:]
	if binary.NativeEndian.Uint32(body[0:4]) != boltMetaMagic || binary.NativeEndian.Uint32(body[4:8]) != boltMetaVersion {
		return meta, fmt.Errorf("invalid bbolt meta page %d magic or version", pageID)
	}
	hash := fnv.New64a()
	_, _ = hash.Write(body[:56])
	if hash.Sum64() != binary.NativeEndian.Uint64(body[56:64]) {
		return meta, fmt.Errorf("invalid bbolt meta page %d checksum", pageID)
	}
	meta.pageSize = binary.NativeEndian.Uint32(body[8:12])
	meta.flags = binary.NativeEndian.Uint32(body[12:16])
	meta.root = binary.NativeEndian.Uint64(body[16:24])
	meta.sequence = binary.NativeEndian.Uint64(body[24:32])
	meta.freelist = binary.NativeEndian.Uint64(body[32:40])
	meta.pgid = binary.NativeEndian.Uint64(body[40:48])
	meta.txid = binary.NativeEndian.Uint64(body[48:56])
	return meta, nil
}

func readBoltImagePage(file *os.File, id, pageSize, pgid uint64) (boltImagePage, error) {
	var page boltImagePage
	if id < 2 || id >= pgid || id > uint64(^uint64(0)>>1)/pageSize {
		return page, errors.New("bbolt page ID is out of range")
	}
	header := make([]byte, int(boltPageHeaderBytes))
	if err := readBoltAt(file, header, int64(id*pageSize)); err != nil {
		return page, err
	}
	if binary.NativeEndian.Uint64(header[0:8]) != id {
		return page, fmt.Errorf("bbolt page %d has a different page ID", id)
	}
	page.overflow = binary.NativeEndian.Uint32(header[12:16])
	span := uint64(page.overflow) + 1
	if span > pgid-id || span > boltMaxPageSpan/pageSize {
		return page, fmt.Errorf("bbolt page %d has an invalid span", id)
	}
	page.bytes = make([]byte, int(span*pageSize))
	if err := readBoltAt(file, page.bytes, int64(id*pageSize)); err != nil {
		return page, err
	}
	return page, nil
}

func readBoltImageFreelist(ctx context.Context, file *os.File, meta boltImageMeta, pageSize uint64, free []bool) error {
	page, err := readBoltImagePage(file, meta.freelist, pageSize, meta.pgid)
	if err != nil {
		return err
	}
	if binary.NativeEndian.Uint16(page.bytes[8:10]) != boltFreelistPageFlag {
		return errors.New("bbolt freelist page has unexpected flags")
	}
	count := uint64(binary.NativeEndian.Uint16(page.bytes[10:12]))
	offset := boltPageHeaderBytes
	if count == 0xffff {
		if len(page.bytes) < int(offset+8) {
			return errors.New("bbolt freelist has a truncated count")
		}
		count = binary.NativeEndian.Uint64(page.bytes[offset : offset+8])
		offset += 8
	}
	if count > (uint64(len(page.bytes))-offset)/8 {
		return errors.New("bbolt freelist count exceeds its page")
	}
	for index := uint64(0); index < count; index++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		id := binary.NativeEndian.Uint64(page.bytes[offset+index*8 : offset+index*8+8])
		if id < 2 || id >= meta.pgid || id == meta.freelist || free[id] {
			return errors.New("bbolt image has an invalid or duplicate free page")
		}
		free[id] = true
	}
	return nil
}

// validateBoltImagePage checks every page offset that bbolt can dereference
// while loading the freelist, scanning records or running tx.Check. It returns
// child pages that must be walked before bbolt maps the image.
func validateBoltImagePage(ctx context.Context, page []byte, id, pageSize, pgid uint64, free, visited []bool) ([]uint64, error) {
	if len(page) < int(boltPageHeaderBytes) {
		return nil, io.ErrUnexpectedEOF
	}
	flags := binary.NativeEndian.Uint16(page[8:10])
	if flags != boltBranchPageFlag && flags != boltLeafPageFlag {
		return nil, fmt.Errorf("bbolt page %d has unexpected flags", id)
	}
	count := uint64(binary.NativeEndian.Uint16(page[10:12]))
	tableEnd := boltPageHeaderBytes + count*16
	if tableEnd > uint64(len(page)) {
		return nil, fmt.Errorf("bbolt page %d has an oversized element table", id)
	}
	children := make([]uint64, 0, count)
	for index := uint64(0); index < count; index++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		element := boltPageHeaderBytes + index*16
		switch flags {
		case boltBranchPageFlag:
			position := uint64(binary.NativeEndian.Uint32(page[element : element+4]))
			keySize := uint64(binary.NativeEndian.Uint32(page[element+4 : element+8]))
			data := element + position
			if keySize == 0 || data < tableEnd || data+keySize < data || data+keySize > uint64(len(page)) {
				return nil, fmt.Errorf("bbolt page %d has an invalid branch element", id)
			}
			child := binary.NativeEndian.Uint64(page[element+8 : element+16])
			if child < 2 || child >= pgid || child == id || free[child] || visited[child] {
				return nil, fmt.Errorf("bbolt page %d has an invalid child page", id)
			}
			children = append(children, child)
		case boltLeafPageFlag:
			elementFlags := binary.NativeEndian.Uint32(page[element : element+4])
			position := uint64(binary.NativeEndian.Uint32(page[element+4 : element+8]))
			keySize := uint64(binary.NativeEndian.Uint32(page[element+8 : element+12]))
			valueSize := uint64(binary.NativeEndian.Uint32(page[element+12 : element+16]))
			data := element + position
			if elementFlags&^boltBucketLeafFlag != 0 || keySize == 0 || data < tableEnd ||
				data+keySize < data || data+keySize+valueSize < data+keySize || data+keySize+valueSize > uint64(len(page)) {
				return nil, fmt.Errorf("bbolt page %d has an invalid leaf element", id)
			}
			if elementFlags != boltBucketLeafFlag {
				continue
			}
			if valueSize < 16 {
				return nil, fmt.Errorf("bbolt page %d has a truncated bucket header", id)
			}
			value := data + keySize
			root := binary.NativeEndian.Uint64(page[value : value+8])
			if root == 0 {
				if err := validateBoltInlineBucket(ctx, page[value+16:value+valueSize], pageSize); err != nil {
					return nil, fmt.Errorf("bbolt page %d inline bucket: %w", id, err)
				}
				continue
			}
			if root < 2 || root >= pgid || root == id || free[root] || visited[root] {
				return nil, fmt.Errorf("bbolt page %d has an invalid bucket root", id)
			}
			children = append(children, root)
		}
	}
	return children, nil
}

func validateBoltInlineBucket(ctx context.Context, page []byte, pageSize uint64) error {
	if len(page) < int(boltPageHeaderBytes) || len(page) > int(pageSize) {
		return errors.New("invalid inline bucket size")
	}
	if binary.NativeEndian.Uint64(page[0:8]) != 0 || binary.NativeEndian.Uint16(page[8:10]) != boltLeafPageFlag ||
		binary.NativeEndian.Uint32(page[12:16]) != 0 {
		return errors.New("invalid inline bucket page header")
	}
	count := uint64(binary.NativeEndian.Uint16(page[10:12]))
	tableEnd := boltPageHeaderBytes + count*16
	if tableEnd > uint64(len(page)) {
		return errors.New("inline bucket element table exceeds its value")
	}
	var previousKey []byte
	for index := uint64(0); index < count; index++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		element := boltPageHeaderBytes + index*16
		elementFlags := binary.NativeEndian.Uint32(page[element : element+4])
		position := uint64(binary.NativeEndian.Uint32(page[element+4 : element+8]))
		keySize := uint64(binary.NativeEndian.Uint32(page[element+8 : element+12]))
		valueSize := uint64(binary.NativeEndian.Uint32(page[element+12 : element+16]))
		data := element + position
		if elementFlags != 0 || keySize == 0 || data < tableEnd || data+keySize+valueSize < data ||
			data+keySize+valueSize > uint64(len(page)) {
			return errors.New("invalid inline bucket element")
		}
		key := page[data : data+keySize]
		if previousKey != nil && bytes.Compare(previousKey, key) >= 0 {
			return errors.New("inline bucket keys are not strictly ordered")
		}
		previousKey = key
	}
	return nil
}

func readBoltAt(file *os.File, buffer []byte, offset int64) error {
	read, err := file.ReadAt(buffer, offset)
	if err != nil {
		return err
	}
	if read != len(buffer) {
		return io.ErrUnexpectedEOF
	}
	return nil
}
