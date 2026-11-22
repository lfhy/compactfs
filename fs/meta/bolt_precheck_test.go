package meta

import (
	"context"
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestBoltPrecheckRejectsOutOfRangeLeafValue(t *testing.T) {
	fixture := newNamespaceInstallFixture(t)
	image := append([]byte(nil), fixture.image...)
	pageSize := uint64(binary.NativeEndian.Uint32(image[24:28]))
	meta0, err := parseBoltImageMeta(image[:boltMetaPageHeaderSize], 0)
	if err != nil {
		t.Fatal(err)
	}
	meta1, err := parseBoltImageMeta(image[pageSize:pageSize+boltMetaPageHeaderSize], 1)
	if err != nil {
		t.Fatal(err)
	}
	active := meta0
	if meta1.txid > meta0.txid {
		active = meta1
	}
	page := image[active.root*pageSize:]
	if flags := binary.NativeEndian.Uint16(page[8:10]); flags != boltLeafPageFlag {
		t.Fatalf("fixture root flags=%x, want leaf", flags)
	}
	if count := binary.NativeEndian.Uint16(page[10:12]); count == 0 {
		t.Fatal("fixture root has no leaf elements")
	}
	element := boltPageHeaderBytes
	binary.NativeEndian.PutUint32(page[element+12:element+16], 0xffffffff)
	filename := filepath.Join(t.TempDir(), "corrupt.db")
	if err := os.WriteFile(filename, image, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := precheckBoltImage(context.Background(), filename, 0, false); err == nil {
		t.Fatal("out-of-range leaf value passed bbolt precheck")
	}
}

func TestBoltPrecheckRejectsCorruptRootSpan(t *testing.T) {
	fixture := newNamespaceInstallFixture(t)
	image := append([]byte(nil), fixture.image...)
	pageSize := uint64(binary.NativeEndian.Uint32(image[24:28]))
	meta0, err := parseBoltImageMeta(image[:boltMetaPageHeaderSize], 0)
	if err != nil {
		t.Fatal(err)
	}
	meta1, err := parseBoltImageMeta(image[pageSize:pageSize+boltMetaPageHeaderSize], 1)
	if err != nil {
		t.Fatal(err)
	}
	root := meta0.root
	if meta1.txid > meta0.txid {
		root = meta1.root
	}
	binary.NativeEndian.PutUint32(image[root*pageSize+12:root*pageSize+16], 0xffffffff)
	filename := filepath.Join(t.TempDir(), "corrupt.db")
	if err := os.WriteFile(filename, image, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := precheckBoltImage(context.Background(), filename, 0, false); err == nil {
		t.Fatal("corrupt root page span passed bbolt precheck")
	}
}

func TestBoltPageSpanAcceptsHistorySizedRecord(t *testing.T) {
	const pageSize = uint64(4096)
	span := uint64(MaxHistoryRecordBytes)/pageSize + 1
	if span*pageSize <= uint64(MaxHistoryRecordBytes) || span*pageSize > boltMaxPageSpan {
		t.Fatalf("test span=%d bytes=%d outside history boundary", span, span*pageSize)
	}
	filename := filepath.Join(t.TempDir(), "large-span.db")
	file, err := os.Create(filename)
	if err != nil {
		t.Fatal(err)
	}
	pgid := uint64(2) + span
	if err := file.Truncate(int64(pgid * pageSize)); err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	header := make([]byte, boltPageHeaderBytes)
	binary.NativeEndian.PutUint64(header[0:8], 2)
	binary.NativeEndian.PutUint32(header[12:16], uint32(span-1))
	if _, err := file.WriteAt(header, 2*int64(pageSize)); err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	pageID := make([]byte, 8)
	if _, err := file.ReadAt(pageID, 2*int64(pageSize)); err != nil {
		_ = file.Close()
		t.Fatal(err)
	}
	if got := binary.NativeEndian.Uint64(pageID); got != 2 {
		_ = file.Close()
		t.Fatalf("wrote page ID %d, want 2", got)
	}
	page, err := readBoltImagePage(file, 2, pageSize, pgid)
	err = errors.Join(err, file.Close())
	if err != nil {
		t.Fatal(err)
	}
	if uint64(len(page.bytes)) != span*pageSize {
		t.Fatalf("page bytes=%d want=%d", len(page.bytes), span*pageSize)
	}
}
