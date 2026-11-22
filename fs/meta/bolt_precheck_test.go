package meta

import (
	"context"
	"encoding/binary"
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
	if err := precheckBoltImage(context.Background(), filename, 0); err == nil {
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
	if err := precheckBoltImage(context.Background(), filename, 0); err == nil {
		t.Fatal("corrupt root page span passed bbolt precheck")
	}
}
