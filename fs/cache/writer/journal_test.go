package writer

import (
	"bytes"
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestJournalRecoveryResetAndReservations(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "raw"), 1<<20, "test-journal-owner")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	j, err := s.OpenJournal(4096)
	if err != nil {
		t.Fatal(err)
	}
	first := j.ID()
	data := bytes.Repeat([]byte("data"), 100)
	if err := j.Reserve(int64(len(data))); err != nil {
		t.Fatal(err)
	}
	if err := j.Reset(); err == nil {
		t.Fatal("reset discarded reservation")
	}
	if err := j.Reserve(4096); !errors.Is(err, ErrJournalFull) {
		t.Fatal(err)
	}
	if err := j.Append(data[:13], data[13:]); err != nil {
		t.Fatal(err)
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	// Simulate a process dying partway through the next record header.
	f, err := os.OpenFile(filepath.Join(s.root, ".history-journal"), os.O_APPEND|os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte{1, 2, 3}); err != nil {
		t.Fatal(err)
	}
	f.Close()
	j, err = s.OpenJournal(4096)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	if j.ID() != first {
		t.Fatal("recovery changed epoch")
	}
	count := 0
	if err := j.Scan(context.Background(), func(p []byte) error {
		count++
		if !bytes.Equal(p, data) {
			t.Fatal("wrong recovered data")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("recovered %d records", count)
	}
	if err := j.Reset(); err != nil {
		t.Fatal(err)
	}
	if !j.Empty() || j.ID() == first {
		t.Fatal("reset did not change epoch and empty journal")
	}
	if err := j.Reserve(2000); err != nil {
		t.Fatal(err)
	}
	j.Release(2000)
	if err := j.Reset(); err != nil {
		t.Fatal(err)
	}
}

func TestJournalRejectsCompleteCorruption(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "raw"), 1<<20, "test-journal-owner")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	j, err := s.OpenJournal(4096)
	if err != nil {
		t.Fatal(err)
	}
	if err := j.Reserve(4); err != nil {
		t.Fatal(err)
	}
	if err := j.Append([]byte("data")); err != nil {
		t.Fatal(err)
	}
	if err := j.Close(); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(filepath.Join(s.root, ".history-journal"), os.O_WRONLY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt([]byte("X"), journalHeaderSize+journalFrameSize); err != nil {
		t.Fatal(err)
	}
	f.Close()
	if reopened, err := s.OpenJournal(4096); err == nil {
		reopened.Close()
		t.Fatal("accepted corrupt complete record")
	}
}

func TestJournalEncodedAppendReleasesOriginalReservation(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "raw"), 1<<20, "journal-shrink")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	j, err := s.OpenJournal(4096)
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	if err := j.Reserve(3000); err != nil {
		t.Fatal(err)
	}
	if err := j.AppendReserved(3000, []byte("encoded")); err != nil {
		t.Fatal(err)
	}
	if j.Bytes() != journalHeaderSize+journalFrameSize+7 {
		t.Fatal("did not account encoded length")
	}
	if err := j.Reserve(3000); err != nil {
		t.Fatal(err)
	}
	j.Release(3000)
	if err := j.Reset(); err != nil {
		t.Fatal(err)
	}
}
