package backend

import (
	"context"
	"errors"
	"reflect"
	"testing"
)

type spaceMemory struct {
	*Memory
	spaces []Space
	err    error
	query  func(context.Context)
}

func (b *spaceMemory) StorageSpace(ctx context.Context) ([]Space, error) {
	if b.query != nil {
		b.query(ctx)
	}
	return append([]Space(nil), b.spaces...), b.err
}

func newSpaceArray(t *testing.T, level string, members ...Backend) *Array {
	t.Helper()
	o := ArrayOptions{ID: "space-array", Level: level}
	for i, b := range members {
		o.Members = append(o.Members, ArrayMember{ID: string(rune('a' + i)), Backend: b})
	}
	a, err := NewArray(context.Background(), o)
	if err != nil {
		t.Fatal(err)
	}
	return a
}

func TestRAID0StorageSpaceDistinctAndRepeatedFilesystems(t *testing.T) {
	first := Space{ID: "filesystem-a", TotalBytes: 1000, FreeBytes: 800, AvailableBytes: 700, Files: 100, FreeFiles: 90}
	second := Space{ID: "filesystem-b", TotalBytes: 2000, FreeBytes: 1200, AvailableBytes: 1000, Files: 300, FreeFiles: 200}
	duplicate := first
	duplicate.FreeBytes, duplicate.AvailableBytes, duplicate.FreeFiles = 790, 690, 89
	a := newSpaceArray(t, "raid0",
		&spaceMemory{Memory: NewMemory(), spaces: []Space{first}},
		&spaceMemory{Memory: NewMemory(), spaces: []Space{second}},
		Prefix{Base: &spaceMemory{Memory: NewMemory(), spaces: []Space{duplicate}}, Prefix: "view"},
	)
	spaces, err := a.StorageSpace(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if want := []Space{duplicate, second}; !reflect.DeepEqual(spaces, want) {
		t.Fatalf("got %+v, want one conservative sample per filesystem %+v", spaces, want)
	}
	spaces[0].TotalBytes = 1
	if got, err := a.StorageSpace(context.Background()); err != nil || got[0].TotalBytes != first.TotalBytes {
		t.Fatalf("query result mutated member state: %+v, %v", got, err)
	}
}

func TestRAID0StorageSpaceDoesNotReportPartialCapacity(t *testing.T) {
	failure := errors.New("space query failed")
	valid := Space{ID: "filesystem", TotalBytes: 100, FreeBytes: 50, AvailableBytes: 40, Files: 10, FreeFiles: 5}
	for _, test := range []struct {
		name   string
		member Backend
		want   error
	}{
		{"unsupported", NewMemory(), ErrNotSupported},
		{"empty", &spaceMemory{Memory: NewMemory()}, ErrNotSupported},
		{"failed", &spaceMemory{Memory: NewMemory(), err: failure}, failure},
		{"no-id", &spaceMemory{Memory: NewMemory(), spaces: []Space{{TotalBytes: 100}}}, nil},
		{"free-over-total", &spaceMemory{Memory: NewMemory(), spaces: []Space{{ID: "bad", TotalBytes: 1, FreeBytes: 2}}}, nil},
		{"available-over-free", &spaceMemory{Memory: NewMemory(), spaces: []Space{{ID: "bad", TotalBytes: 10, FreeBytes: 2, AvailableBytes: 3}}}, nil},
		{"free-files-over-total", &spaceMemory{Memory: NewMemory(), spaces: []Space{{ID: "bad", Files: 1, FreeFiles: 2}}}, nil},
	} {
		t.Run(test.name, func(t *testing.T) {
			a := newSpaceArray(t, "raid0", &spaceMemory{Memory: NewMemory(), spaces: []Space{valid}}, test.member)
			spaces, err := a.StorageSpace(context.Background())
			if err == nil || len(spaces) != 0 || test.want != nil && !errors.Is(err, test.want) {
				t.Fatalf("partial/invalid capacity accepted: %+v, %v; want %v", spaces, err, test.want)
			}
		})
	}
}

func TestStorageSpaceCancellationAndUnsupportedLayouts(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	for _, reporter := range []SpaceReporter{
		Prefix{Base: NewMemory()},
		newSpaceArray(t, "raid0", NewMemory(), NewMemory()),
	} {
		if spaces, err := reporter.StorageSpace(ctx); !errors.Is(err, context.Canceled) || len(spaces) != 0 {
			t.Fatalf("canceled query: %+v, %v", spaces, err)
		}
	}
	a := newSpaceArray(t, "raid1", NewMemory(), NewMemory())
	if spaces, err := a.StorageSpace(context.Background()); !errors.Is(err, ErrNotSupported) || len(spaces) != 0 {
		t.Fatalf("mirror physical capacity reported as logical: %+v, %v", spaces, err)
	}
	if _, err := (Prefix{Base: NewMemory()}).StorageSpace(context.Background()); !errors.Is(err, ErrNotSupported) {
		t.Fatalf("unsupported Prefix: %v", err)
	}
	ctx, cancel = context.WithCancel(context.Background())
	member := &spaceMemory{Memory: NewMemory(), query: func(context.Context) { cancel() }}
	a = newSpaceArray(t, "raid0", member, NewMemory())
	if spaces, err := a.StorageSpace(ctx); !errors.Is(err, context.Canceled) || len(spaces) != 0 {
		t.Fatalf("member ignored query cancellation: %+v, %v", spaces, err)
	}
}
