package chunk

import (
	"context"
	"errors"
	"io"
	"os"
)

// PutFile stores one immutable regular file as a chunk. Linux maps its bytes
// read-only instead of copying the whole chunk into another anonymous buffer.
// Raw representations can use backend.FileImporter to reuse durable file data.
// Its offset and ownership are preserved. The source inode must remain
// immutable even after return because a backend may share it with the object;
// callers may close or unlink the source. Hashing and retries match Put.
func (s *Store) PutFile(ctx context.Context, source *os.File) (Ref, error) {
	return s.putFile(ctx, source, "")
}

// PutFileWithHash verifies a staged file against its expected content address
// before encoding or publishing it. The immutability and ownership requirements
// are the same as PutFile. A mismatch returns ErrChecksumMismatch without any
// backend publication; expectedHash must be a canonical XXH3-128 digest.
func (s *Store) PutFileWithHash(ctx context.Context, source *os.File, expectedHash string) (Ref, error) {
	if _, err := Key(expectedHash); err != nil {
		return Ref{}, err
	}
	return s.putFile(ctx, source, expectedHash)
}

func (s *Store) putFile(ctx context.Context, source *os.File, expectedHash string) (Ref, error) {
	if err := ctx.Err(); err != nil {
		return Ref{}, err
	}
	info, err := source.Stat()
	if err != nil {
		return Ref{}, err
	}
	if !info.Mode().IsRegular() || info.Size() < 0 || info.Size() > int64(^uint(0)>>1) {
		return Ref{}, errors.New("chunk source must be a bounded immutable regular file")
	}
	raw, release, err := fileBytes(source, int(info.Size()))
	if err != nil {
		return Ref{}, err
	}
	defer release()
	return s.put(ctx, raw, source, expectedHash)
}

func copyFileBytes(source *os.File, size int) ([]byte, func(), error) {
	data := make([]byte, size)
	_, err := source.ReadAt(data, 0)
	if errors.Is(err, io.EOF) && size == 0 {
		err = nil
	}
	return data, func() {}, err
}
