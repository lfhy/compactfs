package authority

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
)

// readHashiCorpRegularFile binds validation and decoding to the descriptor
// that was checked. On Linux the descriptor is opened with O_NOFOLLOW; the
// platform helper documents the weaker path check used elsewhere.
func readHashiCorpRegularFile(path string, maxBytes int64) ([]byte, error) {
	file, info, err := openHashiCorpRegularFile(path, maxBytes)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	raw, err := io.ReadAll(io.LimitReader(file, maxBytes+1))
	if err != nil {
		return nil, err
	}
	if len(raw) == 0 || int64(len(raw)) > maxBytes {
		return nil, fmt.Errorf("bounded regular file has invalid size")
	}
	after, err := file.Stat()
	if err != nil {
		return nil, err
	}
	if after.Size() != info.Size() || after.Size() != int64(len(raw)) {
		return nil, fmt.Errorf("regular file changed while reading")
	}
	return raw, nil
}

func hashHashiCorpRegularFile(path string, maxBytes int64) (string, error) {
	hash := sha256.New()
	n, err := copyHashiCorpRegularFile(hash, path, maxBytes)
	if err != nil {
		return "", err
	}
	if n == 0 {
		return "", fmt.Errorf("bounded regular file is empty")
	}
	return hex.EncodeToString(hash.Sum(nil)), nil
}

func copyHashiCorpRegularFile(dst io.Writer, path string, maxBytes int64) (int64, error) {
	file, info, err := openHashiCorpRegularFile(path, maxBytes)
	if err != nil {
		return 0, err
	}
	defer file.Close()
	n, err := io.Copy(dst, io.LimitReader(file, maxBytes+1))
	if err != nil {
		return n, err
	}
	after, err := file.Stat()
	if err != nil {
		return n, err
	}
	if after.Size() != info.Size() || after.Size() != n || after.Size() > maxBytes {
		return n, fmt.Errorf("regular file changed or exceeds bound")
	}
	return n, nil
}
