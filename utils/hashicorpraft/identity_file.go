package hashicorpraft

import (
	"fmt"
	"io"
)

func readHashiCorpRegularFile(path string, maxBytes int64) ([]byte, error) {
	if maxBytes <= 0 {
		return nil, fmt.Errorf("invalid file size bound")
	}
	file, info, err := openHashiCorpRegularFile(path, maxBytes)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	raw, err := io.ReadAll(io.LimitReader(file, maxBytes+1))
	if err != nil {
		return nil, err
	}
	after, err := file.Stat()
	if err != nil {
		return nil, err
	}
	if int64(len(raw)) != info.Size() || after.Size() != info.Size() {
		return nil, fmt.Errorf("%s changed while reading", path)
	}
	return raw, nil
}
