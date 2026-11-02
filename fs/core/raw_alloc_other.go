//go:build !linux

package core

func allocateRawChunk(size int) ([]byte, bool, error) {
	return make([]byte, size), false, nil
}

func releaseRawChunk([]byte, bool) {}
