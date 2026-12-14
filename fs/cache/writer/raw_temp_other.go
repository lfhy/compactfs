//go:build !linux

package writer

import "os"

const rawDirectAlignment = 4096

func writeRawTemp(dir string, data []byte) (*os.File, error) {
	tmp, err := os.CreateTemp(dir, ".raw-")
	if err != nil {
		return nil, err
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmp.Name())
		return nil, err
	}
	return tmp, nil
}

func rawDirectAligned([]byte) bool { return false }
