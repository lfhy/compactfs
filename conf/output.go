package conf

import (
	"errors"
	"fmt"
	"os"
)

// CheckNewOutput rejects an existing output before a later atomic publication.
// Callers must still use a no-replace publication when creating the result.
func CheckNewOutput(path string) error {
	if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
		if err == nil {
			err = os.ErrExist
		}
		return fmt.Errorf("拒绝覆盖输出: %w", err)
	}
	return nil
}
