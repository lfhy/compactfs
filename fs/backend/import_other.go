//go:build !linux

package backend

import "os"

func linkOpenFile(*os.File, string) (bool, error) { return false, nil }
