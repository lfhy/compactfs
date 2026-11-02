package blk

import "time"

type AttachConfig struct {
	Network     string
	Address     string
	Export      string
	Device      string
	Connections int
	Timeout     time.Duration
}
