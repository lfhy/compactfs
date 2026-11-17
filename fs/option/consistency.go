package option

import (
	"errors"
	"fmt"
	"strings"
	"unicode"
)

// ConsistencyMode selects the metadata admission policy used by a remote
// client. Strict is the zero/default policy; eventual is an explicit opt-in
// for callers that are prepared to observe a boundedly stale replica.
type ConsistencyMode string

const (
	ConsistencyStrict   ConsistencyMode = "strict"
	ConsistencyEventual ConsistencyMode = "eventual"
)

// HomeWriter identifies the authority generation and sequence a client is
// willing to use. The fields are a fence: a server from an older HomeEpoch or
// below MinSeq must not be installed during initial connect or reconnect.
// Durable sequencing and outbox replay remain server responsibilities.
type HomeWriter struct {
	Epoch  string `json:"epoch,omitempty" toml:"epoch,omitempty"`
	MinSeq uint64 `json:"min_seq,omitempty" toml:"min_seq,omitempty"`
}

// ConsistencyConfig is shared by FUSE, Afero and blk remote opens. Empty Mode
// normalizes to strict. HomeEpoch and MinSeq are optional fences and do not
// create a local journal or change fsync acknowledgement boundaries.
type ConsistencyConfig struct {
	Mode      ConsistencyMode `json:"mode,omitempty" toml:"mode,omitempty"`
	HomeEpoch string          `json:"home_epoch,omitempty" toml:"home_epoch,omitempty"`
	MinSeq    uint64          `json:"min_seq,omitempty" toml:"min_seq,omitempty"`
}

// Normalize validates and canonicalizes the policy before a client starts.
func (c ConsistencyConfig) Normalize() (ConsistencyConfig, error) {
	c.Mode = ConsistencyMode(strings.ToLower(strings.TrimSpace(string(c.Mode))))
	if c.Mode == "" {
		c.Mode = ConsistencyStrict
	}
	if c.Mode != ConsistencyStrict && c.Mode != ConsistencyEventual {
		return c, fmt.Errorf("consistency mode must be %q or %q", ConsistencyStrict, ConsistencyEventual)
	}
	c.HomeEpoch = strings.TrimSpace(c.HomeEpoch)
	if len(c.HomeEpoch) > 256 {
		return c, errors.New("home epoch exceeds 256 bytes")
	}
	for _, r := range c.HomeEpoch {
		if unicode.IsControl(r) {
			return c, errors.New("home epoch contains control characters")
		}
	}
	return c, nil
}

// HomeWriter returns the requested authority fence in a stable value type.
func (c ConsistencyConfig) HomeWriter() HomeWriter {
	return HomeWriter{Epoch: c.HomeEpoch, MinSeq: c.MinSeq}
}
