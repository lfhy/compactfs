package writerlease

import (
	"sync"
	"time"
)

type leaseTimeReading struct {
	wall      time.Time
	monotonic time.Duration
}

// leaseTimeSource returns one consistent wall and monotonic sample. Reads are
// serialized by ratchetLeaseClock; test sources additionally synchronize their
// own externally adjusted state.
type leaseTimeSource interface {
	Read() leaseTimeReading
}

type systemLeaseTimeSource struct {
	started time.Time
}

func newSystemLeaseTimeSource() systemLeaseTimeSource {
	return systemLeaseTimeSource{started: time.Now()}
}

func (s systemLeaseTimeSource) Read() leaseTimeReading {
	now := time.Now()
	return leaseTimeReading{wall: now.UTC(), monotonic: now.Sub(s.started)}
}

// ratchetLeaseClock never moves backward. A backward wall step is ignored, a
// forward wall correction is visible immediately, and monotonic elapsed time
// guarantees normal progress between wall readings. The latter catches a VM
// suspend which advances CLOCK_REALTIME without advancing Go's monotonic clock,
// conservatively expiring old leases instead of extending them indefinitely.
type ratchetLeaseClock struct {
	source          leaseTimeSource
	anchorWall      time.Time
	anchorMonotonic time.Duration
	mu              sync.Mutex
	effective       time.Time
}

func newRatchetLeaseClock(source leaseTimeSource) *ratchetLeaseClock {
	anchor := source.Read()
	wall := anchor.wall.UTC()
	return &ratchetLeaseClock{
		source:          source,
		anchorWall:      wall,
		anchorMonotonic: anchor.monotonic,
		effective:       wall,
	}
}

func (c *ratchetLeaseClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()

	reading := c.source.Read()
	if wall := reading.wall.UTC(); wall.After(c.effective) {
		c.effective = wall
	}
	if monotonic := c.anchorWall.Add(reading.monotonic - c.anchorMonotonic); monotonic.After(c.effective) {
		c.effective = monotonic
	}
	return c.effective
}
