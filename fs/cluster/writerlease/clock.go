package writerlease

import "time"

type leaseTimeReading struct {
	wall      time.Time
	monotonic time.Duration
}

// leaseTimeSource separates the wall-clock anchor from elapsed time. The
// production source anchors once at manager construction and then advances by
// the Go runtime's monotonic clock.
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

// steadyLeaseClock keeps lease TTLs on one process-local monotonic timeline.
// A wall-clock step can change the initial absolute timestamp exposed to
// clients, but it cannot shorten, extend or revive a lease while this manager
// remains alive.
type steadyLeaseClock struct {
	source          leaseTimeSource
	anchorWall      time.Time
	anchorMonotonic time.Duration
}

func newSteadyLeaseClock(source leaseTimeSource) *steadyLeaseClock {
	anchor := source.Read()
	return &steadyLeaseClock{
		source:          source,
		anchorWall:      anchor.wall,
		anchorMonotonic: anchor.monotonic,
	}
}

func (c *steadyLeaseClock) Now() time.Time {
	reading := c.source.Read()
	return c.anchorWall.Add(reading.monotonic - c.anchorMonotonic)
}
