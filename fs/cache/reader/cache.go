// Package reader provides a bounded, coalescing cache of immutable decoded chunks.
package reader

import (
	"container/list"
	"context"
	"errors"
	"sync"

	"github.com/lfhy/compactfs/fs/chunk"
)

var ErrCapacity = errors.New("chunk does not fit decoded cache")

// Config controls capacity, load concurrency and sequential read ahead.
// Callers schedule sequential prefetch; the cache enforces capacity and
// preserves a load slot for foreground demand.
type Config struct {
	CacheBytes int64
	Workers    int
	Ahead      int
}

// Stats describes decoded data, separately from the NVMe raw and
// encoded caches. Prefetch failures are retried normally on a subsequent read.
type Stats struct {
	CapacityBytes int64 `json:"capacity_bytes"`
	UsedBytes     int64 `json:"used_bytes"`
	ReservedBytes int64 `json:"reserved_bytes"`
	InFlight      int   `json:"in_flight"`
	Workers       int   `json:"workers"`
	Ahead         int   `json:"ahead"`
	Hits          int64 `json:"hits"`
	Misses        int64 `json:"misses"`
	Coalesced     int64 `json:"coalesced"`
	Prefetches    int64 `json:"prefetches"`
	PrefetchHits  int64 `json:"prefetch_hits"`
	Evictions     int64 `json:"evictions"`
	Errors        int64 `json:"errors"`
}

type decodedEntry struct {
	ref        chunk.Ref
	data       []byte
	prefetched bool
}

type decodedFlight struct {
	done       chan struct{}
	data       []byte
	err        error
	prefetched bool
}

type Cache struct {
	mu      sync.Mutex
	ctx     context.Context
	cancel  context.CancelFunc
	closed  bool
	changed chan struct{}
	wg      sync.WaitGroup
	items   map[chunk.Ref]*list.Element
	lru     list.List
	flights map[chunk.Ref]*decodedFlight
	stats   Stats
	load    func(context.Context, chunk.Ref) ([]byte, error)
}

// Resize changes admission immediately. Existing loads retain their reserved
// bytes until completion and remain visible in Stats; no data slice is reused.
func (c *Cache) Resize(capacity int64) error {
	if capacity < 0 {
		return errors.New("read cache capacity must not be negative")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.stats.CapacityBytes = capacity
	for c.stats.UsedBytes > capacity && c.lru.Len() > 0 {
		e := c.lru.Back()
		v := e.Value.(*decodedEntry)
		delete(c.items, v.ref)
		c.lru.Remove(e)
		c.stats.UsedBytes -= int64(len(v.data))
		c.stats.Evictions++
	}
	close(c.changed)
	c.changed = make(chan struct{})
	return nil
}

func New(config Config, load func(context.Context, chunk.Ref) ([]byte, error)) (*Cache, error) {
	if config.CacheBytes <= 0 || config.Workers <= 0 || config.Ahead < 0 || load == nil {
		return nil, errors.New("read cache requires positive capacity and workers, nonnegative ahead, and a loader")
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Cache{ctx: ctx, cancel: cancel, changed: make(chan struct{}),
		items: make(map[chunk.Ref]*list.Element), flights: make(map[chunk.Ref]*decodedFlight), load: load,
		stats: Stats{CapacityBytes: config.CacheBytes, Workers: config.Workers, Ahead: config.Ahead}}, nil
}

// Get never holds a file or cache lock during backend I/O. A caller cancelling
// its wait does not cancel a shared load needed by another reader. Close owns
// cancellation and waits for all loads before the backend can be closed.
func (c *Cache) Get(ctx context.Context, ref chunk.Ref) ([]byte, error) {
	flight, data, err := c.start(ctx, ref, false)
	if err != nil || flight == nil {
		return data, err
	}
	select {
	case <-flight.done:
		return flight.data, flight.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (c *Cache) Prefetch(ref chunk.Ref) {
	_, _, _ = c.start(c.ctx, ref, true)
}

func (c *Cache) start(ctx context.Context, ref chunk.Ref, prefetch bool) (*decodedFlight, []byte, error) {
	if ref.RawSize <= 0 {
		return nil, nil, errors.New("invalid decoded chunk size")
	}
	for {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		c.mu.Lock()
		if ref.RawSize > c.stats.CapacityBytes {
			c.mu.Unlock()
			return nil, nil, ErrCapacity
		}
		if c.closed {
			c.mu.Unlock()
			return nil, nil, context.Canceled
		}
		if element := c.items[ref]; element != nil {
			entry := element.Value.(*decodedEntry)
			if !prefetch {
				c.stats.Hits++
				c.lru.MoveToFront(element)
				if entry.prefetched {
					c.stats.PrefetchHits++
					entry.prefetched = false
				}
			}
			c.mu.Unlock()
			return nil, entry.data, nil
		}
		if flight := c.flights[ref]; flight != nil {
			if !prefetch {
				c.stats.Coalesced++
				if flight.prefetched {
					c.stats.PrefetchHits++
					flight.prefetched = false
				}
			}
			c.mu.Unlock()
			return flight, nil, nil
		}
		// Leave a load slot for foreground demand; prefetch never queues a
		// goroutine waiting for capacity or displaces foreground requests.
		limit := c.stats.Workers
		if prefetch {
			limit--
			// Prefetch cannot reserve the entire cache while completed demand
			// chunks are still serving their remaining range requests.
			if ref.RawSize > c.stats.CapacityBytes/2-c.stats.ReservedBytes {
				c.mu.Unlock()
				return nil, nil, nil
			}
		}
		if len(c.flights) < limit {
			for c.stats.UsedBytes+c.stats.ReservedBytes+ref.RawSize > c.stats.CapacityBytes && c.lru.Len() > 0 {
				element := c.lru.Back()
				entry := element.Value.(*decodedEntry)
				delete(c.items, entry.ref)
				c.lru.Remove(element)
				c.stats.UsedBytes -= int64(len(entry.data))
				c.stats.Evictions++
			}
			if c.stats.UsedBytes+c.stats.ReservedBytes+ref.RawSize <= c.stats.CapacityBytes {
				flight := &decodedFlight{done: make(chan struct{}), prefetched: prefetch}
				c.flights[ref] = flight
				c.stats.ReservedBytes += ref.RawSize
				if prefetch {
					c.stats.Prefetches++
				} else {
					c.stats.Misses++
				}
				c.wg.Add(1)
				c.mu.Unlock()
				go c.run(ref, flight)
				return flight, nil, nil
			}
		}
		changed := c.changed
		c.mu.Unlock()
		if prefetch {
			return nil, nil, nil
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return nil, nil, ctx.Err()
		}
	}
}

func (c *Cache) run(ref chunk.Ref, flight *decodedFlight) {
	defer c.wg.Done()
	data, err := c.load(c.ctx, ref)
	if err == nil && int64(len(data)) != ref.RawSize {
		err = errors.New("decoded cache load size mismatch")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.flights, ref)
	c.stats.ReservedBytes -= ref.RawSize
	flight.data, flight.err = data, err
	if err == nil && !c.closed && c.stats.UsedBytes+int64(len(data)) <= c.stats.CapacityBytes {
		element := c.lru.PushFront(&decodedEntry{ref: ref, data: data, prefetched: flight.prefetched})
		c.items[ref] = element
		c.stats.UsedBytes += int64(len(data))
	} else if err != nil && !c.closed {
		c.stats.Errors++
	}
	close(flight.done)
	close(c.changed)
	c.changed = make(chan struct{})
}

func (c *Cache) Snapshot() Stats {
	c.mu.Lock()
	defer c.mu.Unlock()
	stats := c.stats
	stats.InFlight = len(c.flights)
	return stats
}

func (c *Cache) Close() {
	c.mu.Lock()
	if !c.closed {
		c.closed = true
		c.cancel()
		close(c.changed)
		c.changed = make(chan struct{})
	}
	c.mu.Unlock()
	c.wg.Wait()
	c.mu.Lock()
	c.items = make(map[chunk.Ref]*list.Element)
	c.lru.Init()
	c.stats.UsedBytes = 0
	c.mu.Unlock()
}
