package writeback

import (
	"os"
	"sync"
	"time"
)

type directoryBatch struct {
	done chan struct{}
	err  error
}

// directorySync holds a shard's FD for the cache lifetime. Tickets are issued
// after rename: a successful fsync covers every ticket captured before it
// started. Arrivals during fsync conservatively wait for the next generation.
type directorySync struct {
	file      *os.File
	mu        sync.Mutex
	requested uint64
	durable   uint64
	active    *directoryBatch
}

func (d *directorySync) sync(s *Store) error {
	d.mu.Lock()
	d.requested++
	ticket := d.requested
	for {
		if d.durable >= ticket {
			d.mu.Unlock()
			s.dirCoalesced.Add(1)
			return nil
		}
		if batch := d.active; batch != nil {
			d.mu.Unlock()
			<-batch.done
			if batch.err != nil {
				return batch.err
			}
			d.mu.Lock()
			continue
		}
		through := d.requested
		batch := &directoryBatch{done: make(chan struct{})}
		d.active = batch
		d.mu.Unlock()
		started := time.Now()
		err := d.file.Sync()
		s.dirSyncs.Add(1)
		s.dirSyncNanos.Add(time.Since(started).Nanoseconds())
		d.mu.Lock()
		if err == nil {
			d.durable = through
		}
		batch.err = err
		d.active = nil
		close(batch.done)
		d.mu.Unlock()
		return err
	}
}

func shardIndex(key string) int {
	index := 0
	for _, c := range key[:2] {
		index *= 16
		if c >= 'a' {
			index += int(c-'a') + 10
		} else {
			index += int(c - '0')
		}
	}
	return index
}
