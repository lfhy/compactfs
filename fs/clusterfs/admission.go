package clusterfs

import (
	"context"
	"errors"
	"sort"
	"sync"
)

type admissionQueue struct {
	weight, limit, active, credit int
	wait                          []*admissionWait
}
type admissionWait struct {
	ready    chan struct{}
	admitted bool
}

// Admission shares a bounded, work-conserving weighted FIFO scheduler across
// namespace services. A permit owns one request until its release function runs.
type Admission struct {
	mu                            sync.Mutex
	limit, active, queued, cursor int
	queues                        map[string]*admissionQueue
	ids                           []string
}

func NewAdmission(limit int) (*Admission, error) {
	if limit < 1 || limit > 4096 {
		return nil, errors.New("admission limit must be 1..4096")
	}
	return &Admission{limit: limit, queues: map[string]*admissionQueue{}}, nil
}

func (a *Admission) Configure(id string, weight, limit int) error {
	if weight == 0 {
		weight = 1
	}
	if limit == 0 {
		limit = a.limit
	}
	if weight < 1 || weight > 1000000 || limit < 1 {
		return errors.New("invalid namespace admission policy")
	}
	// A policy describes the namespace ceiling; the shared process budget is
	// always an additional ceiling, including after a budget reduction.
	if limit > a.limit {
		limit = a.limit
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	q := a.queues[id]
	if q == nil {
		q = &admissionQueue{}
		a.queues[id] = q
		a.ids = append(a.ids, id)
		sort.Strings(a.ids)
	}
	q.weight, q.limit, q.credit = weight, limit, 0
	a.dispatch()
	return nil
}

func (a *Admission) dispatch() {
	for a.active < a.limit && a.queued > 0 {
		found := false
		for n := 0; n < len(a.ids); n++ {
			q := a.queues[a.ids[a.cursor%len(a.ids)]]
			if len(q.wait) == 0 || q.active >= q.limit {
				q.credit = 0
				a.cursor = (a.cursor + 1) % len(a.ids)
				continue
			}
			if q.credit <= 0 {
				q.credit = q.weight
			}
			w := q.wait[0]
			q.wait = q.wait[1:]
			q.active++
			a.active++
			a.queued--
			q.credit--
			w.admitted = true
			close(w.ready)
			if q.credit == 0 {
				a.cursor = (a.cursor + 1) % len(a.ids)
			}
			found = true
			break
		}
		if !found {
			return
		}
	}
}

func (a *Admission) Acquire(ctx context.Context, id string) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	a.mu.Lock()
	q := a.queues[id]
	if q == nil {
		a.mu.Unlock()
		return nil, errors.New("namespace admission policy unavailable")
	}
	if a.queued >= a.limit*16 || len(q.wait) >= 128 {
		a.mu.Unlock()
		return nil, errors.New("namespace request queue full")
	}
	w := &admissionWait{ready: make(chan struct{})}
	q.wait = append(q.wait, w)
	a.queued++
	a.dispatch()
	a.mu.Unlock()
	release := func() { a.mu.Lock(); q.active--; a.active--; a.dispatch(); a.mu.Unlock() }
	select {
	case <-w.ready:
		if err := ctx.Err(); err != nil {
			release()
			return nil, err
		}
		var once sync.Once
		return func() { once.Do(release) }, nil
	case <-ctx.Done():
		a.mu.Lock()
		if w.admitted {
			q.active--
			a.active--
		} else {
			for i, v := range q.wait {
				if v == w {
					q.wait = append(q.wait[:i], q.wait[i+1:]...)
					a.queued--
					break
				}
			}
		}
		a.dispatch()
		a.mu.Unlock()
		return nil, ctx.Err()
	}
}
