// Package worker provides bounded asynchronous work queues for compactfs.
package worker

import (
	"context"
	"errors"
	"sync"
)

type Job func(context.Context) error

type Pool struct {
	ctx    context.Context
	cancel context.CancelFunc
	jobs   chan Job
	wg     sync.WaitGroup
	once   sync.Once
	mu     sync.Mutex
	closed bool
	err    error
}

func New(parent context.Context, workers, queue int) (*Pool, error) {
	if workers <= 0 || queue <= 0 {
		return nil, errors.New("worker count and queue size must be greater than zero")
	}
	ctx, cancel := context.WithCancel(parent)
	p := &Pool{ctx: ctx, cancel: cancel, jobs: make(chan Job, queue)}
	p.wg.Add(workers)
	for i := 0; i < workers; i++ {
		go p.loop()
	}
	return p, nil
}

func (p *Pool) Submit(job Job) error {
	if job == nil {
		return errors.New("worker job is nil")
	}
	p.mu.Lock()
	closed := p.closed
	p.mu.Unlock()
	if closed {
		return errors.New("worker pool is closed")
	}
	select {
	case p.jobs <- job:
		return nil
	case <-p.ctx.Done():
		return p.ctx.Err()
	}
}

func (p *Pool) Wait() error {
	p.mu.Lock()
	if !p.closed {
		p.closed = true
		close(p.jobs)
	}
	p.mu.Unlock()
	p.wg.Wait()
	p.cancel()
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.err
}

func (p *Pool) Close() error {
	p.cancel()
	return p.Wait()
}

func (p *Pool) loop() {
	defer p.wg.Done()
	for job := range p.jobs {
		if err := p.ctx.Err(); err != nil {
			return
		}
		if err := job(p.ctx); err != nil {
			p.once.Do(func() {
				p.mu.Lock()
				p.err = err
				p.mu.Unlock()
				p.cancel()
			})
			return
		}
	}
}
