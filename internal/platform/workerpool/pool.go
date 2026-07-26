package workerpool

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
)

var ErrClosed = errors.New("worker pool is closed")

type Handler[T any] func(context.Context, T)

type Pool[T any] struct {
	jobs    chan T
	handler Handler[T]
	workers int
	active  atomic.Int64
	closed  atomic.Bool
	once    sync.Once
	wg      sync.WaitGroup
}

func New[T any](workers, queueSize int, handler Handler[T]) *Pool[T] {
	if workers < 1 {
		workers = 1
	}
	if queueSize < workers {
		queueSize = workers
	}
	return &Pool[T]{jobs: make(chan T, queueSize), handler: handler, workers: workers}
}

func (p *Pool[T]) Start(ctx context.Context) {
	p.once.Do(func() {
		for range p.workers {
			p.wg.Add(1)
			go func() {
				defer p.wg.Done()
				for {
					select {
					case <-ctx.Done():
						return
					case job, ok := <-p.jobs:
						if !ok {
							return
						}
						p.active.Add(1)
						p.handler(ctx, job)
						p.active.Add(-1)
					}
				}
			}()
		}
	})
}

func (p *Pool[T]) Submit(ctx context.Context, job T) (err error) {
	if p.closed.Load() {
		return ErrClosed
	}
	defer func() {
		if recover() != nil {
			err = ErrClosed
		}
	}()
	select {
	case p.jobs <- job:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (p *Pool[T]) Active() int { return int(p.active.Load()) }

func (p *Pool[T]) Close() {
	if p.closed.CompareAndSwap(false, true) {
		close(p.jobs)
	}
	p.wg.Wait()
}
