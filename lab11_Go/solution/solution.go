package solution

import (
	"errors"
	"sync"
	"sync/atomic"
)

var (
	// ErrPromiseAlreadySatisfied возвращается при повторной попытке завершить promise.
	ErrPromiseAlreadySatisfied = errors.New("повторная установка результата в promise")
	// ErrEmptyPromiseError используется, если в SetError передали nil.
	ErrEmptyPromiseError = errors.New("ошибка без сообщения")
)

type sharedState[T any] struct {
	mu    sync.Mutex
	cond  *sync.Cond
	done  bool
	value T
	err   error
}

// Promise — пишущая сторона пары promise/future.
type Promise[T any] struct {
	state *sharedState[T]
}

// Future — читающая сторона пары promise/future.
type Future[T any] struct {
	state *sharedState[T]
}

// NewPromisePair создаёт связанную пару Promise и Future.
func NewPromisePair[T any]() (*Promise[T], *Future[T]) {
	s := &sharedState[T]{}
	s.cond = sync.NewCond(&s.mu)
	return &Promise[T]{state: s}, &Future[T]{state: s}
}

func (p *Promise[T]) SetValue(value T) error {
	p.state.mu.Lock()
	if p.state.done {
		p.state.mu.Unlock()
		return ErrPromiseAlreadySatisfied
	}
	p.state.value = value
	p.state.done = true
	p.state.cond.Broadcast()
	p.state.mu.Unlock()
	return nil
}

func (p *Promise[T]) SetError(err error) error {
	if err == nil {
		err = ErrEmptyPromiseError
	}
	p.state.mu.Lock()
	if p.state.done {
		p.state.mu.Unlock()
		return ErrPromiseAlreadySatisfied
	}
	p.state.err = err
	p.state.done = true
	p.state.cond.Broadcast()
	p.state.mu.Unlock()
	return nil
}

func (f *Future[T]) IsReady() bool {
	f.state.mu.Lock()
	ready := f.state.done
	f.state.mu.Unlock()
	return ready
}

func (f *Future[T]) Get() (T, error) {
	f.state.mu.Lock()
	for !f.state.done {
		f.state.cond.Wait()
	}
	val, err := f.state.value, f.state.err
	f.state.mu.Unlock()
	return val, err
}

// Limiter ограничивает число одновременно выполняющихся горутин (аналог пула исполнителя).
type Limiter struct {
	sem chan struct{}
}

func NewLimiter(maxConcurrency int) (*Limiter, error) {
	if maxConcurrency <= 0 {
		return nil, errors.New("предел одновременности должен быть > 0")
	}
	return &Limiter{sem: make(chan struct{}, maxConcurrency)}, nil
}

func (l *Limiter) Acquire() {
	l.sem <- struct{}{}
}

func (l *Limiter) Release() {
	<-l.sem
}

type concurrencyTracker struct {
	active atomic.Int64
	peak   atomic.Int64
}

func (c *concurrencyTracker) enter() {
	cur := c.active.Add(1)
	for {
		obs := c.peak.Load()
		if cur <= obs {
			break
		}
		if c.peak.CompareAndSwap(obs, cur) {
			break
		}
	}
}

func (c *concurrencyTracker) leave() {
	c.active.Add(-1)
}
