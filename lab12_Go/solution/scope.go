package solution

import (
	"context"
	"sync"
	"sync/atomic"
)

// TaskScope обеспечивает структурную конкурентность поверх context.Context и WaitGroup.
type TaskScope struct {
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu          sync.Mutex
	firstErr    error
	cancelHooks []func()
	cancelled   bool

	spawned   atomic.Int64
	completed atomic.Int64
}

func NewTaskScope() *TaskScope {
	ctx, cancel := context.WithCancel(context.Background())
	return &TaskScope{
		ctx:    ctx,
		cancel: cancel,
	}
}

func (s *TaskScope) Context() context.Context {
	return s.ctx
}

func (s *TaskScope) Spawned() int {
	return int(s.spawned.Load())
}

func (s *TaskScope) Completed() int {
	return int(s.completed.Load())
}

func (s *TaskScope) OnCancel(hook func()) {
	s.mu.Lock()
	if s.cancelled {
		s.mu.Unlock()
		if hook != nil {
			hook()
		}
		return
	}
	s.cancelHooks = append(s.cancelHooks, hook)
	s.mu.Unlock()
}

func (s *TaskScope) Cancel() {
	s.mu.Lock()
	s.cancelled = true
	hooks := append([]func(){}, s.cancelHooks...)
	s.mu.Unlock()

	s.cancel()
	for _, hook := range hooks {
		if hook != nil {
			hook()
		}
	}
}

func (s *TaskScope) recordError(err error) {
	if err == nil {
		return
	}
	s.mu.Lock()
	if s.firstErr == nil {
		s.firstErr = err
	}
	s.mu.Unlock()
	s.Cancel()
}

func (s *TaskScope) Spawn(fn func(ctx context.Context) error) {
	s.spawned.Add(1)
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		defer s.completed.Add(1)
		if err := fn(s.ctx); err != nil {
			s.recordError(err)
		}
	}()
}

func (s *TaskScope) Join() error {
	s.wg.Wait()
	s.mu.Lock()
	err := s.firstErr
	s.mu.Unlock()
	return err
}

// Close гарантирует завершение всех потомков при выходе из блока (аналог деструктора).
func (s *TaskScope) Close() {
	s.wg.Wait()
	s.cancel()
}
