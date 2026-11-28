package solution

import (
	"runtime"
	"sync/atomic"
)

const MaxThreads = 256

const (
	reclamationGC        = "gc"
	reclamationNaivePool = "fifo_pool"
)

type Stack struct {
	head  atomic.Pointer[Node]
	pool  *NodePool
	arena *nodeArena

	freed atomic.Uint64
}

func NewGuardedStack() *Stack { return &Stack{arena: newNodeArena()} }

func NewNaiveStack(pool *NodePool) *Stack {
	if pool == nil {
		pool = NewNodePool()
	}
	return &Stack{pool: pool}
}

func (s *Stack) Pool() *NodePool { return s.pool }

func (s *Stack) Reclamation() string {
	if s.pool != nil {
		return reclamationNaivePool
	}
	return reclamationGC
}

func (s *Stack) Allocated() uint64 {
	if s.pool != nil {
		return s.pool.Allocated()
	}
	if s.arena != nil {
		return s.arena.allocatedCount()
	}
	return 0
}

func (s *Stack) Freed() uint64 {
	if s.pool != nil {
		return s.pool.Freed()
	}
	return s.freed.Load()
}

func (s *Stack) Push(value uint64) {
	var node *Node
	if s.pool != nil {
		node = s.pool.Allocate(value)
	} else if s.arena != nil {
		node = s.arena.allocate(value)
	} else {
		node = &Node{}
		node.value.Store(value)
	}

	for {
		head := s.head.Load()
		node.next.Store(head)
		if s.head.CompareAndSwap(head, node) {
			return
		}
	}
}

func (s *Stack) Pop() (uint64, bool) { return s.popGuarded(nil) }

func (s *Stack) PopGuardedWithHook(hook func(head, next *Node)) (uint64, bool) {
	return s.popGuarded(hook)
}

func (s *Stack) popGuarded(hook func(head, next *Node)) (uint64, bool) {
	for {
		head := s.head.Load()
		if head == nil {
			return 0, false
		}

		next := head.next.Load()
		if hook != nil {
			hook(head, next)
		}
		if s.head.CompareAndSwap(head, next) {
			value := head.Value()
			head.clear()
			runtime.KeepAlive(head)
			s.freed.Add(1)
			return value, true
		}
	}
}

func (s *Stack) PopNaive() (uint64, bool) { return s.PopNaiveWithHook(nil) }

func (s *Stack) PopNaiveWithHook(hook func(head, next *Node)) (uint64, bool) {
	for {
		head := s.head.Load()
		if head == nil {
			return 0, false
		}

		next := head.next.Load()
		if hook != nil {
			hook(head, next)
		}
		if s.head.CompareAndSwap(head, next) {
			value := head.Value()
			runtime.KeepAlive(head)
			if s.pool != nil {
				s.pool.Release(head)
			} else {
				s.freed.Add(1)
			}
			return value, true
		}
	}
}

func (s *Stack) IsEmpty() bool { return s.head.Load() == nil }

func (s *Stack) DrainSum() uint64 {
	var sum uint64
	for {
		value, ok := s.Pop()
		if !ok {
			return sum
		}
		sum += value
	}
}

func (s *Stack) DrainSumNaive() uint64 {
	var sum uint64
	limit := s.Allocated()
	for i := uint64(0); i < limit; i++ {
		value, ok := s.PopNaive()
		if !ok {
			break
		}
		sum += value
	}
	return sum
}
