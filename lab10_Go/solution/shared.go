package solution

import (
	"runtime"
	"sync/atomic"
)

type SpinLock struct {
	locked atomic.Bool
	_pad   [63]byte
}

func (l *SpinLock) Lock() {
	spins := 0
	for {
		if !l.locked.Load() && l.locked.CompareAndSwap(false, true) {
			return
		}
		spins++
		if spins == 64 {
			runtime.Gosched()
			spins = 0
		}
	}
}

func (l *SpinLock) Unlock() {
	l.locked.Store(false)
}

type spinLockGuard struct {
	lock *SpinLock
}

func newSpinLockGuard(lock *SpinLock) *spinLockGuard {
	lock.Lock()
	return &spinLockGuard{lock: lock}
}

func (g *spinLockGuard) unlock() {
	g.lock.Unlock()
}

type SharedQueue struct {
	lock  SpinLock
	tasks []uint64
	head  int
}

func NewSharedQueue() *SharedQueue {
	return &SharedQueue{tasks: make([]uint64, 0, 16)}
}

func (q *SharedQueue) Push(task uint64) {
	guard := newSpinLockGuard(&q.lock)
	defer guard.unlock()
	q.tasks = append(q.tasks, task)
}

func (q *SharedQueue) Pop() (uint64, bool) {
	guard := newSpinLockGuard(&q.lock)
	defer guard.unlock()
	if q.head == len(q.tasks) {
		return 0, false
	}
	task := q.tasks[q.head]
	q.head++
	if q.head > 1024 && q.head*2 >= len(q.tasks) {
		remaining := copy(q.tasks, q.tasks[q.head:])
		q.tasks = q.tasks[:remaining]
		q.head = 0
	}
	return task, true
}
