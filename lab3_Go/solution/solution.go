package solution

import (
	"runtime"
	"sync"
	"sync/atomic"
	"time"
)

const cacheLine = 64

type SpinLock struct {
	locked atomic.Bool
	_      [cacheLine - 4]byte
}

func (s *SpinLock) Lock() {
	if !s.locked.Swap(true) {
		return
	}

	backoff := uint32(1)
	var rng uint32 = 0x9E3779B9
	for {
		for s.locked.Load() {
			delay := backoff + xorshift32(&rng)%backoff
			for i := uint32(0); i < delay; i++ {
				runtime.Gosched()
			}
			if backoff < 1024 {
				backoff *= 2
			}
		}
		if !s.locked.Swap(true) {
			return
		}
	}
}

func (s *SpinLock) TryLock() bool { return !s.locked.Swap(true) }
func (s *SpinLock) Unlock()       { s.locked.Store(false) }

func xorshift32(state *uint32) uint32 {
	x := *state
	x ^= x << 13
	x ^= x >> 17
	x ^= x << 5
	*state = x
	return x
}

const spinBeforePark = 64

type WaitQueue struct {
	guard SpinLock
	slots []chan struct{}
	_     [cacheLine]byte
}

func (q *WaitQueue) Push() (int, chan struct{}) {
	q.guard.Lock()
	slot := -1
	var parked chan struct{}
	for i := range q.slots {
		if q.slots[i] == nil {
			parked = make(chan struct{}, 1)
			q.slots[i] = parked
			slot = i
			break
		}
	}
	if slot == -1 {
		parked = make(chan struct{}, 1)
		slot = len(q.slots)
		q.slots = append(q.slots, parked)
	}
	q.guard.Unlock()
	return slot, parked
}

func (q *WaitQueue) Remove(slot int, ch chan struct{}) bool {
	if slot < 0 {
		return false
	}
	removed := false
	q.guard.Lock()
	if slot < len(q.slots) && q.slots[slot] == ch {
		q.slots[slot] = nil
		removed = true
	}
	q.guard.Unlock()
	return removed
}

func (q *WaitQueue) Park(ch chan struct{}) { <-ch }

func (q *WaitQueue) WakeOne() {
	var target chan struct{}
	q.guard.Lock()
	for i := range q.slots {
		if q.slots[i] != nil {
			target = q.slots[i]
			q.slots[i] = nil
			break
		}
	}
	q.guard.Unlock()

	if target != nil {
		select {
		case target <- struct{}{}:
		default:
		}
	}
}

func (q *WaitQueue) WakeAll() {
	var targets []chan struct{}
	q.guard.Lock()
	for i := range q.slots {
		if q.slots[i] != nil {
			targets = append(targets, q.slots[i])
			q.slots[i] = nil
		}
	}
	q.guard.Unlock()

	for _, ch := range targets {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

const (
	mutexFree    uint32 = 0
	mutexLocked  uint32 = 1
	mutexWaiting uint32 = 2
)

type Mutex struct {
	state atomic.Uint32
	queue WaitQueue
	parks atomic.Uint64
	_     [cacheLine]byte
}

func (m *Mutex) Lock() {
	if m.state.CompareAndSwap(mutexFree, mutexLocked) {
		return
	}

	for i := 0; i < spinBeforePark; i++ {
		if m.state.Load() == mutexFree && m.state.CompareAndSwap(mutexFree, mutexLocked) {
			return
		}
		runtime.Gosched()
	}

	for {
		slot, ch := m.queue.Push()
		if m.state.Swap(mutexWaiting) == mutexFree {
			m.queue.Remove(slot, ch)
			return
		}
		m.parks.Add(1)
		m.queue.Park(ch)
		m.queue.Remove(slot, ch)
	}
}

func (m *Mutex) TryLock() bool { return m.state.CompareAndSwap(mutexFree, mutexLocked) }

func (m *Mutex) Unlock() {
	if m.state.Swap(mutexFree) == mutexLocked {
		return
	}
	m.queue.WakeOne()
}

func (m *Mutex) Guard() func() {
	m.Lock()
	return m.Unlock
}

type CondVar struct {
	guard         SpinLock
	generation    chan struct{}
	waiters       atomic.Int32
	notifications atomic.Uint64
}

func NewCondVar() *CondVar {
	c := &CondVar{}
	c.generation = make(chan struct{})
	return c
}

func (c *CondVar) Wait(m *Mutex) {
	c.guard.Lock()
	generation := c.generation
	c.guard.Unlock()

	c.waiters.Add(1)
	m.Unlock()
	<-generation
	c.waiters.Add(-1)
	m.Lock()
}

func (c *CondVar) WaitUntil(m *Mutex, predicate func() bool) {
	for !predicate() {
		c.Wait(m)
	}
}

func (c *CondVar) notify() {
	c.notifications.Add(1)
	c.guard.Lock()
	close(c.generation)
	c.generation = make(chan struct{})
	c.guard.Unlock()
}

func (c *CondVar) NotifyOne() { c.notify() }

func (c *CondVar) NotifyAll() { c.notify() }

func (c *CondVar) Notifications() uint64 { return c.notifications.Load() }

func (c *CondVar) Waiters() int32 { return c.waiters.Load() }

type Semaphore struct {
	permits atomic.Uint32
	queue   WaitQueue
}

func NewSemaphore(permits uint32) *Semaphore {
	s := &Semaphore{}
	s.permits.Store(permits)
	return s
}

func (s *Semaphore) tryTake() bool {
	for {
		current := s.permits.Load()
		if current == 0 {
			return false
		}
		if s.permits.CompareAndSwap(current, current-1) {
			return true
		}
	}
}

func (s *Semaphore) Acquire() {
	for {
		if s.tryTake() {
			return
		}

		slot, ch := s.queue.Push()
		if s.tryTake() {
			if !s.queue.Remove(slot, ch) {
				s.queue.WakeOne()
			}
			return
		}
		s.queue.Park(ch)
		s.queue.Remove(slot, ch)
	}
}

func (s *Semaphore) TryAcquire() bool { return s.tryTake() }

func (s *Semaphore) Release(n uint32) {
	if n == 0 {
		return
	}
	s.permits.Add(n)
	if n == 1 {
		s.queue.WakeOne()
	} else {
		s.queue.WakeAll()
	}
}

func (s *Semaphore) Available() uint32 { return s.permits.Load() }

type Barrier struct {
	parties      uint32
	arrived      atomic.Uint32
	guard        SpinLock
	generation   chan struct{}
	generationID atomic.Uint32
}

func NewBarrier(parties uint32) *Barrier {
	if parties == 0 {
		parties = 1
	}
	b := &Barrier{parties: parties}
	b.generation = make(chan struct{})
	return b
}

func (b *Barrier) ArriveAndWait() bool {
	b.guard.Lock()
	generation := b.generation
	arrived := b.arrived.Add(1)
	leader := false
	if arrived == b.parties {
		b.arrived.Store(0)
		b.generationID.Add(1)
		close(b.generation)
		b.generation = make(chan struct{})
		leader = true
	}
	b.guard.Unlock()

	if !leader {
		<-generation
	}
	return leader
}

func (b *Barrier) Parties() uint32 { return b.parties }

func (b *Barrier) Generation() uint32 { return b.generationID.Load() }

type Latch struct {
	remaining atomic.Uint32
	guard     SpinLock
	opened    chan struct{}
	premature atomic.Uint64
	once      atomic.Bool
}

func NewLatch(count uint32) *Latch {
	l := &Latch{opened: make(chan struct{})}
	l.remaining.Store(count)
	if count == 0 {
		close(l.opened)
	}
	return l
}

func (l *Latch) CountDown(n uint32) {
	if n == 0 {
		return
	}
	for {
		current := l.remaining.Load()
		if current == 0 {
			return
		}
		next := uint32(0)
		if current > n {
			next = current - n
		}
		if l.remaining.CompareAndSwap(current, next) {
			if next == 0 && l.once.CompareAndSwap(false, true) {
				l.guard.Lock()
				close(l.opened)
				l.guard.Unlock()
			}
			return
		}
	}
}

func (l *Latch) Wait() {
	for {
		if l.remaining.Load() == 0 {
			return
		}
		l.guard.Lock()
		opened := l.opened
		l.guard.Unlock()
		if l.remaining.Load() == 0 {
			return
		}
		<-opened
		if l.remaining.Load() != 0 {
			l.premature.Add(1)
		}
	}
}

func (l *Latch) TryWait() bool { return l.remaining.Load() == 0 }

func (l *Latch) ArriveAndWait(n uint32) {
	l.CountDown(n)
	l.Wait()
}

func (l *Latch) Remaining() uint32 { return l.remaining.Load() }

func (l *Latch) PrematureWakeups() uint64 { return l.premature.Load() }

type BoundedQueue[T any] struct {
	mutex    Mutex
	notEmpty *CondVar
	notFull  *CondVar

	buffer   []T
	head     int
	tail     int
	size     int
	capacity int

	closed bool
}

func NewBoundedQueue[T any](capacity int) *BoundedQueue[T] {
	if capacity < 1 {
		capacity = 1
	}
	q := &BoundedQueue[T]{
		notEmpty: NewCondVar(),
		notFull:  NewCondVar(),
		buffer:   make([]T, capacity),
		capacity: capacity,
	}
	return q
}

func (q *BoundedQueue[T]) Capacity() int { return q.capacity }

func (q *BoundedQueue[T]) Push(value T) bool {
	q.mutex.Lock()

	q.notFull.WaitUntil(&q.mutex, func() bool {
		return q.size < q.capacity || q.closed
	})
	if q.closed {
		q.mutex.Unlock()
		return false
	}

	q.buffer[q.tail] = value
	q.tail = (q.tail + 1) % q.capacity
	q.size++

	q.mutex.Unlock()
	q.notEmpty.NotifyOne()
	return true
}

func (q *BoundedQueue[T]) Pop() (T, bool) {
	var zero T

	q.mutex.Lock()

	q.notEmpty.WaitUntil(&q.mutex, func() bool {
		return q.size > 0 || q.closed
	})
	if q.size == 0 {
		q.mutex.Unlock()
		return zero, false
	}

	value := q.buffer[q.head]
	q.buffer[q.head] = zero
	q.head = (q.head + 1) % q.capacity
	q.size--

	q.mutex.Unlock()
	q.notFull.NotifyOne()
	return value, true
}

func (q *BoundedQueue[T]) Close() {
	q.mutex.Lock()
	q.closed = true
	q.mutex.Unlock()

	q.notEmpty.NotifyAll()
	q.notFull.NotifyAll()
}

func (q *BoundedQueue[T]) NotifySpuriously() {
	q.notEmpty.NotifyAll()
	q.notFull.NotifyAll()
}

func (q *BoundedQueue[T]) Notifications() uint64 {
	return q.notEmpty.Notifications() + q.notFull.Notifications()
}

type SemaphoreResult struct {
	Total     uint64
	Expected  uint64
	MaxInside uint32
	Permits   uint32
}

type QueueResult struct {
	Produced    uint64
	Consumed    uint64
	Sum         uint64
	ExpectedSum uint64
}

type BarrierResult struct {
	Leaders         uint64
	Violations      uint64
	Rounds          uint64
	Threads         uint32
	ExpectedLeaders uint64
}

type LatchResult struct {
	Threads   uint32
	Completed uint64
	Premature uint64
}

type StormResult struct {
	Consumed      uint64
	Expected      uint64
	Notifications uint64
}

type BenchResult struct {
	Items       uint64
	Seconds     float64
	ItemsPerSec float64
}

func raiseMax(target *atomic.Uint32, candidate uint32) {
	for {
		previous := target.Load()
		if candidate <= previous || target.CompareAndSwap(previous, candidate) {
			return
		}
	}
}

func RunSemaphore(threads int, permits uint32, perThread uint64) SemaphoreResult {
	if permits == 0 {
		permits = 1
	}
	semaphore := NewSemaphore(permits)
	var total atomic.Uint64
	var inside, maxInside atomic.Uint32

	var wg sync.WaitGroup
	wg.Add(threads)
	for i := 0; i < threads; i++ {
		go func() {
			defer wg.Done()
			for j := uint64(0); j < perThread; j++ {
				semaphore.Acquire()
				raiseMax(&maxInside, inside.Add(1))
				total.Add(1)
				inside.Add(^uint32(0))
				semaphore.Release(1)
			}
		}()
	}
	wg.Wait()

	return SemaphoreResult{
		Total:     total.Load(),
		Expected:  uint64(threads) * perThread,
		MaxInside: maxInside.Load(),
		Permits:   semaphore.Available(),
	}
}

func RunQueue(producers, consumers int, items uint64, capacity int) QueueResult {
	queue := NewBoundedQueue[uint64](capacity)
	var produced, consumed, sum atomic.Uint64

	var producerGroup sync.WaitGroup
	producerGroup.Add(producers)
	for p := 0; p < producers; p++ {
		go func(index int) {
			defer producerGroup.Done()
			value := uint64(index) + 1
			for value <= items {
				if !queue.Push(value) {
					return
				}
				produced.Add(1)
				value += uint64(producers)
			}
		}(p)
	}

	var consumerGroup sync.WaitGroup
	consumerGroup.Add(consumers)
	for c := 0; c < consumers; c++ {
		go func() {
			defer consumerGroup.Done()
			for {
				value, ok := queue.Pop()
				if !ok {
					return
				}
				sum.Add(value)
				consumed.Add(1)
			}
		}()
	}

	if consumers == 0 {
		queue.Close()
	}
	producerGroup.Wait()
	queue.Close()
	consumerGroup.Wait()

	return QueueResult{
		Produced:    produced.Load(),
		Consumed:    consumed.Load(),
		Sum:         sum.Load(),
		ExpectedSum: items * (items + 1) / 2,
	}
}

func RunBarrier(threads int, rounds uint64) BarrierResult {
	barrier := NewBarrier(uint32(threads))
	var arrivals, leaders, violations atomic.Uint64

	var wg sync.WaitGroup
	wg.Add(threads)
	for i := 0; i < threads; i++ {
		go func() {
			defer wg.Done()
			for round := uint64(0); round < rounds; round++ {
				arrivals.Add(1)
				if barrier.ArriveAndWait() {
					leaders.Add(1)
				}
				expected := uint64(threads) * (round + 1)
				if arrivals.Load() < expected || barrier.Generation() != uint32(round+1) {
					violations.Add(1)
				}
			}
		}()
	}
	wg.Wait()

	return BarrierResult{
		Leaders:         leaders.Load(),
		Violations:      violations.Load(),
		Rounds:          rounds,
		Threads:         uint32(threads),
		ExpectedLeaders: rounds,
	}
}

func RunLatch(threads int) LatchResult {
	latch := NewLatch(uint32(threads))
	var completed atomic.Uint64

	var wg sync.WaitGroup
	wg.Add(threads)
	for i := 0; i < threads; i++ {
		go func() {
			defer wg.Done()
			latch.CountDown(1)
			latch.Wait()
			completed.Add(1)
		}()
	}
	wg.Wait()

	return LatchResult{
		Threads:   uint32(threads),
		Completed: completed.Load(),
		Premature: latch.PrematureWakeups(),
	}
}

func RunNotifyStorm(consumers int, items uint64) StormResult {
	queue := NewBoundedQueue[uint64](16)
	var consumed atomic.Uint64
	stop := atomic.Bool{}

	var wg sync.WaitGroup
	wg.Add(consumers + 2)

	go func() {
		defer wg.Done()
		for !stop.Load() {
			queue.NotifySpuriously()
		}
	}()

	for c := 0; c < consumers; c++ {
		go func() {
			defer wg.Done()
			for {
				if _, ok := queue.Pop(); !ok {
					return
				}
				consumed.Add(1)
			}
		}()
	}

	if consumers == 0 {
		queue.Close()
	}
	go func() {
		defer wg.Done()
		defer func() {
			queue.Close()
			stop.Store(true)
		}()
		for value := uint64(1); value <= items; value++ {
			if !queue.Push(value) {
				return
			}
		}
	}()

	wg.Wait()

	return StormResult{
		Consumed:      consumed.Load(),
		Expected:      items,
		Notifications: queue.Notifications(),
	}
}

func RunBenchQueue(producers, consumers int, items uint64, capacity int) BenchResult {
	start := time.Now()
	result := RunQueue(producers, consumers, items, capacity)
	seconds := time.Since(start).Seconds()

	perSec := 0.0
	if seconds > 0 {
		perSec = float64(result.Consumed) / seconds
	}
	return BenchResult{Items: result.Consumed, Seconds: seconds, ItemsPerSec: perSec}
}
