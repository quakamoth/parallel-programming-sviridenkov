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
	for i, ch := range q.slots {
		if ch == nil {
			parked := make(chan struct{}, 1)
			q.slots[i] = parked
			q.guard.Unlock()
			return i, parked
		}
	}

	parked := make(chan struct{}, 1)
	slot := len(q.slots)
	q.slots = append(q.slots, parked)
	q.guard.Unlock()
	return slot, parked
}

func (q *WaitQueue) Remove(slot int, ch chan struct{}) {
	if slot < 0 {
		return
	}
	q.guard.Lock()
	if slot < len(q.slots) && q.slots[slot] == ch {
		q.slots[slot] = nil
	}
	q.guard.Unlock()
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
	q.guard.Lock()
	targets := q.slots
	q.slots = nil
	q.guard.Unlock()

	for _, ch := range targets {
		if ch != nil {
			select {
			case ch <- struct{}{}:
			default:
			}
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

func (m *Mutex) ParkCount() uint64 { return m.parks.Load() }

func (m *Mutex) Guard() func() {
	m.Lock()
	return m.Unlock
}

const (
	writerBit  uint32 = 0x80000000
	readerMask uint32 = 0x7FFFFFFF
)

type RWLock struct {
	state          atomic.Uint32
	pendingWriters atomic.Uint32
	queue          WaitQueue
}

func (r *RWLock) TryRLock() bool {
	if r.pendingWriters.Load() != 0 {
		return false
	}
	for {
		current := r.state.Load()
		if current&writerBit != 0 || current&readerMask == readerMask {
			return false
		}
		if r.state.CompareAndSwap(current, current+1) {
			return true
		}
	}
}

func (r *RWLock) RLock() {
	spins := 0
	for {
		if r.TryRLock() {
			return
		}
		if spins < spinBeforePark && r.state.Load()&writerBit == 0 {
			spins++
			runtime.Gosched()
			continue
		}

		slot, ch := r.queue.Push()
		if r.TryRLock() {
			r.queue.Remove(slot, ch)
			return
		}
		r.queue.Park(ch)
		r.queue.Remove(slot, ch)
		spins = 0
	}
}

func (r *RWLock) RUnlock() {
	remaining := r.state.Add(^uint32(0))
	if remaining&readerMask == 0 && r.pendingWriters.Load() != 0 {
		r.queue.WakeAll()
	}
}

func (r *RWLock) TryLock() bool { return r.state.CompareAndSwap(0, writerBit) }

func (r *RWLock) Lock() {
	r.pendingWriters.Add(1)
	for {
		if r.TryLock() {
			break
		}
		slot, ch := r.queue.Push()
		if r.TryLock() {
			r.queue.Remove(slot, ch)
			break
		}
		r.queue.Park(ch)
		r.queue.Remove(slot, ch)
	}
	r.pendingWriters.Add(^uint32(0))
}

func (r *RWLock) Unlock() {
	r.state.Store(0)
	r.queue.WakeAll()
}

func (r *RWLock) RawState() uint32 { return r.state.Load() }

type Impl int

const (
	ImplMutex Impl = iota
	ImplSpin
	ImplStd
)

type MutexResult struct {
	Total     uint64
	Expected  uint64
	MaxInside uint32
	Seconds   float64
}

type TrylockResult struct {
	OK       bool
	Checks   uint32
	FailedAt string
}

type RwResult struct {
	Reads          uint64
	Writes         uint64
	ExpectedWrites uint64
	MaxReaders     uint32
	MaxWriters     uint32
	Violations     uint64
}

type RwParallelResult struct{ MaxConcurrentReaders uint32 }

type RwNoStarveResult struct {
	WriterAcquisitions uint64
	MaxWaitMs          float64
	TotalMs            float64
}

type BenchResult struct {
	Ops       uint64
	Seconds   float64
	OpsPerSec float64
}

func raiseMax(target *atomic.Uint32, candidate uint32) {
	for {
		previous := target.Load()
		if candidate <= previous || target.CompareAndSwap(previous, candidate) {
			return
		}
	}
}

type locker interface {
	Lock()
	Unlock()
}

func measureMutex(lock locker, threads int, perThread uint64) MutexResult {
	var value, inside atomic.Uint64
	var maxInside atomic.Uint32

	start := time.Now()
	var wg sync.WaitGroup
	wg.Add(threads)
	for i := 0; i < threads; i++ {
		go func() {
			defer wg.Done()
			for j := uint64(0); j < perThread; j++ {
				lock.Lock()
				now := uint32(inside.Add(1))
				raiseMax(&maxInside, now)
				value.Add(1)
				inside.Add(^uint64(0))
				lock.Unlock()
			}
		}()
	}
	wg.Wait()

	return MutexResult{
		Total:     value.Load(),
		Expected:  uint64(threads) * perThread,
		MaxInside: maxInside.Load(),
		Seconds:   time.Since(start).Seconds(),
	}
}

func RunMutex(impl Impl, threads int, perThread uint64) MutexResult {
	switch impl {
	case ImplSpin:
		return measureMutex(&SpinLock{}, threads, perThread)
	case ImplStd:
		return runMutexBaseline(threads, perThread)
	default:
		return measureMutex(&Mutex{}, threads, perThread)
	}
}

func RunTrylock() TrylockResult {
	result := TrylockResult{OK: true}
	check := func(condition bool, name string) {
		result.Checks++
		if !condition && result.OK {
			result.OK = false
			result.FailedAt = name
		}
	}

	var spin SpinLock
	check(spin.TryLock(), "spin: свободный захватывается")
	check(!spin.TryLock(), "spin: повторный захват проваливается")
	spin.Unlock()
	check(spin.TryLock(), "spin: после Unlock снова захватывается")
	spin.Unlock()

	var mutex Mutex
	check(mutex.TryLock(), "mutex: свободный захватывается")
	check(!mutex.TryLock(), "mutex: повторный захват проваливается")
	mutex.Unlock()
	check(mutex.TryLock(), "mutex: после Unlock снова захватывается")
	mutex.Unlock()

	func() {
		defer mutex.Guard()()
		check(!mutex.TryLock(), "guard: пока держим — TryLock проваливается")
	}()
	check(mutex.TryLock(), "guard: освобождение обязано сработать")
	mutex.Unlock()

	var rw RWLock
	check(rw.TryRLock(), "rw: первый читатель проходит")
	check(rw.TryRLock(), "rw: второй читатель проходит параллельно")
	check(!rw.TryLock(), "rw: писатель не проходит при читателях")
	rw.RUnlock()
	rw.RUnlock()
	check(rw.TryLock(), "rw: писатель проходит, когда читателей нет")
	check(!rw.TryRLock(), "rw: читатель не проходит при писателе")
	rw.Unlock()
	check(rw.TryLock(), "rw: после Unlock писатель снова проходит")
	rw.Unlock()
	check(rw.RawState() == 0, "rw: после освобождения состояние свободно")

	return result
}

type sharedData struct{ a, b int32 }

const readerWork = 64

func RunRwlock(readers, writers int, perThread uint64) RwResult {
	var lock RWLock
	data := sharedData{a: 0, b: 1}

	var reads, writes, violations atomic.Uint64
	var activeReaders, activeWriters, maxReaders, maxWriters atomic.Uint32

	var wg sync.WaitGroup
	wg.Add(readers + writers)

	for i := 0; i < readers; i++ {
		go func() {
			defer wg.Done()
			for j := uint64(0); j < perThread; j++ {
				lock.RLock()
				raiseMax(&maxReaders, activeReaders.Add(1))
				if data.a+1 != data.b {
					violations.Add(1)
				}
				reads.Add(1)
				for k := 0; k < readerWork; k++ {
					runtime.Gosched()
				}
				activeReaders.Add(^uint32(0))
				lock.RUnlock()
			}
		}()
	}

	for i := 0; i < writers; i++ {
		go func() {
			defer wg.Done()
			for j := uint64(0); j < perThread; j++ {
				lock.Lock()
				raiseMax(&maxWriters, activeWriters.Add(1))
				data.a++
				runtime.Gosched()
				data.b = data.a + 1
				writes.Add(1)
				activeWriters.Add(^uint32(0))
				lock.Unlock()
			}
		}()
	}
	wg.Wait()

	return RwResult{
		Reads:          reads.Load(),
		Writes:         writes.Load(),
		ExpectedWrites: uint64(writers) * perThread,
		MaxReaders:     maxReaders.Load(),
		MaxWriters:     maxWriters.Load(),
		Violations:     violations.Load(),
	}
}

func RunRwParallel(readers int, holdUs uint64) RwParallelResult {
	var lock RWLock
	active := atomic.Uint32{}
	maxActive := atomic.Uint32{}

	var wg sync.WaitGroup
	wg.Add(readers)
	for i := 0; i < readers; i++ {
		go func() {
			defer wg.Done()
			lock.RLock()
			raiseMax(&maxActive, active.Add(1))
			until := time.Now().Add(time.Duration(holdUs) * time.Microsecond)
			for time.Now().Before(until) {
			}
			active.Add(^uint32(0))
			lock.RUnlock()
		}()
	}
	wg.Wait()

	return RwParallelResult{MaxConcurrentReaders: maxActive.Load()}
}

func RunRwNostarve(readers int, durationMs uint64) RwNoStarveResult {
	var lock RWLock
	data := sharedData{a: 0, b: 1}
	stop := atomic.Bool{}
	acquisitions := atomic.Uint64{}
	maxWaitNs := atomic.Uint64{}

	start := time.Now()
	var wg sync.WaitGroup
	wg.Add(readers + 1)

	for i := 0; i < readers; i++ {
		go func() {
			defer wg.Done()
			for !stop.Load() {
				lock.RLock()
				if data.a+1 != data.b {
					panic("нарушен инвариант под читательской блокировкой")
				}
				lock.RUnlock()
			}
		}()
	}

	go func() {
		defer wg.Done()
		for !stop.Load() {
			before := time.Now()
			lock.Lock()
			waited := uint64(time.Since(before).Nanoseconds())
			for {
				previous := maxWaitNs.Load()
				if waited <= previous || maxWaitNs.CompareAndSwap(previous, waited) {
					break
				}
			}
			data.a++
			runtime.Gosched()
			data.b = data.a + 1
			acquisitions.Add(1)
			lock.Unlock()
		}
	}()

	time.Sleep(time.Duration(durationMs) * time.Millisecond)
	stop.Store(true)
	wg.Wait()

	return RwNoStarveResult{
		WriterAcquisitions: acquisitions.Load(),
		MaxWaitMs:          float64(maxWaitNs.Load()) / 1e6,
		TotalMs:            time.Since(start).Seconds() * 1000.0,
	}
}

func measureBench(lock locker, threads int, perThread uint64) BenchResult {
	var sink atomic.Uint64
	start := time.Now()

	var wg sync.WaitGroup
	wg.Add(threads)
	for i := 0; i < threads; i++ {
		go func() {
			defer wg.Done()
			for j := uint64(0); j < perThread; j++ {
				lock.Lock()
				sink.Add(1)
				lock.Unlock()
			}
		}()
	}
	wg.Wait()

	seconds := time.Since(start).Seconds()
	ops := uint64(threads) * perThread
	perSec := 0.0
	if seconds > 0 {
		perSec = float64(ops) / seconds
	}
	return BenchResult{Ops: ops, Seconds: seconds, OpsPerSec: perSec}
}

func RunBench(impl Impl, threads int, perThread uint64) BenchResult {
	switch impl {
	case ImplSpin:
		return measureBench(&SpinLock{}, threads, perThread)
	case ImplStd:
		return runBenchBaseline(threads, perThread)
	default:
		return measureBench(&Mutex{}, threads, perThread)
	}
}
