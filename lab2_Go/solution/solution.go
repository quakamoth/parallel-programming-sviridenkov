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
	_      [cacheLine - 1]byte
}

var spinSeed atomic.Uint32

func xorshift32(state *uint32) uint32 {
	x := *state
	x ^= x << 13
	x ^= x >> 17
	x ^= x << 5
	*state = x
	return x
}

func (s *SpinLock) Lock() {
	if !s.locked.Swap(true) {
		return
	}
	rng := spinSeed.Add(0x6D2B79F5) | 1
	for backoff := uint32(1); ; {
		for s.locked.Load() {
			delay := backoff + xorshift32(&rng)%backoff
			for range delay {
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

const spinBeforePark = 64

type WaitQueue struct {
	guard SpinLock
	slots []chan struct{}
	_     [cacheLine]byte
}

func (q *WaitQueue) Push() (int, chan struct{}) {
	parked := make(chan struct{}, 1)
	q.guard.Lock()
	defer q.guard.Unlock()
	for i, ch := range q.slots {
		if ch == nil {
			q.slots[i] = parked
			return i, parked
		}
	}
	slot := len(q.slots)
	q.slots = append(q.slots, parked)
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
	q.guard.Lock()
	var target chan struct{}
	for i, ch := range q.slots {
		if ch != nil {
			target = ch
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
	mutexFree uint32 = iota
	mutexLocked
	mutexWaiting
)

type Mutex struct {
	state atomic.Uint32
	queue WaitQueue
	parks atomic.Uint64
	_     [cacheLine]byte
}

func (m *Mutex) Lock() {
	if m.TryLock() {
		return
	}
	for range spinBeforePark {
		if m.state.Load() == mutexFree && m.TryLock() {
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

func (m *Mutex) TryLock() bool   { return m.state.CompareAndSwap(mutexFree, mutexLocked) }
func (m *Mutex) Unlock()         { if m.state.Swap(mutexFree) != mutexLocked { m.queue.WakeOne() } }
func (m *Mutex) ParkCount() uint64 { return m.parks.Load() }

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
		cur := r.state.Load()
		if cur&writerBit != 0 || cur&readerMask == readerMask {
			return false
		}
		if r.state.CompareAndSwap(cur, cur+1) {
			return true
		}
	}
}

func (r *RWLock) parkUntil(tryAcquire func() bool) {
	for {
		slot, ch := r.queue.Push()
		if tryAcquire() {
			r.queue.Remove(slot, ch)
			return
		}
		r.queue.Park(ch)
		r.queue.Remove(slot, ch)
	}
}

func (r *RWLock) RLock() {
	for {
		for range spinBeforePark {
			if r.TryRLock() {
				return
			}
			if r.state.Load()&writerBit != 0 {
				break
			}
			runtime.Gosched()
		}
		slot, ch := r.queue.Push()
		if r.TryRLock() {
			r.queue.Remove(slot, ch)
			return
		}
		r.queue.Park(ch)
		r.queue.Remove(slot, ch)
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
	if !r.TryLock() {
		r.parkUntil(r.TryLock)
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
		prev := target.Load()
		if candidate <= prev || target.CompareAndSwap(prev, candidate) {
			return
		}
	}
}

type locker interface {
	TryLock() bool
	Lock()
	Unlock()
}

func runWithLock(lock locker, threads int, perThread uint64, body func()) float64 {
	start := time.Now()
	var wg sync.WaitGroup
	wg.Add(threads)
	for range threads {
		go func() {
			defer wg.Done()
			for range perThread {
				lock.Lock()
				body()
				lock.Unlock()
			}
		}()
	}
	wg.Wait()
	return time.Since(start).Seconds()
}

func measureMutex(lock locker, threads int, perThread uint64) MutexResult {
	var value, inside atomic.Uint64
	var maxInside atomic.Uint32
	sec := runWithLock(lock, threads, perThread, func() {
		raiseMax(&maxInside, uint32(inside.Add(1)))
		value.Add(1)
		inside.Add(^uint64(0))
	})
	return MutexResult{
		Total:     value.Load(),
		Expected:  uint64(threads) * perThread,
		MaxInside: maxInside.Load(),
		Seconds:   sec,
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
	check := func(cond bool, name string) {
		result.Checks++
		if !cond && result.OK {
			result.OK = false
			result.FailedAt = name
		}
	}
	checkExclusive := func(lock locker, prefix string) {
		check(lock.TryLock(), prefix+": свободный захватывается")
		check(!lock.TryLock(), prefix+": повторный захват проваливается")
		lock.Unlock()
		check(lock.TryLock(), prefix+": после Unlock снова захватывается")
		lock.Unlock()
	}

	var spin SpinLock
	checkExclusive(&spin, "spin")

	var mutex Mutex
	checkExclusive(&mutex, "mutex")
	func() {
		mutex.Lock()
		defer mutex.Unlock()
		check(!mutex.TryLock(), "defer: пока держим — TryLock проваливается")
	}()
	check(mutex.TryLock(), "defer: освобождение обязано сработать")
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
	var activeR, activeW, maxR, maxW atomic.Uint32

	var wg sync.WaitGroup
	wg.Add(readers + writers)
	for range readers {
		go func() {
			defer wg.Done()
			for range perThread {
				lock.RLock()
				raiseMax(&maxR, activeR.Add(1))
				if data.a+1 != data.b {
					violations.Add(1)
				}
				reads.Add(1)
				for range readerWork {
					runtime.Gosched()
				}
				activeR.Add(^uint32(0))
				lock.RUnlock()
			}
		}()
	}
	for range writers {
		go func() {
			defer wg.Done()
			for range perThread {
				lock.Lock()
				raiseMax(&maxW, activeW.Add(1))
				data.a++
				runtime.Gosched()
				data.b = data.a + 1
				writes.Add(1)
				activeW.Add(^uint32(0))
				lock.Unlock()
			}
		}()
	}
	wg.Wait()

	return RwResult{
		Reads:          reads.Load(),
		Writes:         writes.Load(),
		ExpectedWrites: uint64(writers) * perThread,
		MaxReaders:     maxR.Load(),
		MaxWriters:     maxW.Load(),
		Violations:     violations.Load(),
	}
}

func RunRwParallel(readers int, holdUs uint64) RwParallelResult {
	var lock RWLock
	var active, maxActive atomic.Uint32
	var wg sync.WaitGroup
	wg.Add(readers)
	for range readers {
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
	var stop atomic.Bool
	var acquisitions, maxWaitNs atomic.Uint64

	start := time.Now()
	var wg sync.WaitGroup
	wg.Add(readers + 1)
	for range readers {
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
				prev := maxWaitNs.Load()
				if waited <= prev || maxWaitNs.CompareAndSwap(prev, waited) {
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
	sec := runWithLock(lock, threads, perThread, func() { sink.Add(1) })
	ops := uint64(threads) * perThread
	perSec := 0.0
	if sec > 0 {
		perSec = float64(ops) / sec
	}
	return BenchResult{Ops: ops, Seconds: sec, OpsPerSec: perSec}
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
