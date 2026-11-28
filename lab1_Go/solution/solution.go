package solution

import (
	"sync"
	"sync/atomic"
	"time"
)

type Ordering int

const (
	Relaxed Ordering = iota
	SeqCst
)

func ParseOrdering(text string) (Ordering, error) {
	switch text {
	case "relaxed":
		return Relaxed, nil
	case "seqcst":
		return SeqCst, nil
	}
	return SeqCst, &ArgError{Msg: "неизвестный порядок памяти: " + text}
}

type ArgError struct{ Msg string }

func (e *ArgError) Error() string { return e.Msg }

const CacheLine = 64

func IncrementFetchAdd(counter *atomic.Uint64, n uint64) {
	for i := uint64(0); i < n; i++ {
		counter.Add(1)
	}
}

func IncrementCAS(counter *atomic.Uint64, n uint64) {
	for i := uint64(0); i < n; i++ {
		for {
			current := counter.Load()
			if counter.CompareAndSwap(current, current+1) {
				break
			}
		}
	}
}

func RunCounter(threads int, n uint64, cas bool) uint64 {
	if threads <= 0 {
		return 0
	}

	var counter atomic.Uint64
	var wg sync.WaitGroup
	wg.Add(threads)
	for i := 0; i < threads; i++ {
		go func() {
			defer wg.Done()
			if cas {
				IncrementCAS(&counter, n)
			} else {
				IncrementFetchAdd(&counter, n)
			}
		}()
	}
	wg.Wait()
	return counter.Load()
}

type LitmusResult struct {
	Iterations uint64
	BothZero   uint64
	R1Only     uint64
	R2Only     uint64
	BothOne    uint64
}

type paddedInt32 struct {
	v int32
	_ [CacheLine - 4]byte
}

type paddedAtomicInt32 struct {
	v atomic.Int32
	_ [CacheLine - 4]byte
}

type paddedUint64 struct {
	v atomic.Uint64
	_ [CacheLine - 8]byte
}

func RunLitmusSeqCst(iterations uint64) LitmusResult {
	result := LitmusResult{Iterations: iterations}
	if iterations == 0 {
		return result
	}

	var x, y paddedAtomicInt32
	var start1, start2, done1, done2 paddedUint64
	var res1, res2 paddedAtomicInt32
	var stop atomic.Bool

	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		defer wg.Done()
		var round uint64
		for !stop.Load() {
			for start1.v.Load() == round {
				if stop.Load() {
					return
				}
			}
			round = start1.v.Load()
			if stop.Load() {
				return
			}

			x.v.Store(1)
			res1.v.Store(y.v.Load())
			done1.v.Store(round)
		}
	}()

	go func() {
		defer wg.Done()
		var round uint64
		for !stop.Load() {
			for start2.v.Load() == round {
				if stop.Load() {
					return
				}
			}
			round = start2.v.Load()
			if stop.Load() {
				return
			}

			y.v.Store(1)
			res2.v.Store(x.v.Load())
			done2.v.Store(round)
		}
	}()

	for round := uint64(1); round <= iterations; round++ {
		x.v.Store(0)
		y.v.Store(0)
		start1.v.Store(round)
		start2.v.Store(round)

		for done1.v.Load() != round {
		}
		for done2.v.Load() != round {
		}

		switch r1, r2 := res1.v.Load(), res2.v.Load(); {
		case r1 == 0 && r2 == 0:
			result.BothZero++
		case r1 == 1 && r2 == 0:
			result.R1Only++
		case r1 == 0 && r2 == 1:
			result.R2Only++
		default:
			result.BothOne++
		}
	}

	stop.Store(true)
	start1.v.Add(1)
	start2.v.Add(1)
	wg.Wait()
	return result
}

func xorshift32(state *uint32) uint32 {
	x := *state
	x ^= x << 13
	x ^= x >> 17
	x ^= x << 5
	*state = x
	return x
}

func randomDelay(state *uint32) uint32 {
	delay := 0
	for (xorshift32(state) & 7) != 0 && delay < 64 {
		delay++
	}
	for i := 0; i < delay; i++ {
		xorshift32(state)
	}
	return *state
}

func RunLitmusRelaxed(iterations uint64) LitmusResult {
	result := LitmusResult{Iterations: iterations}
	if iterations == 0 {
		return result
	}

	var x, y paddedInt32
	var start1, start2, done1, done2 paddedUint64
	var res1, res2 paddedInt32
	var stop atomic.Bool

	var wg sync.WaitGroup
	wg.Add(2)

	go func() {
		defer wg.Done()
		var round uint64
		var rng uint32 = 0x12345678
		var delaySink uint32
		var doneSink atomic.Uint32
		for !stop.Load() {
			for start1.v.Load() == round {
				if stop.Load() {
					doneSink.Store(delaySink)
					return
				}
			}
			round = start1.v.Load()
			if stop.Load() {
				doneSink.Store(delaySink)
				return
			}

			delaySink ^= randomDelay(&rng)
			x.v = 1
			res1.v = y.v
			done1.v.Store(round)
		}
		doneSink.Store(delaySink)
	}()

	go func() {
		defer wg.Done()
		var round uint64
		var rng uint32 = 0x87654321
		var delaySink uint32
		var doneSink atomic.Uint32
		for !stop.Load() {
			for start2.v.Load() == round {
				if stop.Load() {
					doneSink.Store(delaySink)
					return
				}
			}
			round = start2.v.Load()
			if stop.Load() {
				doneSink.Store(delaySink)
				return
			}

			delaySink ^= randomDelay(&rng)
			y.v = 1
			res2.v = x.v
			done2.v.Store(round)
		}
		doneSink.Store(delaySink)
	}()

	for round := uint64(1); round <= iterations; round++ {
		x.v = 0
		y.v = 0
		start1.v.Store(round)
		start2.v.Store(round)

		for done1.v.Load() != round {
		}
		for done2.v.Load() != round {
		}

		switch r1, r2 := res1.v, res2.v; {
		case r1 == 0 && r2 == 0:
			result.BothZero++
		case r1 == 1 && r2 == 0:
			result.R1Only++
		case r1 == 0 && r2 == 1:
			result.R2Only++
		default:
			result.BothOne++
		}
	}

	stop.Store(true)
	start1.v.Add(1)
	start2.v.Add(1)
	wg.Wait()
	return result
}

func RunLitmus(iterations uint64, order Ordering) LitmusResult {
	if order == Relaxed {
		return RunLitmusRelaxed(iterations)
	}
	return RunLitmusSeqCst(iterations)
}

type SpscQueue[T any] struct {
	buf  []T
	mask uint64

	_          [CacheLine]byte
	tail       atomic.Uint64
	cachedHead uint64

	_          [CacheLine]byte
	head       atomic.Uint64
	cachedTail uint64

	_ [CacheLine]byte
}

func NewSpscQueue[T any](requested uint64) *SpscQueue[T] {
	capacity := uint64(1)
	for capacity < requested {
		if capacity > ^uint64(0)>>1 {
			panic("слишком большая ёмкость очереди")
		}
		capacity <<= 1
	}
	return &SpscQueue[T]{
		buf:  make([]T, capacity),
		mask: capacity - 1,
	}
}

func (q *SpscQueue[T]) Capacity() uint64 { return uint64(len(q.buf)) }

func (q *SpscQueue[T]) TryPush(item T) bool {
	currentTail := q.tail.Load()

	if currentTail-q.cachedHead >= uint64(len(q.buf)) {
		q.cachedHead = q.head.Load()
		if currentTail-q.cachedHead >= uint64(len(q.buf)) {
			return false
		}
	}

	q.buf[currentTail&q.mask] = item
	q.tail.Store(currentTail + 1)
	return true
}

func (q *SpscQueue[T]) TryPop() (T, bool) {
	currentHead := q.head.Load()

	if currentHead == q.cachedTail {
		q.cachedTail = q.tail.Load()
		if currentHead == q.cachedTail {
			var zero T
			return zero, false
		}
	}

	item := q.buf[currentHead&q.mask]
	q.head.Store(currentHead + 1)
	return item, true
}

type SpscResult struct {
	Popped   uint64
	Sum      uint64
	Ordered  bool
	Capacity uint64
	Seconds  float64
}

func RunSpsc(capacity, items uint64) SpscResult {
	queue := NewSpscQueue[uint64](capacity)
	actualCapacity := queue.Capacity()

	start := time.Now()

	var wg sync.WaitGroup
	wg.Add(2)

	var popped, sum uint64
	ordered := true

	go func() {
		defer wg.Done()
		for value := uint64(1); value <= items; value++ {
			for !queue.TryPush(value) {
			}
		}
	}()

	go func() {
		defer wg.Done()
		expected := uint64(1)
		for popped < items {
			value, ok := queue.TryPop()
			if !ok {
				continue
			}
			if value != expected {
				ordered = false
			}
			expected++
			sum += value
			popped++
		}
	}()

	wg.Wait()
	elapsed := time.Since(start).Seconds()

	return SpscResult{
		Popped:   popped,
		Sum:      sum,
		Ordered:  ordered,
		Capacity: actualCapacity,
		Seconds:  elapsed,
	}
}

type BenchResult struct {
	Ops        uint64
	Seconds    float64
	OpsPerSec  float64
}

func BenchCounter(threads int, n uint64, cas bool) BenchResult {
	if threads <= 0 {
		return BenchResult{}
	}
	start := time.Now()
	RunCounter(threads, n, cas)
	seconds := time.Since(start).Seconds()

	ops := uint64(threads) * n
	perSec := 0.0
	if seconds > 0 {
		perSec = float64(ops) / seconds
	}
	return BenchResult{Ops: ops, Seconds: seconds, OpsPerSec: perSec}
}

func BenchSpsc(capacity, items uint64) BenchResult {
	result := RunSpsc(capacity, items)
	perSec := 0.0
	if result.Seconds > 0 {
		perSec = float64(items) / result.Seconds
	}
	return BenchResult{Ops: items, Seconds: result.Seconds, OpsPerSec: perSec}
}
