package solution

import (
	"fmt"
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
	return SeqCst, fmt.Errorf("неизвестный порядок памяти: %s", text)
}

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

func runLitmusDriver(iterations uint64, reset func(), step [2]func() int32) LitmusResult {
	result := LitmusResult{Iterations: iterations}
	if iterations == 0 {
		return result
	}

	var start, done [2]paddedUint64
	var res [2]paddedAtomicInt32
	var stop atomic.Bool
	var wg sync.WaitGroup
	wg.Add(2)

	for side := range 2 {
		go func(id int) {
			defer wg.Done()
			var round uint64
			for !stop.Load() {
				for start[id].v.Load() == round {
					if stop.Load() {
						return
					}
				}
				round = start[id].v.Load()
				if stop.Load() {
					return
				}
				res[id].v.Store(step[id]())
				done[id].v.Store(round)
			}
		}(side)
	}

	for round := uint64(1); round <= iterations; round++ {
		reset()
		start[0].v.Store(round)
		start[1].v.Store(round)

		for done[0].v.Load() != round {
		}
		for done[1].v.Load() != round {
		}

		switch r1, r2 := res[0].v.Load(), res[1].v.Load(); {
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
	start[0].v.Add(1)
	start[1].v.Add(1)
	wg.Wait()
	return result
}

func RunLitmusSeqCst(iterations uint64) LitmusResult {
	var x, y paddedAtomicInt32
	return runLitmusDriver(
		iterations,
		func() { x.v.Store(0); y.v.Store(0) },
		[2]func() int32{
			func() int32 { x.v.Store(1); return y.v.Load() },
			func() int32 { y.v.Store(1); return x.v.Load() },
		},
	)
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
	for range delay {
		xorshift32(state)
	}
	return *state
}

func RunLitmusRelaxed(iterations uint64) LitmusResult {
	var x, y paddedInt32
	makeSide := func(seed uint32, own, peer *paddedInt32) func() int32 {
		rng := seed
		var local uint32
		var sink atomic.Uint32
		return func() int32 {
			local ^= randomDelay(&rng)
			own.v = 1
			got := peer.v
			sink.Store(local)
			return got
		}
	}
	return runLitmusDriver(
		iterations,
		func() { x.v = 0; y.v = 0 },
		[2]func() int32{makeSide(0x12345678, &x, &y), makeSide(0x87654321, &y, &x)},
	)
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
	_          [CacheLine]byte
	cachedHead uint64

	_          [CacheLine]byte
	head       atomic.Uint64
	_          [CacheLine]byte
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

	var zero T
	item := q.buf[currentHead&q.mask]
	q.buf[currentHead&q.mask] = zero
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
