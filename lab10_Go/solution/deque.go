package solution

import (
	"runtime"
	"sync/atomic"
)

type StealStatus uint8

const (
	StealSuccess StealStatus = iota
	StealEmpty
	StealAbort
)

type StealResult struct {
	Status StealStatus
	Value  uint64
}

type paddedU64 struct {
	atomic.Uint64
	_ [56]byte
}

type ring struct {
	slots []atomic.Uint64
	mask  uint64
}

func newRing(capacity uint64) *ring {
	return &ring{
		slots: make([]atomic.Uint64, int(capacity)),
		mask:  capacity - 1,
	}
}

type WorkStealingDeque struct {
	top           paddedU64
	bottom        paddedU64
	readers       paddedU64
	growing       atomic.Bool
	_             [63]byte
	active        atomic.Pointer[ring]
	_             [56]byte
	attempts      paddedU64
	steals        paddedU64
	abortedSteals paddedU64
	// Удерживаем старые буферы до конца жизни дека, чтобы вор при Steal не читал освобождённое.
	rings []*ring
}

func NewWorkStealingDeque(initialCapacity uint64) *WorkStealingDeque {
	if initialCapacity == 0 {
		panic("ёмкость дека должна быть больше нуля")
	}
	capacity := uint64(1)
	for capacity < initialCapacity {
		if capacity > ^uint64(0)>>1 {
			panic("переполнение ёмкости дека")
		}
		capacity *= 2
	}
	first := newRing(capacity)
	d := &WorkStealingDeque{rings: []*ring{first}}
	d.active.Store(first)
	return d
}

func (d *WorkStealingDeque) grow(bottom, need uint64) {
	oldRing := d.rings[len(d.rings)-1]
	oldCap := oldRing.mask + 1

	d.growing.Store(true)
	for d.readers.Load() != 0 {
		runtime.Gosched()
	}
	top := d.top.Load()
	size := bottom - top
	if size <= oldCap && oldCap-size >= need {
		d.growing.Store(false)
		return
	}

	newCap := oldCap
	for newCap <= size || newCap-size < need {
		if newCap > ^uint64(0)>>1 {
			panic("переполнение ёмкости дека")
		}
		newCap *= 2
	}
	newRing := newRing(newCap)
	for i := top; i < bottom; i++ {
		newRing.slots[i&newRing.mask].Store(oldRing.slots[i&oldRing.mask].Load())
	}
	d.rings = append(d.rings, newRing)
	d.active.Store(newRing)
	d.growing.Store(false)
}

func (d *WorkStealingDeque) ensureRing(bottom, top, need uint64) *ring {
	cur := d.active.Load()
	size := bottom - top
	capacity := cur.mask + 1
	if size > capacity || capacity-size < need {
		d.grow(bottom, need)
		cur = d.active.Load()
	}
	return cur
}

func (d *WorkStealingDeque) Push(value uint64) {
	b := d.bottom.Load()
	t := d.top.Load()
	cur := d.ensureRing(b, t, 1)
	cur.slots[b&cur.mask].Store(value)
	d.bottom.Store(b + 1)
}

func (d *WorkStealingDeque) PushPair(first, second uint64) {
	b := d.bottom.Load()
	t := d.top.Load()
	cur := d.ensureRing(b, t, 2)
	cur.slots[b&cur.mask].Store(first)
	cur.slots[(b+1)&cur.mask].Store(second)
	d.bottom.Store(b + 2)
}

func (d *WorkStealingDeque) Pop() (uint64, bool) {
	oldB := d.bottom.Load()
	if oldB == 0 {
		return 0, false
	}
	b := oldB - 1
	// В модели памяти Go все операции sync/atomic уже seq_cst: Store(bottom)
	// и последующий Load(top) не требуют дополнительного RMW-барьера.
	d.bottom.Store(b)
	t := d.top.Load()
	if t > b {
		d.bottom.Store(b + 1)
		return 0, false
	}
	cur := d.active.Load()
	val := cur.slots[b&cur.mask].Load()
	if t != b {
		return val, true
	}
	won := d.top.CompareAndSwap(t, t+1)
	d.bottom.Store(b + 1)
	return val, won
}

func (d *WorkStealingDeque) Steal() StealResult {
	d.attempts.Add(1)
	if d.growing.Load() {
		return d.abort()
	}
	d.readers.Add(1)
	defer d.readers.Add(^uint64(0))
	if d.growing.Load() {
		return d.abort()
	}

	cur := d.active.Load()
	t := d.top.Load()
	b := d.bottom.Load()
	if t >= b {
		return StealResult{Status: StealEmpty}
	}
	val := cur.slots[t&cur.mask].Load()
	if !d.top.CompareAndSwap(t, t+1) {
		return d.abort()
	}
	d.steals.Add(1)
	return StealResult{Status: StealSuccess, Value: val}
}

func (d *WorkStealingDeque) abort() StealResult {
	d.abortedSteals.Add(1)
	return StealResult{Status: StealAbort}
}

func (d *WorkStealingDeque) Empty() bool             { return d.top.Load() >= d.bottom.Load() }
func (d *WorkStealingDeque) Capacity() uint64        { return d.active.Load().mask + 1 }
func (d *WorkStealingDeque) GrowthCount() uint64     { return uint64(len(d.rings) - 1) }
func (d *WorkStealingDeque) RetainedBuffers() uint64 { return uint64(len(d.rings)) }
func (d *WorkStealingDeque) SuccessfulSteals() uint64 { return d.steals.Load() }
func (d *WorkStealingDeque) AbortedSteals() uint64    { return d.abortedSteals.Load() }
func (d *WorkStealingDeque) StealAttempts() uint64    { return d.attempts.Load() }
