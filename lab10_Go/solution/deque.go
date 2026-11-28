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
	top           atomic.Uint64
	_padTop       [56]byte
	bottom        atomic.Uint64
	_padBottom    [56]byte
	readers       atomic.Uint64
	_padReaders   [56]byte
	growing       atomic.Bool
	_padGrowing   [63]byte
	active        atomic.Pointer[ring]
	_padActive    [56]byte
	attempts      atomic.Uint64
	_padAttempts  [56]byte
	steals        atomic.Uint64
	_padSteals    [56]byte
	emptySteals   atomic.Uint64
	_padEmpty     [56]byte
	abortedSteals atomic.Uint64
	_padAborted   [56]byte

	rings []*ring
}

func NewWorkStealingDeque(initialCapacity uint64) *WorkStealingDeque {
	if initialCapacity == 0 {
		panic("ёмкость очереди должна быть положительной")
	}
	capacity := uint64(1)
	for capacity < initialCapacity {
		if capacity > ^uint64(0)/2 {
			panic("слишком большая ёмкость очереди")
		}
		capacity *= 2
	}
	first := newRing(capacity)
	deque := &WorkStealingDeque{rings: []*ring{first}}
	deque.active.Store(first)
	return deque
}

func (d *WorkStealingDeque) grow(bottom, top, additional uint64) {
	oldRing := d.rings[len(d.rings)-1]
	oldCapacity := oldRing.mask + 1

	d.growing.Store(true)
	for d.readers.Load() != 0 {
		runtime.Gosched()
	}
	top = d.top.Load()
	size := bottom - top
	if size <= oldCapacity && oldCapacity-size >= additional {
		d.growing.Store(false)
		return
	}

	newCapacity := oldCapacity
	for newCapacity <= size || newCapacity-size < additional {
		if newCapacity > ^uint64(0)/2 {
			panic("кольцевая очередь не может расти дальше")
		}
		newCapacity *= 2
	}

	newRing := newRing(newCapacity)
	for index := top; index < bottom; index++ {
		value := oldRing.slots[index&oldRing.mask].Load()
		newRing.slots[index&newRing.mask].Store(value)
	}
	d.rings = append(d.rings, newRing)
	d.active.Store(newRing)
	d.growing.Store(false)
}

func (d *WorkStealingDeque) Push(value uint64) {
	bottom := d.bottom.Load()
	top := d.top.Load()
	current := d.active.Load()
	if bottom-top > current.mask {
		d.grow(bottom, top, 1)
		current = d.active.Load()
	}
	current.slots[bottom&current.mask].Store(value)
	d.bottom.Store(bottom + 1)
}

func (d *WorkStealingDeque) PushPair(first, second uint64) {
	bottom := d.bottom.Load()
	top := d.top.Load()
	current := d.active.Load()
	if current.mask == 0 || bottom-top > current.mask-1 {
		d.grow(bottom, top, 2)
		current = d.active.Load()
	}
	current.slots[bottom&current.mask].Store(first)
	current.slots[(bottom+1)&current.mask].Store(second)
	d.bottom.Store(bottom + 2)
}

func fullBarrier(value *atomic.Uint64) {
	value.Add(0)
}

func (d *WorkStealingDeque) Pop() (uint64, bool) {
	oldBottom := d.bottom.Load()
	if oldBottom == 0 {
		return 0, false
	}
	bottom := oldBottom - 1
	d.bottom.Store(bottom)

	fullBarrier(&d.bottom)
	top := d.top.Load()
	if top > bottom {
		d.bottom.Store(bottom + 1)
		return 0, false
	}
	current := d.active.Load()
	value := current.slots[bottom&current.mask].Load()
	if top != bottom {
		return value, true
	}
	if !d.top.CompareAndSwap(top, top+1) {
		d.bottom.Store(bottom + 1)
		return 0, false
	}
	d.bottom.Store(bottom + 1)
	return value, true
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

	current := d.active.Load()
	top := d.top.Load()
	fullBarrier(&d.top)
	bottom := d.bottom.Load()
	if top >= bottom {
		d.emptySteals.Add(1)
		return StealResult{Status: StealEmpty}
	}
	value := current.slots[top&current.mask].Load()
	if !d.top.CompareAndSwap(top, top+1) {
		return d.abort()
	}
	d.steals.Add(1)
	return StealResult{Status: StealSuccess, Value: value}
}

func (d *WorkStealingDeque) abort() StealResult {
	d.abortedSteals.Add(1)
	return StealResult{Status: StealAbort}
}

func (d *WorkStealingDeque) Empty() bool {
	return d.top.Load() >= d.bottom.Load()
}

func (d *WorkStealingDeque) Size() uint64 {
	top := d.top.Load()
	bottom := d.bottom.Load()
	if bottom < top {
		return 0
	}
	return bottom - top
}

func (d *WorkStealingDeque) Capacity() uint64 {
	return d.active.Load().mask + 1
}

func (d *WorkStealingDeque) GrowthCount() uint64 {
	return uint64(len(d.rings) - 1)
}

func (d *WorkStealingDeque) RetainedBuffers() uint64 {
	return uint64(len(d.rings))
}

func (d *WorkStealingDeque) SuccessfulSteals() uint64 { return d.steals.Load() }
func (d *WorkStealingDeque) EmptySteals() uint64      { return d.emptySteals.Load() }
func (d *WorkStealingDeque) AbortedSteals() uint64    { return d.abortedSteals.Load() }
func (d *WorkStealingDeque) StealAttempts() uint64    { return d.attempts.Load() }
