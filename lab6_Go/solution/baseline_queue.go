package solution

import (
	"sync"
)

type BoundedMutexQueue struct {
	mutex sync.Mutex
	mask  uint64
	cells []uint64
	head  uint64
	tail  uint64
}

func NewBoundedMutexQueue(requested uint64) (*BoundedMutexQueue, error) {
	capacity, err := RoundCapacity(requested)
	if err != nil {
		return nil, err
	}
	if err := checkCapacityAllocation(capacity, 8); err != nil {
		return nil, err
	}
	return &BoundedMutexQueue{
		mask:  capacity - 1,
		cells: make([]uint64, int(capacity)),
	}, nil
}

func (q *BoundedMutexQueue) Capacity() uint64 {
	return q.mask + 1
}

func (q *BoundedMutexQueue) TryPush(value uint64) bool {
	q.mutex.Lock()
	defer q.mutex.Unlock()
	if q.tail-q.head == q.mask+1 {
		return false
	}
	q.cells[q.tail&q.mask] = value
	q.tail++
	return true
}

func (q *BoundedMutexQueue) TryPop(value *uint64) bool {
	q.mutex.Lock()
	defer q.mutex.Unlock()
	if q.head == q.tail {
		return false
	}
	*value = q.cells[q.head&q.mask]
	q.head++
	return true
}

type BoundedChannelQueue struct {
	values   chan uint64
	capacity uint64
}

func NewBoundedChannelQueue(requested uint64) (*BoundedChannelQueue, error) {
	capacity, err := RoundCapacity(requested)
	if err != nil {
		return nil, err
	}
	if err := checkCapacityAllocation(capacity, cacheLineSize); err != nil {
		return nil, err
	}
	return &BoundedChannelQueue{
		values:   make(chan uint64, int(capacity)),
		capacity: capacity,
	}, nil
}

func (q *BoundedChannelQueue) Capacity() uint64 {
	return q.capacity
}

func (q *BoundedChannelQueue) TryPush(value uint64) bool {
	select {
	case q.values <- value:
		return true
	default:
		return false
	}
}

func (q *BoundedChannelQueue) TryPop(value *uint64) bool {
	select {
	case received := <-q.values:
		*value = received
		return true
	default:
		return false
	}
}
