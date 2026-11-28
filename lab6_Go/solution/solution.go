package solution

import (
	"errors"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"
)

const (
	cacheLineSize = 64

	singleEmpty   uint64 = 0
	singleFull    uint64 = 1
	singleWriting uint64 = 2
	singleReading uint64 = 3
)

type cell struct {
	sequence atomic.Uint64
	value    uint64
	_        [48]byte
}

type paddedPosition struct {
	value atomic.Uint64
	_     [56]byte
}

type BoundedMpmcQueue struct {
	mask    uint64
	cells   []cell
	enqueue *paddedPosition
	dequeue *paddedPosition
}

type QueueResult struct {
	Produced     uint64 `json:"produced"`
	Consumed     uint64 `json:"consumed"`
	PushSum      uint64 `json:"push_sum"`
	PopSum       uint64 `json:"pop_sum"`
	RemainingSum uint64 `json:"remaining_sum"`
	PushRetries  uint64 `json:"push_retries"`
	PopRetries   uint64 `json:"pop_retries"`
	Capacity     uint64 `json:"capacity"`
}

type BoundsResult struct {
	Requested       uint64 `json:"requested"`
	Capacity        uint64 `json:"capacity"`
	Accepted        uint64 `json:"accepted"`
	FullPushRefused bool   `json:"full_push_refused"`
	EmptyPopRefused bool   `json:"empty_pop_refused"`
}

type FifoResult struct {
	Items uint64 `json:"items"`
	Fifo  bool   `json:"fifo"`
}

type BenchResult struct {
	Items       uint64  `json:"items"`
	Seconds     float64 `json:"seconds"`
	ItemsPerSec float64 `json:"items_per_sec"`
}

type queue64 interface {
	TryPush(uint64) bool
	TryPop(*uint64) bool
	Capacity() uint64
}

type producerStats struct {
	retries uint64
	sum     uint64
	_       [48]byte
}

type consumerStats struct {
	count   uint64
	sum     uint64
	retries uint64
	_       [40]byte
}

func maxInt() int {
	return int(^uint(0) >> 1)
}

func RoundCapacity(requested uint64) (uint64, error) {
	if requested == 0 {
		return 0, errors.New("ёмкость должна быть больше нуля")
	}
	limit := uint64(maxInt())
	if requested > limit {
		return 0, errors.New("слишком большая ёмкость очереди")
	}

	capacity := uint64(1)
	for capacity < requested {
		if capacity > limit/2 {
			return 0, errors.New("слишком большая ёмкость очереди")
		}
		capacity *= 2
	}
	return capacity, nil
}

func checkCapacityAllocation(capacity, elementSize uint64) error {
	maxElements := uint64(maxInt()) / elementSize
	if maxElements == 0 || capacity > maxElements-1 {
		return errors.New("слишком большая ёмкость очереди")
	}
	return nil
}

func alignedCacheLines[T any](length int) []T {
	if length <= 0 {
		return nil
	}
	if length > maxInt()/cacheLineSize-1 {
		panic("solution: слишком большая длина среза")
	}

	size := unsafe.Sizeof(*new(T))
	if size != cacheLineSize {
		panic("solution: объект не занимает одну строку кэша")
	}
	raw := make([]byte, (length+1)*cacheLineSize)
	base := uintptr(unsafe.Pointer(&raw[0]))
	offset := int((cacheLineSize - base%cacheLineSize) % cacheLineSize)
	ptr := (*T)(unsafe.Add(unsafe.Pointer(&raw[0]), offset))
	return unsafe.Slice(ptr, length)
}

func sequenceDifference(sequence, position uint64) int64 {
	return int64(sequence - position)
}

func NewBoundedMpmcQueue(requested uint64) (*BoundedMpmcQueue, error) {
	capacity, err := RoundCapacity(requested)
	if err != nil {
		return nil, err
	}
	if err := checkCapacityAllocation(capacity, uint64(unsafe.Sizeof(cell{}))); err != nil {
		return nil, err
	}

	cells := alignedCacheLines[cell](int(capacity))
	positions := alignedCacheLines[paddedPosition](2)
	queue := &BoundedMpmcQueue{
		mask:    capacity - 1,
		cells:   cells,
		enqueue: &positions[0],
		dequeue: &positions[1],
	}
	for index := range cells {
		cells[index].sequence.Store(uint64(index))
	}
	return queue, nil
}

func (q *BoundedMpmcQueue) Capacity() uint64 {
	return q.mask + 1
}

func (q *BoundedMpmcQueue) TryPush(value uint64) bool {
	if q.mask == 0 {
		current := &q.cells[0]
		if !current.sequence.CompareAndSwap(singleEmpty, singleWriting) {
			return false
		}
		current.value = value
		current.sequence.Store(singleFull)
		return true
	}

	position := q.enqueue.value.Load()
	for {
		current := &q.cells[position&q.mask]
		sequence := current.sequence.Load()
		difference := sequenceDifference(sequence, position)
		switch {
		case difference == 0:
			if q.enqueue.value.CompareAndSwap(position, position+1) {
				current.value = value
				current.sequence.Store(position + 1)
				return true
			}
			position = q.enqueue.value.Load()
		case difference < 0:
			return false
		default:
			position = q.enqueue.value.Load()
		}
	}
}

func (q *BoundedMpmcQueue) TryPop(value *uint64) bool {
	if q.mask == 0 {
		current := &q.cells[0]
		if !current.sequence.CompareAndSwap(singleFull, singleReading) {
			return false
		}
		*value = current.value
		current.sequence.Store(singleEmpty)
		return true
	}

	position := q.dequeue.value.Load()
	for {
		current := &q.cells[position&q.mask]
		sequence := current.sequence.Load()
		difference := sequenceDifference(sequence, position+1)
		switch {
		case difference == 0:
			if q.dequeue.value.CompareAndSwap(position, position+1) {
				*value = current.value
				current.sequence.Store(position + q.mask + 1)
				return true
			}
			position = q.dequeue.value.Load()
		case difference < 0:
			return false
		default:
			position = q.dequeue.value.Load()
		}
	}
}

func validateWorkload(producers, consumers, items uint64) (uint64, error) {
	if producers == 0 || consumers == 0 {
		return 0, errors.New("число производителей и потребителей должно быть больше нуля")
	}
	if producers > uint64(maxInt()-1) || consumers > uint64(maxInt()-1) {
		return 0, errors.New("слишком большое число потоков")
	}
	if items != 0 && producers > ^uint64(0)/items {
		return 0, errors.New("слишком большое общее число элементов")
	}
	return producers * items, nil
}

func consumeUntilDone(queue queue64, stats *consumerStats, total uint64,
	allProducersDone *atomic.Bool, invalidValue *atomic.Bool) {
	for {
		var value uint64
		if !queue.TryPop(&value) {
			if !allProducersDone.Load() {
				stats.retries++
				runtime.Gosched()
				continue
			}
			if !queue.TryPop(&value) {
				return
			}
		}
		if value == 0 || value > total {
			invalidValue.Store(true)
		}
		stats.count++
		stats.sum += value
	}
}

func runQueue(queue queue64, producers, consumers, items uint64) (QueueResult, error) {
	total, err := validateWorkload(producers, consumers, items)
	if err != nil {
		return QueueResult{}, err
	}
	if total == 0 {
		return QueueResult{Capacity: queue.Capacity()}, nil
	}

	producerCounters := alignedCacheLines[producerStats](int(producers))
	consumerCounters := alignedCacheLines[consumerStats](int(consumers))

	var producersReady sync.WaitGroup
	producersReady.Add(int(producers))
	var producersDone sync.WaitGroup
	var consumersDone sync.WaitGroup
	var startProducers atomic.Bool
	var startConsumers atomic.Bool
	var allProducersDone atomic.Bool
	var backpressureSeen atomic.Bool
	var invalidValue atomic.Bool

	for producer := uint64(0); producer < producers; producer++ {
		producersDone.Add(1)
		go func(id uint64) {
			defer producersDone.Done()
			producersReady.Done()
			for !startProducers.Load() {
				runtime.Gosched()
			}

			stats := &producerCounters[id]
			for index := uint64(0); index < items; index++ {
				value := id*items + index + 1
				for !queue.TryPush(value) {
					stats.retries++
					if !backpressureSeen.Load() {
						backpressureSeen.Store(true)
					}
					runtime.Gosched()
				}
				stats.sum += value
			}
		}(producer)
	}

	for consumer := uint64(0); consumer < consumers; consumer++ {
		consumersDone.Add(1)
		go func(id uint64) {
			defer consumersDone.Done()
			for !startConsumers.Load() {
				runtime.Gosched()
			}

			stats := &consumerCounters[id]
			consumeUntilDone(queue, stats, total, &allProducersDone, &invalidValue)
		}(consumer)
	}

	producersReady.Wait()
	startProducers.Store(true)
	if total > queue.Capacity() {
		for !backpressureSeen.Load() {
			runtime.Gosched()
		}
	}
	startConsumers.Store(true)

	producersDone.Wait()
	allProducersDone.Store(true)
	consumersDone.Wait()

	var pushSum, pushRetries uint64
	for index := range producerCounters {
		pushSum += producerCounters[index].sum
		pushRetries += producerCounters[index].retries
	}
	var consumed, popSum, popRetries uint64
	for index := range consumerCounters {
		consumed += consumerCounters[index].count
		popSum += consumerCounters[index].sum
		popRetries += consumerCounters[index].retries
	}

	var remainingSum uint64
	var remainingCount uint64
	for {
		var value uint64
		if !queue.TryPop(&value) {
			break
		}
		remainingSum += value
		remainingCount++
	}

	if invalidValue.Load() {
		return QueueResult{}, errors.New("очередь вернула значение вне уникального диапазона")
	}
	if consumed != total {
		return QueueResult{}, fmt.Errorf("потребители получили %d элементов вместо %d", consumed, total)
	}
	if pushSum != popSum {
		return QueueResult{}, fmt.Errorf("суммы производителей и потребителей различаются: %d и %d", pushSum, popSum)
	}
	if remainingCount != 0 || remainingSum != 0 {
		return QueueResult{}, fmt.Errorf("после завершения в очереди осталось %d элементов", remainingCount)
	}

	return QueueResult{
		Produced:     total,
		Consumed:     consumed,
		PushSum:      pushSum,
		PopSum:       popSum,
		RemainingSum: remainingSum,
		PushRetries:  pushRetries,
		PopRetries:   popRetries,
		Capacity:     queue.Capacity(),
	}, nil
}

func RunQueue(producers, consumers, items, requestedCapacity uint64) (QueueResult, error) {
	if _, err := validateWorkload(producers, consumers, items); err != nil {
		return QueueResult{}, err
	}
	queue, err := NewBoundedMpmcQueue(requestedCapacity)
	if err != nil {
		return QueueResult{}, err
	}
	return runQueue(queue, producers, consumers, items)
}

func RunStress(producers, consumers, items uint64) (QueueResult, error) {
	return RunQueue(producers, consumers, items, 64)
}

func RunBounds(requested uint64) (BoundsResult, error) {
	queue, err := NewBoundedMpmcQueue(requested)
	if err != nil {
		return BoundsResult{}, err
	}

	var value uint64
	emptyPopRefused := !queue.TryPop(&value)
	var accepted uint64
	for queue.TryPush(accepted + 1) {
		accepted++
	}
	fullPushRefused := !queue.TryPush(accepted + 1)
	if accepted != queue.Capacity() {
		return BoundsResult{}, errors.New("очередь приняла не всю заявленную ёмкость")
	}

	for expected := uint64(1); expected <= accepted; expected++ {
		if !queue.TryPop(&value) || value != expected {
			return BoundsResult{}, errors.New("нарушен порядок при проверке границ")
		}
	}
	if !queue.TryPush(accepted + 1) {
		return BoundsResult{}, errors.New("очередь не приняла элемент после опустошения")
	}
	if !queue.TryPop(&value) || value != accepted+1 || queue.TryPop(&value) {
		return BoundsResult{}, errors.New("очередь некорректно работает после повторного заполнения")
	}

	return BoundsResult{
		Requested:       requested,
		Capacity:        queue.Capacity(),
		Accepted:        accepted,
		FullPushRefused: fullPushRefused,
		EmptyPopRefused: emptyPopRefused,
	}, nil
}

func RunFifo(items, requestedCapacity uint64) (FifoResult, error) {
	queue, err := NewBoundedMpmcQueue(requestedCapacity)
	if err != nil {
		return FifoResult{}, err
	}
	if items == 0 {
		return FifoResult{Items: 0, Fifo: true}, nil
	}

	var producerDone sync.WaitGroup
	producerDone.Add(1)
	go func() {
		defer producerDone.Done()
		for index := uint64(0); index < items; index++ {
			value := index + 1
			for !queue.TryPush(value) {
				runtime.Gosched()
			}
		}
	}()

	fifo := true
	for index := uint64(0); index < items; index++ {
		var value uint64
		for !queue.TryPop(&value) {
			runtime.Gosched()
		}
		if value != index+1 {
			fifo = false
		}
	}
	producerDone.Wait()

	var extra uint64
	if queue.TryPop(&extra) {
		fifo = false
	}
	return FifoResult{Items: items, Fifo: fifo}, nil
}

func RunBench(algorithm string, producers, consumers, items, requestedCapacity uint64) (BenchResult, error) {
	if _, err := validateWorkload(producers, consumers, items); err != nil {
		return BenchResult{}, err
	}

	start := time.Now()
	var result QueueResult
	var err error
	switch algorithm {
	case "mpmc":
		result, err = RunQueue(producers, consumers, items, requestedCapacity)
	case "mutex":
		var queue *BoundedMutexQueue
		queue, err = NewBoundedMutexQueue(requestedCapacity)
		if err == nil {
			result, err = runQueue(queue, producers, consumers, items)
		}
	case "channel":
		var queue *BoundedChannelQueue
		queue, err = NewBoundedChannelQueue(requestedCapacity)
		if err == nil {
			result, err = runQueue(queue, producers, consumers, items)
		}
	default:
		return BenchResult{}, errors.New("ожидалось mpmc|mutex|channel")
	}
	if err != nil {
		return BenchResult{}, err
	}

	seconds := time.Since(start).Seconds()
	itemsPerSec := 0.0
	if seconds > 0 {
		itemsPerSec = float64(result.Consumed) / seconds
	}
	return BenchResult{
		Items:       result.Consumed,
		Seconds:     seconds,
		ItemsPerSec: itemsPerSec,
	}, nil
}
