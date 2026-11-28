package solution

import (
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"unsafe"
)

func expectedSum(count uint64) uint64 {
	return count * (count + 1) / 2
}

func checkExactOnce[T queue64](t *testing.T, queue T, producers, consumers, items uint64) {
	t.Helper()
	total := producers * items
	seen := make([]atomic.Uint64, int(total))
	var invalid atomic.Bool
	var producersDone sync.WaitGroup
	var consumersDone sync.WaitGroup
	var allProducersDone atomic.Bool

	for producer := uint64(0); producer < producers; producer++ {
		producersDone.Add(1)
		go func(id uint64) {
			defer producersDone.Done()
			for index := uint64(0); index < items; index++ {
				value := id*items + index + 1
				for !queue.TryPush(value) {
					runtime.Gosched()
				}
			}
		}(producer)
	}
	for consumer := uint64(0); consumer < consumers; consumer++ {
		consumersDone.Add(1)
		go func() {
			defer consumersDone.Done()
			for {
				var value uint64
				if queue.TryPop(&value) {
					if value == 0 || value > total {
						invalid.Store(true)
					} else {
						seen[value-1].Add(1)
					}
					continue
				}
				if !allProducersDone.Load() {
					runtime.Gosched()
					continue
				}
				if !queue.TryPop(&value) {
					return
				}
				if value == 0 || value > total {
					invalid.Store(true)
				} else {
					seen[value-1].Add(1)
				}
			}
		}()
	}

	producersDone.Wait()
	allProducersDone.Store(true)
	consumersDone.Wait()

	if invalid.Load() {
		t.Fatal("получено значение вне уникального диапазона")
	}
	for index := range seen {
		if count := seen[index].Load(); count != 1 {
			t.Fatalf("значение %d выдано %d раз вместо 1", index+1, count)
		}
	}
	var extra uint64
	if queue.TryPop(&extra) {
		t.Fatalf("после завершения осталось значение %d", extra)
	}
}

type publishOnFailedPopQueue struct {
	queue64
	done       *atomic.Bool
	injected   bool
	pushFailed bool
}

func (q *publishOnFailedPopQueue) TryPop(value *uint64) bool {
	if !q.injected {
		q.injected = true
		if !q.queue64.TryPush(1) {
			q.pushFailed = true
		}
		q.done.Store(true)
		return false
	}
	return q.queue64.TryPop(value)
}

func TestConsumerRetriesAfterObservingDone(t *testing.T) {
	base, err := NewBoundedMpmcQueue(1)
	if err != nil {
		t.Fatal(err)
	}
	var done atomic.Bool
	queue := &publishOnFailedPopQueue{queue64: base, done: &done}
	stats := &consumerStats{}
	var invalid atomic.Bool

	consumeUntilDone(queue, stats, 1, &done, &invalid)

	if queue.pushFailed || invalid.Load() {
		t.Fatal("последний элемент не был корректно опубликован")
	}
	if stats.count != 1 || stats.sum != 1 {
		t.Fatalf("последний элемент потерян: count=%d sum=%d", stats.count, stats.sum)
	}
	var extra uint64
	if base.TryPop(&extra) {
		t.Fatalf("после drain остался элемент %d", extra)
	}
}

func TestLastElementStress(t *testing.T) {
	capacities := []uint64{1, 2, 3, 8}
	for iteration := 0; iteration < 1000; iteration++ {
		capacity := capacities[iteration%len(capacities)]
		result, err := RunQueue(1, 1, 1, capacity)
		if err != nil {
			t.Fatalf("итерация %d, ёмкость %d: %v", iteration, capacity, err)
		}
		if result.Produced != 1 || result.Consumed != 1 ||
			result.PushSum != 1 || result.PopSum != 1 || result.RemainingSum != 0 {
			t.Fatalf("итерация %d: неверный результат последнего элемента: %+v", iteration, result)
		}
	}
}

func TestRoundCapacity(t *testing.T) {
	tests := []struct {
		requested uint64
		expected  uint64
	}{
		{1, 1},
		{2, 2},
		{3, 4},
		{5, 8},
		{8, 8},
		{9, 16},
		{129, 256},
	}
	for _, test := range tests {
		if got, err := RoundCapacity(test.requested); err != nil || got != test.expected {
			t.Fatalf("RoundCapacity(%d) = %d, %v; ожидалось %d", test.requested, got, err, test.expected)
		}
	}
	if _, err := RoundCapacity(0); err == nil {
		t.Fatal("RoundCapacity(0) должен отклонить нулевую ёмкость")
	}
	if _, err := RoundCapacity(^uint64(0)); err == nil {
		t.Fatal("RoundCapacity должен отклонить ёмкость, которую нельзя округлить")
	}
	if _, err := NewBoundedMpmcQueue(0); err == nil {
		t.Fatal("конструктор должен отклонить нулевую ёмкость")
	}
	if _, err := NewBoundedMpmcQueue(^uint64(0)); err == nil {
		t.Fatal("конструктор должен отклонить слишком большую ёмкость")
	}
}

func TestSequenceDifferenceIsSigned(t *testing.T) {
	tests := []struct {
		sequence uint64
		position uint64
		expected int64
	}{
		{5, 7, -2},
		{7, 5, 2},
		{^uint64(0), 0, -1},
		{0, ^uint64(0), 1},
	}
	for _, test := range tests {
		if got := sequenceDifference(test.sequence, test.position); got != test.expected {
			t.Fatalf("sequenceDifference(%d, %d) = %d; ожидалось %d", test.sequence, test.position, got, test.expected)
		}
	}
}

func TestCacheLineLayout(t *testing.T) {
	if unsafe.Sizeof(cell{}) != cacheLineSize {
		t.Fatalf("размер ячейки %d, ожидалось 64", unsafe.Sizeof(cell{}))
	}
	if unsafe.Sizeof(paddedPosition{}) != cacheLineSize {
		t.Fatalf("размер позиции %d, ожидалось 64", unsafe.Sizeof(paddedPosition{}))
	}
	queue, err := NewBoundedMpmcQueue(8)
	if err != nil {
		t.Fatal(err)
	}
	enqueueAddress := uintptr(unsafe.Pointer(&queue.enqueue.value))
	dequeueAddress := uintptr(unsafe.Pointer(&queue.dequeue.value))
	if enqueueAddress%cacheLineSize != 0 || dequeueAddress%cacheLineSize != 0 {
		t.Fatalf("позиции не выровнены по 64 байта: %#x, %#x", enqueueAddress, dequeueAddress)
	}
	if enqueueAddress/cacheLineSize == dequeueAddress/cacheLineSize {
		t.Fatal("позиции записи и чтения находятся в одной строке кэша")
	}
	for index := range queue.cells {
		address := uintptr(unsafe.Pointer(&queue.cells[index].sequence))
		if address%cacheLineSize != 0 {
			t.Fatalf("ячейка %d не выровнена по 64 байта: %#x", index, address)
		}
		if index > 0 {
			previous := uintptr(unsafe.Pointer(&queue.cells[index-1].sequence))
			if address-previous != cacheLineSize {
				t.Fatalf("ячейки %d и %d не разделены строкой кэша", index-1, index)
			}
		}
	}
}

func TestBoundsAndReuse(t *testing.T) {
	queue, err := NewBoundedMpmcQueue(3)
	if err != nil {
		t.Fatal(err)
	}
	if queue.Capacity() != 4 {
		t.Fatalf("ёмкость %d, ожидалось 4", queue.Capacity())
	}
	var value uint64
	if queue.TryPop(&value) {
		t.Fatal("пустая очередь приняла TryPop")
	}
	for expected := uint64(1); expected <= 4; expected++ {
		if !queue.TryPush(expected) {
			t.Fatalf("отказ при записи элемента %d", expected)
		}
	}
	if queue.TryPush(5) {
		t.Fatal("полная очередь приняла лишний элемент")
	}
	for expected := uint64(1); expected <= 4; expected++ {
		if !queue.TryPop(&value) || value != expected {
			t.Fatalf("получено %d, ожидалось %d", value, expected)
		}
	}
	if queue.TryPop(&value) {
		t.Fatal("опустошённая очередь приняла TryPop")
	}
	if !queue.TryPush(99) || !queue.TryPop(&value) || value != 99 {
		t.Fatal("очередь не приняла элемент после опустошения")
	}

	result, err := RunBounds(5)
	if err != nil {
		t.Fatal(err)
	}
	if result.Requested != 5 || result.Capacity != 8 || result.Accepted != 8 ||
		!result.FullPushRefused || !result.EmptyPopRefused {
		t.Fatalf("неверный результат bounds: %+v", result)
	}
}

func TestCapacityOneStates(t *testing.T) {
	queue, err := NewBoundedMpmcQueue(1)
	if err != nil {
		t.Fatal(err)
	}
	var value uint64
	if queue.TryPop(&value) || !queue.TryPush(7) || queue.TryPush(8) ||
		!queue.TryPop(&value) || value != 7 || queue.TryPop(&value) {
		t.Fatal("вырожденная очередь ёмкости 1 нарушила empty/full")
	}

	queue.cells[0].sequence.Store(singleWriting)
	if queue.TryPush(8) || queue.TryPop(&value) {
		t.Fatal("состояние writing должно отклонять обе операции")
	}
	queue.cells[0].sequence.Store(singleReading)
	if queue.TryPush(8) || queue.TryPop(&value) {
		t.Fatal("состояние reading должно отклонять обе операции")
	}
	queue.cells[0].sequence.Store(singleEmpty)
	if !queue.TryPush(9) || !queue.TryPop(&value) || value != 9 {
		t.Fatal("очередь ёмкости 1 не восстановилась после промежуточных состояний")
	}
}

func TestRingWrapAndPositionWrap(t *testing.T) {
	queue, err := NewBoundedMpmcQueue(2)
	if err != nil {
		t.Fatal(err)
	}
	for round := uint64(0); round < 2000; round++ {
		if !queue.TryPush(round*2) || !queue.TryPush(round*2+1) || queue.TryPush(0) {
			t.Fatalf("нарушена граница на круге %d", round)
		}
		var value uint64
		if !queue.TryPop(&value) || value != round*2 ||
			!queue.TryPop(&value) || value != round*2+1 {
			t.Fatalf("нарушен FIFO на круге %d", round)
		}
	}

	queue, err = NewBoundedMpmcQueue(2)
	if err != nil {
		t.Fatal(err)
	}
	start := ^uint64(0) - 1
	queue.enqueue.value.Store(start)
	queue.dequeue.value.Store(start)
	queue.cells[0].sequence.Store(start)
	queue.cells[1].sequence.Store(start + 1)
	for _, expected := range []uint64{11, 22, 33} {
		if !queue.TryPush(expected) {
			t.Fatalf("отказ при записи %d рядом с переполнением", expected)
		}
		var value uint64
		if !queue.TryPop(&value) || value != expected {
			t.Fatalf("получено %d, ожидалось %d при переполнении", value, expected)
		}
	}
}

func TestFifo(t *testing.T) {
	tests := []struct {
		items    uint64
		capacity uint64
	}{
		{0, 1},
		{1, 1},
		{2000, 1},
		{2000, 3},
		{2000, 8},
	}
	for _, test := range tests {
		t.Run(fmt.Sprintf("items%d_cap%d", test.items, test.capacity), func(t *testing.T) {
			result, err := RunFifo(test.items, test.capacity)
			if err != nil {
				t.Fatal(err)
			}
			if result.Items != test.items || !result.Fifo {
				t.Fatalf("FIFO не сохранён: %+v", result)
			}
		})
	}
}

func TestMpmcMatrix(t *testing.T) {
	pairs := [][2]uint64{{1, 1}, {8, 1}, {1, 8}, {3, 5}, {4, 4}}
	capacities := []uint64{1, 2, 8, 16, 64, 128}
	const items = uint64(300)

	for _, pair := range pairs {
		for _, capacity := range capacities {
			t.Run(fmt.Sprintf("P%d_C%d_cap%d", pair[0], pair[1], capacity), func(t *testing.T) {
				result, err := RunQueue(pair[0], pair[1], items, capacity)
				if err != nil {
					t.Fatal(err)
				}
				total := pair[0] * items
				if result.Produced != total || result.Consumed != total ||
					result.PushSum != expectedSum(total) || result.PopSum != expectedSum(total) ||
					result.RemainingSum != 0 || result.Capacity != capacity {
					t.Fatalf("неверный результат MPMC: %+v", result)
				}
			})
		}
	}
}

func TestEmptyWorkload(t *testing.T) {
	result, err := RunQueue(3, 2, 0, 3)
	if err != nil {
		t.Fatal(err)
	}
	if result.Produced != 0 || result.Consumed != 0 || result.PushSum != 0 ||
		result.PopSum != 0 || result.RemainingSum != 0 || result.Capacity != 4 {
		t.Fatalf("неверный результат пустой нагрузки: %+v", result)
	}
}

func TestExactOnce(t *testing.T) {
	queue, err := NewBoundedMpmcQueue(8)
	if err != nil {
		t.Fatal(err)
	}
	checkExactOnce(t, queue, 4, 4, 1000)
}

func TestBackpressure(t *testing.T) {
	queue, err := NewBoundedMpmcQueue(4)
	if err != nil {
		t.Fatal(err)
	}
	for value := uint64(1); value <= 4; value++ {
		if !queue.TryPush(value) {
			t.Fatalf("отказ до заполнения ёмкости: %d", value)
		}
	}
	if queue.TryPush(5) {
		t.Fatal("полная очередь не создала обратное давление")
	}

	result, err := RunQueue(4, 1, 2000, 4)
	if err != nil {
		t.Fatal(err)
	}
	if result.Capacity != 4 || result.PushRetries == 0 {
		t.Fatalf("обратное давление не проявилось: %+v", result)
	}
	if result.Produced != 8000 || result.Consumed != 8000 ||
		result.PushSum != expectedSum(8000) || result.PopSum != expectedSum(8000) ||
		result.RemainingSum != 0 {
		t.Fatalf("потеря или дублирование под обратным давлением: %+v", result)
	}
}

func TestMutexBaseline(t *testing.T) {
	queue, err := NewBoundedMutexQueue(3)
	if err != nil {
		t.Fatal(err)
	}
	if queue.Capacity() != 4 {
		t.Fatalf("baseline ёмкость %d, ожидалось 4", queue.Capacity())
	}
	var value uint64
	if queue.TryPop(&value) {
		t.Fatal("пустой baseline принял TryPop")
	}
	for expected := uint64(1); expected <= 4; expected++ {
		if !queue.TryPush(expected) {
			t.Fatalf("baseline отказал при записи %d", expected)
		}
	}
	if queue.TryPush(5) {
		t.Fatal("полный baseline принял лишний элемент")
	}
	for expected := uint64(1); expected <= 4; expected++ {
		if !queue.TryPop(&value) || value != expected {
			t.Fatalf("baseline вернул %d вместо %d", value, expected)
		}
	}
	checkExactOnce(t, queue, 4, 4, 500)
}

func TestChannelBaseline(t *testing.T) {
	queue, err := NewBoundedChannelQueue(3)
	if err != nil {
		t.Fatal(err)
	}
	if queue.Capacity() != 4 {
		t.Fatalf("канальный baseline ёмкость %d, ожидалось 4", queue.Capacity())
	}
	checkExactOnce(t, queue, 3, 5, 300)
}

func TestBenchModes(t *testing.T) {
	for _, algorithm := range []string{"mpmc", "mutex", "channel"} {
		t.Run(algorithm, func(t *testing.T) {
			result, err := RunBench(algorithm, 2, 2, 200, 4)
			if err != nil {
				t.Fatal(err)
			}
			if result.Items != 400 || result.Seconds <= 0 || result.ItemsPerSec <= 0 {
				t.Fatalf("неверный результат bench: %+v", result)
			}
		})
	}
	if _, err := RunBench("unknown", 1, 1, 1, 1); err == nil {
		t.Fatal("неизвестный режим bench должен быть отклонён")
	}
}

func TestInvalidWorkload(t *testing.T) {
	if _, err := RunQueue(0, 1, 1, 1); err == nil {
		t.Fatal("ноль производителей должен быть отклонён")
	}
	if _, err := RunQueue(1, 0, 1, 1); err == nil {
		t.Fatal("ноль потребителей должен быть отклонён")
	}
	if _, err := RunQueue(^uint64(0), 1, 2, 1); err == nil {
		t.Fatal("переполнение общего числа элементов должно быть отклонено")
	}
}
