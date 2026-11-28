package solution

import (
	"sync/atomic"
	"testing"
)

func TestCounterZeroThreads(t *testing.T) {
	if got := RunCounter(0, 1000, false); got != 0 {
		t.Fatalf("получено %d, ожидалось 0", got)
	}
}

func TestCounterOneThread(t *testing.T) {
	if got := RunCounter(1, 10000, false); got != 10000 {
		t.Fatalf("получено %d, ожидалось 10000", got)
	}
}

func TestCounterOneThreadCAS(t *testing.T) {
	if got := RunCounter(1, 10000, true); got != 10000 {
		t.Fatalf("получено %d, ожидалось 10000", got)
	}
}

func TestCounterTwoThreads(t *testing.T) {
	if got := RunCounter(2, 20000, false); got != 40000 {
		t.Fatalf("получено %d, ожидалось 40000", got)
	}
}

func TestCounterEightThreadsCAS(t *testing.T) {
	if got := RunCounter(8, 10000, true); got != 80000 {
		t.Fatalf("получено %d, ожидалось 80000", got)
	}
}

func TestCounterSixteenThreads(t *testing.T) {
	if got := RunCounter(16, 5000, false); got != 80000 {
		t.Fatalf("получено %d, ожидалось 80000", got)
	}
}

func TestCounterThirtyThreeThreadsCAS(t *testing.T) {
	if got := RunCounter(33, 2000, true); got != 66000 {
		t.Fatalf("получено %d, ожидалось 66000", got)
	}
}

func TestCounterHelpersAreUsableDirectly(t *testing.T) {
	var counter atomic.Uint64
	IncrementFetchAdd(&counter, 5)
	IncrementCAS(&counter, 7)
	if counter.Load() != 12 {
		t.Fatalf("получено %d, ожидалось 12", counter.Load())
	}
}

func TestLitmusSeqCstNeverShowsBothZero(t *testing.T) {
	const n = 2000
	result := RunLitmusSeqCst(n)

	if result.Iterations != n {
		t.Fatalf("раундов %d, ожидалось %d", result.Iterations, n)
	}
	if result.BothZero != 0 {
		t.Fatalf("при строгом порядке исход (0,0) запрещён, получено %d", result.BothZero)
	}
	total := result.BothZero + result.R1Only + result.R2Only + result.BothOne
	if total != n {
		t.Fatalf("сумма исходов %d, ожидалось %d", total, n)
	}
}

func TestSpscCapacityRounding(t *testing.T) {
	cases := []struct{ requested, want uint64 }{
		{1, 1}, {5, 8}, {16, 16}, {17, 32}, {0, 1},
	}
	for _, c := range cases {
		queue := NewSpscQueue[uint64](c.requested)
		if got := queue.Capacity(); got != c.want {
			t.Fatalf("ёмкость для %d: получено %d, ожидалось %d", c.requested, got, c.want)
		}
	}
}

func TestSpscCapacityOne(t *testing.T) {
	queue := NewSpscQueue[uint64](1)
	if queue.Capacity() != 1 {
		t.Fatalf("ёмкость %d, ожидалось 1", queue.Capacity())
	}

	if _, ok := queue.TryPop(); ok {
		t.Fatal("пустая очередь не должна отдавать элемент")
	}
	if !queue.TryPush(42) {
		t.Fatal("первый push обязан пройти")
	}
	if queue.TryPush(43) {
		t.Fatal("второй push обязан провалиться: ёмкость 1")
	}
	if value, ok := queue.TryPop(); !ok || value != 42 {
		t.Fatalf("получено (%d, %t), ожидалось (42, true)", value, ok)
	}
	if _, ok := queue.TryPop(); ok {
		t.Fatal("опустевшая очередь не должна отдавать элемент")
	}
}

func TestSpscNonBlockingOverflow(t *testing.T) {
	queue := NewSpscQueue[uint64](4)
	for i := uint64(0); i < 4; i++ {
		if !queue.TryPush(i) {
			t.Fatalf("push %d обязан пройти", i)
		}
	}
	if queue.TryPush(100) {
		t.Fatal("переполнение обязано вернуть false")
	}
	for i := uint64(0); i < 4; i++ {
		if value, ok := queue.TryPop(); !ok || value != i {
			t.Fatalf("получено (%d, %t), ожидалось (%d, true)", value, ok, i)
		}
	}
}

func TestSpscProducerConsumerFIFO(t *testing.T) {
	const items = 50000
	result := RunSpsc(16, items)

	if result.Popped != items {
		t.Fatalf("извлечено %d, ожидалось %d", result.Popped, items)
	}
	if !result.Ordered {
		t.Fatal("нарушен порядок FIFO")
	}
	want := uint64(items) * (items + 1) / 2
	if result.Sum != want {
		t.Fatalf("сумма %d, ожидалось %d", result.Sum, want)
	}
	if result.Capacity != 16 {
		t.Fatalf("ёмкость %d, ожидалось 16", result.Capacity)
	}
}

func TestSpscZeroItems(t *testing.T) {
	result := RunSpsc(8, 0)
	if result.Popped != 0 || result.Sum != 0 || !result.Ordered {
		t.Fatalf("неожиданный результат: %+v", result)
	}
	if result.Capacity != 8 {
		t.Fatalf("ёмкость %d, ожидалось 8", result.Capacity)
	}
}

func TestBenchCounter(t *testing.T) {
	result := BenchCounter(4, 10000, false)
	if result.Ops != 40000 {
		t.Fatalf("операций %d, ожидалось 40000", result.Ops)
	}
	if result.OpsPerSec <= 0 {
		t.Fatal("пропускная способность обязана быть положительной")
	}
}

func TestBenchSpsc(t *testing.T) {
	result := BenchSpsc(64, 10000)
	if result.Ops != 10000 {
		t.Fatalf("элементов %d, ожидалось 10000", result.Ops)
	}
	if result.OpsPerSec <= 0 {
		t.Fatal("пропускная способность обязана быть положительной")
	}
}
