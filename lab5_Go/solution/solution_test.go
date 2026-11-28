package solution

import (
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"weak"
)

func TestDrainIsLIFO(t *testing.T) {
	result := RunDrain(1000)
	if result.Popped != 1000 {
		t.Fatalf("снято %d из 1000", result.Popped)
	}
	if !result.LIFO {
		t.Fatal("стек обязан отдавать элементы в обратном порядке")
	}
	if !result.EmptyPopFailed {
		t.Fatal("снятие с пустого стека обязано давать false")
	}
}

func TestPushPopSingleThread(t *testing.T) {
	stack := newGuardedStack()
	for value := uint64(1); value <= 5; value++ {
		stack.Push(value)
	}
	if value, ok := stack.Pop(); !ok || value != 5 {
		t.Fatalf("сняли %d, %v", value, ok)
	}
	if value, ok := stack.Pop(); !ok || value != 4 {
		t.Fatalf("сняли %d, %v", value, ok)
	}
	if stack.IsEmpty() {
		t.Fatal("в стеке ещё есть элементы")
	}
}

func TestConcurrentSumIsConsistent(t *testing.T) {
	for _, threads := range []int{1, 2, 8, 16, 33} {
		result := RunStack(threads, 2000, false)
		if result.Pushed != uint64(threads*2000) {
			t.Fatalf("уложено %d вместо %d", result.Pushed, threads*2000)
		}
		if result.PushSum != result.PopSum+result.RemainingSum {
			t.Fatalf("положено %d, снято %d, осталось %d",
				result.PushSum, result.PopSum, result.RemainingSum)
		}
		if result.RemainingSum != 0 {
			t.Fatalf("после слива осталось %d", result.RemainingSum)
		}
	}
}

func TestAbaIsReproducedWithoutProtection(t *testing.T) {
	result := RunAba("naive")
	if result.PushedSum != 7 || result.PoppedSum != 4 || result.RemainingSum != 5 {
		t.Fatalf("неверный сценарий ABA: %d, %d, %d",
			result.PushedSum, result.PoppedSum, result.RemainingSum)
	}
	if !result.Reproduced {
		t.Fatal("наивная версия обязана ловить ABA")
	}
}

func TestAbaIsPreventedByGCNoReuse(t *testing.T) {
	result := RunAba("guarded")
	if result.PushedSum != 7 || result.PoppedSum != 4 || result.RemainingSum != 3 {
		t.Fatalf("неверный защищённый сценарий: %d, %d, %d",
			result.PushedSum, result.PoppedSum, result.RemainingSum)
	}
	if result.Reproduced {
		t.Fatal("защищённая версия не должна ловить ABA")
	}
	if result.PushedSum != result.PoppedSum+result.RemainingSum {
		t.Fatal("арифметика разошлась")
	}
}

func TestMemoryStaysBoundedOnNaiveReuse(t *testing.T) {
	result := RunStack(8, 15_000, true)
	if result.Pushed != 120_000 {
		t.Fatalf("уложено %d вместо 120000", result.Pushed)
	}
	if result.Freed == 0 {
		t.Fatal("freed обязан отражать реальные возвраты в пул")
	}
	share := float64(result.Allocated) / float64(result.Pushed)
	if share > 0.20 {
		t.Fatalf("выделено %d узлов на %d укладок — это %.1f%%",
			result.Allocated, result.Pushed, share*100)
	}
}

func TestMemoryStaysBoundedOnGuardedNoReuse(t *testing.T) {
	result := RunStack(8, 15_000, false)
	if result.Pushed != 120_000 {
		t.Fatalf("уложено %d вместо 120000", result.Pushed)
	}
	if result.PushSum != result.PopSum+result.RemainingSum {
		t.Fatal("guarded-стек потерял или продублировал значения")
	}
	share := float64(result.Allocated) / float64(result.Pushed)
	if share > 0.20 {
		t.Fatalf("выделено %d блоков на %d укладок — это %.1f%%",
			result.Allocated, result.Pushed, share*100)
	}
}

func TestGuardedNoReuseAndGCCollection(t *testing.T) {
	stack := newGuardedStack()
	if stack.Pool() != nil {
		t.Fatal("guarded стек не должен содержать NodePool")
	}
	if stack.Reclamation() != "gc" {
		t.Fatalf("reclamation = %q, ожидалось gc", stack.Reclamation())
	}

	var retired weak.Pointer[Node]
	stack.Push(7)
	if value, ok := stack.PopGuardedWithHook(func(head, _ *Node) {
		retired = weak.Make(head)
	}); !ok || value != 7 {
		t.Fatalf("сняли %d, %v", value, ok)
	}

	for i := 0; i < guardedArenaChunkSize; i++ {
		stack.Push(uint64(i))
		if _, ok := stack.Pop(); !ok {
			t.Fatal("снятие не удалось")
		}
	}

	for i := 0; i < 20 && retired.Value() != nil; i++ {
		runtime.GC()
		runtime.Gosched()
	}
	if retired.Value() != nil {
		t.Fatal("GC не смог собрать снятый guarded-узел")
	}

	for i := 0; i < 1000; i++ {
		stack.Push(uint64(i))
		if _, ok := stack.Pop(); !ok {
			t.Fatal("снятие не удалось")
		}
	}
	const expectedBlocks = 5
	if stack.Allocated() != expectedBlocks || stack.Freed() != 1257 {
		t.Fatalf("allocated=%d freed=%d, ожидалось %d/1257",
			stack.Allocated(), stack.Freed(), expectedBlocks)
	}
}

func TestNaivePoolHasNoLeakedLiveNodes(t *testing.T) {
	stack, pool := newNaiveStack()
	for value := uint64(1); value <= 100; value++ {
		stack.Push(value)
	}
	for expected := uint64(100); expected > 0; expected-- {
		if value, ok := stack.PopNaive(); !ok || value != expected {
			t.Fatalf("сняли %d, %v, ожидалось %d", value, ok, expected)
		}
	}
	if pool.Allocated() != 100 || pool.Freed() != 100 || pool.FreeLen() != 100 {
		t.Fatalf("allocated=%d freed=%d free=%d",
			pool.Allocated(), pool.Freed(), pool.FreeLen())
	}
}

func TestConcurrentPushPopDoNotLoseElements(t *testing.T) {
	stack := newGuardedStack()
	var pushed atomic.Uint64
	var wg sync.WaitGroup
	wg.Add(4)

	for threadIndex := 0; threadIndex < 4; threadIndex++ {
		go func(index int) {
			defer wg.Done()
			for step := 0; step < 1000; step++ {
				stack.Push(uint64(index*1000 + step))
				pushed.Add(1)
			}
		}(threadIndex)
	}
	wg.Wait()

	if pushed.Load() != 4000 {
		t.Fatalf("уложено %d", pushed.Load())
	}
	count := 0
	for {
		if _, ok := stack.Pop(); !ok {
			break
		}
		count++
	}
	if count != 4000 {
		t.Fatalf("снято %d из 4000", count)
	}
}

func TestBenchReportsPositiveThroughput(t *testing.T) {
	result := RunBench(4, 2000, false)
	if result.Operations == 0 {
		t.Fatal("ни одной операции")
	}
	if result.OpsPerSec <= 0 {
		t.Fatalf("пропускная способность %f", result.OpsPerSec)
	}
}
