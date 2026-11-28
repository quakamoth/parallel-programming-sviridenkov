package solution

import (
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
)

func checkFib(t *testing.T, n uint32, threads int, mode SchedulerMode) {
	t.Helper()
	report, err := RunFib(n, threads, mode)
	if err != nil {
		t.Fatalf("RunFib(%d, %d, %s): %v", n, threads, mode, err)
	}
	if !report.Correct {
		t.Fatalf("неверный отчёт: %+v", report)
	}
	if report.Result != FibonacciExpected(n) || report.Expected != FibonacciExpected(n) {
		t.Fatalf("fib(%d): result=%d expected=%d", n, report.Result, report.Expected)
	}
	if report.Tasks != FibonacciTaskCount(n) || report.Pending != 0 {
		t.Fatalf("tasks=%d expected=%d pending=%d", report.Tasks, FibonacciTaskCount(n), report.Pending)
	}
	if report.Threads != threads || len(report.PerWorker) != threads {
		t.Fatalf("threads=%d per_worker=%v", report.Threads, report.PerWorker)
	}
	if mode == ModeShared && (report.Steals != 0 || report.Attempts != 0) {
		t.Fatalf("shared выполнил кражи: %+v", report)
	}
}

func checkSteal(t *testing.T, thieves uint64) {
	t.Helper()
	const items = 200_000
	report, err := RunSteal(thieves, items)
	if err != nil {
		t.Fatalf("RunSteal(%d, %d): %v", thieves, items, err)
	}
	if !report.Correct {
		t.Fatalf("неверный отчёт: %+v", report)
	}
	if report.Pushed != items || report.Retrieved != items || report.Unique != items || report.Duplicates != 0 {
		t.Fatalf("потери или удвоения: %+v", report)
	}
	if report.Sum != report.ExpectedSum || report.Xor != report.ExpectedXor {
		t.Fatalf("неверная сумма/XOR: %+v", report)
	}
	if report.Steals == 0 {
		t.Fatalf("кражи не произошли: %+v", report)
	}
}

func TestOwnerLIFOEmptyGrowthAndRetainedBuffers(t *testing.T) {
	queue := NewWorkStealingDeque(16)
	if queue.Capacity() != 16 || !queue.Empty() {
		t.Fatalf("capacity=%d empty=%v", queue.Capacity(), queue.Empty())
	}
	if _, ok := queue.Pop(); ok {
		t.Fatal("пустая очередь вернула элемент")
	}
	for value := uint64(1); value <= 40; value++ {
		queue.Push(value)
	}
	if queue.GrowthCount() == 0 || queue.Capacity() < 64 {
		t.Fatalf("рост не произошёл: growth=%d capacity=%d", queue.GrowthCount(), queue.Capacity())
	}
	if queue.RetainedBuffers() != queue.GrowthCount()+1 {
		t.Fatalf("retained=%d growth=%d", queue.RetainedBuffers(), queue.GrowthCount())
	}
	for value := uint64(40); value > 0; value-- {
		got, ok := queue.Pop()
		if !ok || got != value {
			t.Fatalf("pop=%d,%v expected=%d", got, ok, value)
		}
	}
	if !queue.Empty() {
		t.Fatal("очередь не пуста")
	}
	if _, ok := queue.Pop(); ok {
		t.Fatal("повторный pop пустой очереди вернул элемент")
	}
}

func TestPairPublicationLIFOFIFOAndCapacityOneGrowth(t *testing.T) {
	queue := NewWorkStealingDeque(1)
	queue.PushPair(1, 2)
	if queue.Capacity() != 2 || queue.RetainedBuffers() != 2 {
		t.Fatalf("capacity=%d retained=%d", queue.Capacity(), queue.RetainedBuffers())
	}
	stolen := queue.Steal()
	if stolen.Status != StealSuccess || stolen.Value != 1 {
		t.Fatalf("steal=%+v", stolen)
	}
	if got, ok := queue.Pop(); !ok || got != 2 {
		t.Fatalf("pop=%d,%v", got, ok)
	}
	for value := uint64(1); value <= 100; value++ {
		queue.PushPair(2*value-1, 2*value)
	}
	if queue.GrowthCount() <= 1 {
		t.Fatalf("growth=%d", queue.GrowthCount())
	}
	for value := uint64(100); value > 0; value-- {
		if got, ok := queue.Pop(); !ok || got != 2*value {
			t.Fatalf("pop=%d,%v expected=%d", got, ok, 2*value)
		}
		if got, ok := queue.Pop(); !ok || got != 2*value-1 {
			t.Fatalf("pop=%d,%v expected=%d", got, ok, 2*value-1)
		}
	}
}

func TestThiefFIFOAndThreeOutcomes(t *testing.T) {
	queue := NewWorkStealingDeque(16)
	if result := queue.Steal(); result.Status != StealEmpty {
		t.Fatalf("пустая очередь: %+v", result)
	}
	queue.Push(7)
	queue.growing.Store(true)
	if result := queue.Steal(); result.Status != StealAbort {
		t.Fatalf("ожидался Abort: %+v", result)
	}
	queue.growing.Store(false)
	if got, ok := queue.Pop(); !ok || got != 7 {
		t.Fatalf("pop=%d,%v", got, ok)
	}

	queue = NewWorkStealingDeque(16)
	for value := uint64(1); value <= 20; value++ {
		queue.Push(value)
	}
	for value := uint64(1); value <= 20; value++ {
		result := queue.Steal()
		if result.Status != StealSuccess || result.Value != value {
			t.Fatalf("steal=%+v expected=%d", result, value)
		}
	}
	if result := queue.Steal(); result.Status != StealEmpty {
		t.Fatalf("финал: %+v", result)
	}
	if queue.SuccessfulSteals() != 20 || queue.AbortedSteals() != 0 {
		t.Fatalf("steals=%d aborts=%d", queue.SuccessfulSteals(), queue.AbortedSteals())
	}
}

func TestGrowthRetainsAllDistinctBuffersAndTasks(t *testing.T) {
	queue := NewWorkStealingDeque(16)
	for value := uint64(1); value <= 10_000; value++ {
		queue.Push(value)
	}
	if queue.Capacity() < 16_384 || queue.RetainedBuffers() != queue.GrowthCount()+1 {
		t.Fatalf("capacity=%d retained=%d growth=%d", queue.Capacity(), queue.RetainedBuffers(), queue.GrowthCount())
	}
	addresses := make(map[*ring]bool, len(queue.rings))
	for _, buffer := range queue.rings {
		if addresses[buffer] {
			t.Fatal("старые кольца не удерживаются как отдельные объекты")
		}
		addresses[buffer] = true
	}
	for value := uint64(10_000); value > 0; value-- {
		if got, ok := queue.Pop(); !ok || got != value {
			t.Fatalf("pop=%d,%v expected=%d", got, ok, value)
		}
	}
}

func TestLastItemOneWinnerIn100000Rounds(t *testing.T) {
	const rounds = 100_000
	queue := NewWorkStealingDeque(16)
	var phase atomic.Uint64
	var ownerWins atomic.Uint64
	var thiefWins atomic.Uint64
	var invalid atomic.Bool
	var wait sync.WaitGroup
	wait.Add(1)
	go func() {
		defer wait.Done()
		for round := uint64(0); round < rounds; round++ {
			for phase.Load() != 2*round+1 {
				runtime.Gosched()
			}
			result := queue.Steal()
			if result.Status == StealSuccess {
				if result.Value != round+1 {
					invalid.Store(true)
				}
				thiefWins.Add(1)
			}
			phase.Store(2*round + 2)
		}
	}()
	for round := uint64(0); round < rounds; round++ {
		for phase.Load() != 2*round {
			runtime.Gosched()
		}
		queue.Push(round + 1)
		phase.Store(2*round + 1)
		if got, ok := queue.Pop(); ok {
			if got != round+1 {
				invalid.Store(true)
			}
			ownerWins.Add(1)
		}
		for phase.Load() != 2*round+2 {
			runtime.Gosched()
		}
	}
	wait.Wait()
	if invalid.Load() || ownerWins.Load()+thiefWins.Load() != rounds || !queue.Empty() {
		t.Fatalf("invalid=%v owner=%d thief=%d empty=%v", invalid.Load(), ownerWins.Load(), thiefWins.Load(), queue.Empty())
	}
}

func TestConcurrentGrowthAndStealsNoLossOrDuplicates(t *testing.T) {
	const items = 50_000
	queue := NewWorkStealingDeque(16)
	seen := make([]atomic.Uint32, items)
	var completed atomic.Uint64
	var duplicates atomic.Uint64
	var sum atomic.Uint64
	var xorValue atomic.Uint64
	var done atomic.Bool
	execute := func(id uint64) {
		if !seen[id-1].CompareAndSwap(0, 1) {
			duplicates.Add(1)
		}
		sum.Add(id)
		xorAtomic(&xorValue, id)
		completed.Add(1)
	}
	var wait sync.WaitGroup
	wait.Add(4)
	for index := 0; index < 4; index++ {
		go func() {
			defer wait.Done()
			for !done.Load() {
				result := queue.Steal()
				if result.Status == StealSuccess {
					execute(result.Value)
				} else {
					runtime.Gosched()
				}
			}
		}()
	}
	for id := uint64(1); id <= items; id++ {
		queue.Push(id)
	}
	for {
		id, ok := queue.Pop()
		if !ok {
			break
		}
		execute(id)
	}
	done.Store(true)
	wait.Wait()
	expectedXor := uint64(0)
	for id := uint64(1); id <= items; id++ {
		expectedXor ^= id
	}
	if completed.Load() != items || duplicates.Load() != 0 || sum.Load() != items*(items+1)/2 || xorValue.Load() != expectedXor {
		t.Fatalf("completed=%d duplicates=%d sum=%d xor=%d", completed.Load(), duplicates.Load(), sum.Load(), xorValue.Load())
	}
	if queue.GrowthCount() == 0 || queue.RetainedBuffers() != queue.GrowthCount()+1 {
		t.Fatalf("growth=%d retained=%d", queue.GrowthCount(), queue.RetainedBuffers())
	}
}

func TestStealOneThief200000Items(t *testing.T)     { checkSteal(t, 1) }
func TestStealTwoThieves200000Items(t *testing.T)   { checkSteal(t, 2) }
func TestStealFourThieves200000Items(t *testing.T)  { checkSteal(t, 4) }
func TestStealSevenThieves200000Items(t *testing.T) { checkSteal(t, 7) }

func TestStealBoundaries(t *testing.T) {
	zero, err := RunSteal(0, 0)
	if err != nil || !zero.Correct || zero.Retrieved != 0 {
		t.Fatalf("zero=%+v err=%v", zero, err)
	}
	one, err := RunSteal(1, 1)
	if err != nil || !one.Correct || one.Sum != 1 {
		t.Fatalf("one=%+v err=%v", one, err)
	}
	several, err := RunSteal(7, 31)
	if err != nil || !several.Correct || several.Duplicates != 0 {
		t.Fatalf("several=%+v err=%v", several, err)
	}
}

func TestDequeScenarioContract(t *testing.T) {
	for _, operations := range []uint64{0, 1, 16, 17, 64, 1000} {
		report, err := RunDeque(operations)
		if err != nil {
			t.Fatal(err)
		}
		if !report.Lifo || !report.EmptyPopNull || report.Popped != operations || report.InitialCapacity != 16 || report.Grew != (operations > 16) {
			t.Fatalf("operations=%d report=%+v", operations, report)
		}
	}
}

func TestSpinLockMutualExclusion(t *testing.T) {
	const workers = 8
	const iterations = 5000
	lock := &SpinLock{}
	var start atomic.Bool
	counter := 0
	active := 0
	overlap := false
	var wait sync.WaitGroup
	wait.Add(workers)
	for index := 0; index < workers; index++ {
		go func() {
			defer wait.Done()
			for !start.Load() {
				runtime.Gosched()
			}
			for iteration := 0; iteration < iterations; iteration++ {
				guard := newSpinLockGuard(lock)
				active++
				if active != 1 {
					overlap = true
				}
				counter++
				runtime.Gosched()
				active--
				guard.unlock()
			}
		}()
	}
	start.Store(true)
	wait.Wait()
	if overlap || active != 0 || counter != workers*iterations {
		t.Fatalf("overlap=%v active=%d counter=%d", overlap, active, counter)
	}
}

func TestSequentialFibonacciAndTaskCount(t *testing.T) {
	if FibonacciExpected(93) != 12_200_160_415_121_876_738 {
		t.Fatalf("fib(93)=%d", FibonacciExpected(93))
	}
	for n := uint32(0); n <= 93; n++ {
		if FibonacciSequential(n) != FibonacciExpected(n) {
			t.Fatalf("fib(%d)=%d", n, FibonacciSequential(n))
		}
	}
	if FibonacciTaskCount(20) != 1 || FibonacciTaskCount(21) != 3 || FibonacciTaskCount(34) != 1973 {
		t.Fatalf("task counts: %d %d %d", FibonacciTaskCount(20), FibonacciTaskCount(21), FibonacciTaskCount(34))
	}
}

func TestFibOneThreadBothModes(t *testing.T) {
	for _, mode := range []SchedulerMode{ModeWorkStealing, ModeShared} {
		checkFib(t, 34, 1, mode)
	}
}

func TestFibTwoThreadsBothModes(t *testing.T) {
	for _, mode := range []SchedulerMode{ModeWorkStealing, ModeShared} {
		checkFib(t, 34, 2, mode)
	}
}

func TestFibFourThreadsBothModes(t *testing.T) {
	for _, mode := range []SchedulerMode{ModeWorkStealing, ModeShared} {
		checkFib(t, 34, 4, mode)
	}
}

func TestFibEightThreadsBothModes(t *testing.T) {
	for _, mode := range []SchedulerMode{ModeWorkStealing, ModeShared} {
		checkFib(t, 34, 8, mode)
	}
}

func TestFibSixteenThreadsBothModes(t *testing.T) {
	for _, mode := range []SchedulerMode{ModeWorkStealing, ModeShared} {
		checkFib(t, 34, 16, mode)
	}
}

func TestSmallFibTreesAndThresholdTwenty(t *testing.T) {
	for _, n := range []uint32{0, 1, 2, 19, 20, 21, 22} {
		for _, threads := range []int{1, 4, 16} {
			for _, mode := range []SchedulerMode{ModeWorkStealing, ModeShared} {
				checkFib(t, n, threads, mode)
			}
		}
	}
}

func TestEveryWorkerParticipatesAndWorkIsStolen(t *testing.T) {
	for _, mode := range []SchedulerMode{ModeWorkStealing, ModeShared} {
		for iteration := 0; iteration < 16; iteration++ {
			scheduler, err := newFibScheduler(34, 16, mode)
			if err != nil {
				t.Fatal(err)
			}
			report := scheduler.run()
			if err != nil || !report.Correct || report.MinPerWorker == 0 {
				t.Fatalf("mode=%s iteration=%d startup=%v ready=%d report=%+v err=%v", mode, iteration, scheduler.startupEnabled, scheduler.counters.startupReady.Load(), report, err)
			}
			if mode == ModeWorkStealing && report.Steals == 0 {
				t.Fatalf("нет краж: %+v", report)
			}
		}
	}
	report, err := RunFib(44, 16, ModeWorkStealing)
	if err != nil || !report.Correct || report.Steals == 0 || report.MinPerWorker == 0 || report.MaxPerWorker < report.MinPerWorker {
		t.Fatalf("report=%+v err=%v", report, err)
	}
}

func TestPendingReservation64RepeatedRuns(t *testing.T) {
	for iteration := 0; iteration < 64; iteration++ {
		checkFib(t, 30, 8, ModeWorkStealing)
		checkFib(t, 30, 8, ModeShared)
	}
}

func TestAlternatingBenchmarksValidateResults(t *testing.T) {
	const n = 44
	const threads = 8
	const rounds = 11
	pair, err := BenchmarkPair(n, threads, rounds)
	if err != nil {
		t.Fatal(err)
	}
	if !pair.WS.Correct || !pair.Shared.Correct || pair.WS.Tasks != FibonacciTaskCount(n) || pair.WS.Tasks != pair.Shared.Tasks || pair.WS.Steals == 0 || pair.Shared.Steals != 0 {
		t.Fatalf("pair=%+v", pair)
	}
	if pair.Rounds != rounds {
		t.Fatalf("rounds=%d expected=%d", pair.Rounds, rounds)
	}
	t.Logf("paired bench n=%d threads=%d rounds=%d: ws %.9f s, shared %.9f s, speedup %.3fx, wins %d/%d", n, threads, rounds, pair.WS.Seconds, pair.Shared.Seconds, pair.Speedup, pair.PairedWins, rounds)
	ws, err := BenchmarkFib(n, threads, ModeWorkStealing)
	if err != nil || !ws.Correct {
		t.Fatalf("ws=%+v err=%v", ws, err)
	}
	shared, err := BenchmarkFib(n, threads, ModeShared)
	if err != nil || !shared.Correct || ws.Tasks != shared.Tasks {
		t.Fatalf("ws=%+v shared=%+v err=%v", ws, shared, err)
	}
}

func TestZeroThreadsRejected(t *testing.T) {
	if _, err := RunFib(34, 0, ModeWorkStealing); err == nil {
		t.Fatal("ws принял 0 потоков")
	}
	if _, err := RunFib(34, 0, ModeShared); err == nil {
		t.Fatal("shared принял 0 потоков")
	}
	if _, err := BenchmarkFib(34, 0, ModeWorkStealing); err == nil {
		t.Fatal("bench принял 0 потоков")
	}
	if _, err := BenchmarkPair(34, 0, 3); err == nil {
		t.Fatal("pair принял 0 потоков")
	}
}
