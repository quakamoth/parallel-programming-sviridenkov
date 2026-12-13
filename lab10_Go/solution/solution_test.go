package solution

import (
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
)

func checkFib(t *testing.T, n uint32, threads int, mode SchedulerMode) {
	t.Helper()
	r, err := RunFib(n, threads, mode)
	if err != nil || !r.Correct || r.Result != FibSeq(n) || r.Tasks != FibTaskCount(n) || r.Pending != 0 || len(r.PerWorker) != threads {
		t.Fatalf("RunFib(%d, %d, %s): %+v err=%v", n, threads, mode, r, err)
	}
	if mode == ModeShared && (r.Steals != 0 || r.Attempts != 0) {
		t.Fatalf("shared stole tasks: %+v", r)
	}
}

func TestDequeLIFOPairGrowthAndThreeOutcomes(t *testing.T) {
	q := NewWorkStealingDeque(16)
	if q.Capacity() != 16 || !q.Empty() {
		t.Fatalf("unexpected initial state")
	}
	if _, ok := q.Pop(); ok {
		t.Fatal("empty pop returned item")
	}
	for v := uint64(1); v <= 40; v++ {
		q.Push(v)
	}
	if q.GrowthCount() == 0 || q.Capacity() < 64 || q.RetainedBuffers() != q.GrowthCount()+1 {
		t.Fatalf("growth=%d cap=%d retained=%d", q.GrowthCount(), q.Capacity(), q.RetainedBuffers())
	}
	for v := uint64(40); v > 0; v-- {
		if got, ok := q.Pop(); !ok || got != v {
			t.Fatalf("pop=%d,%v want=%d", got, ok, v)
		}
	}

	q1 := NewWorkStealingDeque(1)
	q1.PushPair(1, 2)
	if st := q1.Steal(); st.Status != StealSuccess || st.Value != 1 {
		t.Fatalf("steal=%+v", st)
	}
	if got, ok := q1.Pop(); !ok || got != 2 {
		t.Fatalf("pop=%d,%v", got, ok)
	}

	qAb := NewWorkStealingDeque(16)
	if st := qAb.Steal(); st.Status != StealEmpty {
		t.Fatalf("expected Empty, got %+v", st)
	}
	qAb.Push(7)
	qAb.growing.Store(true)
	if st := qAb.Steal(); st.Status != StealAbort {
		t.Fatalf("expected Abort, got %+v", st)
	}
	qAb.growing.Store(false)
	qAb.Pop()

	qFifo := NewWorkStealingDeque(16)
	for v := uint64(1); v <= 20; v++ {
		qFifo.Push(v)
	}
	for v := uint64(1); v <= 20; v++ {
		if st := qFifo.Steal(); st.Status != StealSuccess || st.Value != v {
			t.Fatalf("steal=%+v want=%d", st, v)
		}
	}
	if qFifo.SuccessfulSteals() != 20 || qFifo.AbortedSteals() != 0 {
		t.Fatalf("steals=%d aborts=%d", qFifo.SuccessfulSteals(), qFifo.AbortedSteals())
	}
}

func TestLastItemSingleWinner100k(t *testing.T) {
	const rounds = 100_000
	q := NewWorkStealingDeque(16)
	var phase, wins atomic.Int64
	var bad atomic.Bool
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for r := range int64(rounds) {
			for phase.Load() != 2*r+1 {
				runtime.Gosched()
			}
			if st := q.Steal(); st.Status == StealSuccess {
				if st.Value != uint64(r+1) {
					bad.Store(true)
				}
				wins.Add(1)
			}
			phase.Store(2*r + 2)
		}
	}()
	for r := range int64(rounds) {
		for phase.Load() != 2*r {
			runtime.Gosched()
		}
		q.Push(uint64(r + 1))
		phase.Store(2*r + 1)
		if v, ok := q.Pop(); ok {
			if v != uint64(r+1) {
				bad.Store(true)
			}
			wins.Add(1)
		}
		for phase.Load() != 2*r+2 {
			runtime.Gosched()
		}
	}
	wg.Wait()
	if bad.Load() || wins.Load() != rounds || !q.Empty() {
		t.Fatalf("bad=%v wins=%d empty=%v", bad.Load(), wins.Load(), q.Empty())
	}
}

func TestStealScenariosDequeAndSpinLock(t *testing.T) {
	for _, thieves := range []uint64{1, 2, 4, 7} {
		r, err := CheckSteal(thieves, 200_000)
		if err != nil || !r.Correct || r.Duplicates != 0 || r.Steals == 0 {
			t.Fatalf("thieves=%d: %+v err=%v", thieves, r, err)
		}
	}
	if r, err := CheckSteal(0, 0); err != nil || !r.Correct {
		t.Fatalf("zero steal: %+v err=%v", r, err)
	}
	if r, err := CheckSteal(1, 1); err != nil || r.Sum != 1 {
		t.Fatalf("one steal: %+v err=%v", r, err)
	}
	if r, err := CheckSteal(7, 31); err != nil || !r.Correct {
		t.Fatalf("7x31 steal: %+v err=%v", r, err)
	}
	for _, ops := range []uint64{0, 1, 16, 17, 64, 1000} {
		d, err := CheckDeque(ops)
		if err != nil || !d.Lifo || !d.EmptyPopNull || d.Popped != ops || d.Grew != (ops > 16) {
			t.Fatalf("ops=%d: %+v err=%v", ops, d, err)
		}
	}

	lock := &SpinLock{}
	var start atomic.Bool
	counter, active, overlap := 0, 0, false
	var wg sync.WaitGroup
	wg.Add(8)
	for range 8 {
		go func() {
			defer wg.Done()
			for !start.Load() {
				runtime.Gosched()
			}
			for range 5000 {
				lock.Lock()
				active++
				if active != 1 {
					overlap = true
				}
				counter++
				runtime.Gosched()
				active--
				lock.Unlock()
			}
		}()
	}
	start.Store(true)
	wg.Wait()
	if overlap || active != 0 || counter != 40_000 {
		t.Fatalf("overlap=%v active=%d counter=%d", overlap, active, counter)
	}
}

func TestFibSchedulerAndPairBench(t *testing.T) {
	if FibSeq(93) != 12_200_160_415_121_876_738 || FibTaskCount(20) != 1 || FibTaskCount(34) != 1973 {
		t.Fatal("fib reference mismatch")
	}
	for _, threads := range []int{1, 2, 4, 8, 16} {
		checkFib(t, 34, threads, ModeWorkStealing)
		checkFib(t, 34, threads, ModeShared)
	}
	for _, n := range []uint32{0, 1, 2, 19, 20, 21, 22} {
		checkFib(t, n, 4, ModeWorkStealing)
		checkFib(t, n, 4, ModeShared)
		checkFib(t, n, 16, ModeWorkStealing)
	}
	for _, mode := range []SchedulerMode{ModeWorkStealing, ModeShared} {
		for range 16 {
			r, err := RunFib(34, 16, mode)
			if err != nil || !r.Correct || r.MinPerWorker == 0 || (mode == ModeWorkStealing && r.Steals == 0) {
				t.Fatalf("mode=%s: %+v err=%v", mode, r, err)
			}
		}
	}
	for range 64 {
		checkFib(t, 30, 8, ModeWorkStealing)
		checkFib(t, 30, 8, ModeShared)
	}
	r44, err := RunFib(44, 16, ModeWorkStealing)
	if err != nil || !r44.Correct || r44.Steals == 0 || r44.MinPerWorker == 0 {
		t.Fatalf("RunFib(44, 16): %+v err=%v", r44, err)
	}
	if _, err := RunFib(34, 0, ModeWorkStealing); err == nil {
		t.Fatal("expected error for 0 threads")
	}
	pair, err := BenchmarkPair(36, 8, 3)
	if err != nil || !pair.WS.Correct || !pair.Shared.Correct || pair.WS.Steals == 0 || pair.Shared.Steals != 0 {
		t.Fatalf("pair=%+v err=%v", pair, err)
	}
	t.Logf("paired bench n=36 threads=8: ws %.6fs shared %.6fs speedup %.2fx (%d/%d wins)",
		pair.WS.Seconds, pair.Shared.Seconds, pair.Speedup, pair.PairedWins, pair.Rounds)
}

func BenchmarkFib44PairWsVsShared(b *testing.B) {
	for i := 0; i < b.N; i++ {
		pair, err := BenchmarkPair(44, 8, 11)
		if err != nil || !pair.WS.Correct || !pair.Shared.Correct || pair.WS.Seconds >= pair.Shared.Seconds {
			b.Fatalf("pair=%+v err=%v", pair, err)
		}
		b.ReportMetric(pair.Speedup, "speedup_x")
		b.Logf("fib(44) threads=8: ws %.6fs shared %.6fs speedup %.3fx (%d/%d wins)",
			pair.WS.Seconds, pair.Shared.Seconds, pair.Speedup, pair.PairedWins, pair.Rounds)
	}
}
