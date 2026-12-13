package solution

import (
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestSpinlockMutualExclusion(t *testing.T) {
	result := RunMutex(ImplSpin, 4, 2000)
	if result.Total != 8000 || result.Expected != 8000 {
		t.Fatalf("получено %d из %d", result.Total, result.Expected)
	}
	if result.MaxInside != 1 {
		t.Fatalf("внутри секции обязан быть один поток, получено %d", result.MaxInside)
	}
}

func TestSpinlockTryLock(t *testing.T) {
	var lock SpinLock
	if !lock.TryLock() {
		t.Fatal("свободный спинлок обязан захватываться")
	}
	if lock.TryLock() {
		t.Fatal("повторный захват обязан провалиться")
	}
	lock.Unlock()
	if !lock.TryLock() {
		t.Fatal("после Unlock обязан захватываться")
	}
	lock.Unlock()
}

func TestMutexCounterExact(t *testing.T) {
	cases := []struct {
		threads int
		n       uint64
		want    uint64
	}{
		{1, 10000, 10000},
		{2, 10000, 20000},
		{8, 10000, 80000},
		{16, 5000, 80000},
		{33, 2000, 66000},
	}
	for _, c := range cases {
		result := RunMutex(ImplMutex, c.threads, c.n)
		if result.Total != c.want {
			t.Fatalf("%d потоков: получено %d, ожидалось %d", c.threads, result.Total, c.want)
		}
	}
}

func TestMutexKeepsOneInside(t *testing.T) {
	result := RunMutex(ImplMutex, 8, 5000)
	if result.MaxInside != 1 {
		t.Fatalf("внутри секции %d потоков", result.MaxInside)
	}
}

func TestMutexDeferReleases(t *testing.T) {
	var mutex Mutex
	func() {
		mutex.Lock()
		defer mutex.Unlock()
		if mutex.TryLock() {
			t.Fatal("пока держим — TryLock обязан провалиться")
		}
	}()
	if !mutex.TryLock() {
		t.Fatal("после defer-освобождения блокировка обязана быть свободна")
	}
	mutex.Unlock()
}

const overflowWaiters = 96
const overflowRounds = 8
const overflowTimeout = 10 * time.Second

func queueLen(q *WaitQueue) int {
	q.guard.Lock()
	n := 0
	for _, ch := range q.slots {
		if ch != nil {
			n++
		}
	}
	q.guard.Unlock()
	return n
}

func waitUntil(condition func() bool) bool {
	deadline := time.Now().Add(overflowTimeout)
	for !condition() {
		if time.Now().After(deadline) {
			return false
		}
		runtime.Gosched()
	}
	return true
}

func TestMutexWakesMoreThan64Waiters(t *testing.T) {
	var mutex Mutex
	var active, maxActive, total atomic.Uint32
	done := make(chan struct{}, overflowWaiters)

	mutex.Lock()
	for i := 0; i < overflowWaiters; i++ {
		go func() {
			defer func() { done <- struct{}{} }()
			for j := 0; j < overflowRounds; j++ {
				mutex.Lock()
				inside := active.Add(1)
				raiseMax(&maxActive, inside)
				total.Add(1)
				active.Add(^uint32(0))
				mutex.Unlock()
			}
		}()
	}

	allQueued := waitUntil(func() bool { return queueLen(&mutex.queue) == overflowWaiters })
	mutex.Unlock()
	if !allQueued {
		t.Fatal("не все ожидающие попали в растущую очередь")
	}

	timeout := time.NewTimer(overflowTimeout)
	defer timeout.Stop()
	for i := 0; i < overflowWaiters; i++ {
		select {
		case <-done:
		case <-timeout.C:
			t.Fatal("WakeOne потерял часть ожидающих")
		}
	}
	if got, want := total.Load(), uint32(overflowWaiters*overflowRounds); got != want {
		t.Fatalf("операций %d, ожидалось %d", got, want)
	}
	if got := maxActive.Load(); got != 1 {
		t.Fatalf("одновременно внутри секции %d потоков", got)
	}
}

func TestRwlockWakesMoreThan64Waiters(t *testing.T) {
	var lock RWLock
	var total atomic.Uint32
	done := make(chan struct{}, overflowWaiters)

	lock.Lock()
	for i := 0; i < overflowWaiters; i++ {
		go func() {
			defer func() { done <- struct{}{} }()
			lock.RLock()
			total.Add(1)
			for j := 0; j < 64; j++ {
				runtime.Gosched()
			}
			lock.RUnlock()
		}()
	}

	allQueued := waitUntil(func() bool { return queueLen(&lock.queue) == overflowWaiters })
	lock.Unlock()
	if !allQueued {
		t.Fatal("не все читатели попали в растущую очередь")
	}

	timeout := time.NewTimer(overflowTimeout)
	defer timeout.Stop()
	for i := 0; i < overflowWaiters; i++ {
		select {
		case <-done:
		case <-timeout.C:
			t.Fatal("WakeAll потерял часть ожидающих")
		}
	}
	if got := total.Load(); got != overflowWaiters {
		t.Fatalf("прочитано %d, ожидалось %d", got, overflowWaiters)
	}
	if got := lock.RawState(); got != 0 {
		t.Fatalf("состояние после освобождения: %d", got)
	}
}

func TestRwlockNoViolations(t *testing.T) {
	result := RunRwlock(4, 2, 2000)
	if result.Violations != 0 {
		t.Fatalf("нарушений инварианта: %d", result.Violations)
	}
	if result.Writes != result.ExpectedWrites || result.ExpectedWrites != 4000 {
		t.Fatalf("записи %d из %d", result.Writes, result.ExpectedWrites)
	}
	if result.MaxWriters != 1 {
		t.Fatalf("одновременных писателей: %d", result.MaxWriters)
	}
}

func TestRwlockReadersOverlap(t *testing.T) {
	result := RunRwParallel(4, 2000)
	if result.MaxConcurrentReaders <= 1 {
		t.Fatalf("читатели не перекрылись: %d", result.MaxConcurrentReaders)
	}
}

func TestRwlockWriterDoesNotStarve(t *testing.T) {
	result := RunRwNostarve(8, 200)
	if result.WriterAcquisitions == 0 {
		t.Fatal("писатель не зашёл ни разу")
	}
	if result.TotalMs < 200 {
		t.Fatalf("прогон короче заданного: %.1f мс", result.TotalMs)
	}
}

func TestRwlockTryVariants(t *testing.T) {
	var lock RWLock
	if !lock.TryRLock() || !lock.TryRLock() {
		t.Fatal("читатели обязаны проходить")
	}
	if lock.TryLock() {
		t.Fatal("писатель не должен проходить при читателях")
	}
	lock.RUnlock()
	lock.RUnlock()
	if !lock.TryLock() {
		t.Fatal("писатель обязан пройти, когда читателей нет")
	}
	if lock.TryRLock() {
		t.Fatal("читатель не должен проходить при писателе")
	}
	lock.Unlock()
	if lock.RawState() != 0 {
		t.Fatalf("состояние после освобождения: %d", lock.RawState())
	}
}

func TestDeferUnlockAcrossGoroutine(t *testing.T) {
	var mutex Mutex
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		mutex.Lock()
		defer mutex.Unlock()
		if mutex.TryLock() {
			t.Error("внутри критической секции блокировка обязана быть занята")
		}
	}()
	wg.Wait()

	if !mutex.TryLock() {
		t.Fatal("после выхода из горутины блокировка обязана освободиться")
	}
	mutex.Unlock()
}

func TestBaselineMatchesCustom(t *testing.T) {
	result := runMutexBaseline(4, 5000)
	if result.Total != 20000 {
		t.Fatalf("baseline: получено %d", result.Total)
	}
}

func TestTrylockSelfCheck(t *testing.T) {
	result := RunTrylock()
	if !result.OK {
		t.Fatalf("провалена проверка: %s", result.FailedAt)
	}
	if result.Checks < 10 {
		t.Fatalf("проверок %d", result.Checks)
	}
}

func TestBenchAllImplementations(t *testing.T) {
	for _, impl := range []Impl{ImplMutex, ImplSpin, ImplStd} {
		result := RunBench(impl, 2, 20000)
		if result.Ops != 40000 {
			t.Fatalf("impl %d: операций %d", impl, result.Ops)
		}
		if result.OpsPerSec <= 0 {
			t.Fatalf("impl %d: пропускная способность не положительна", impl)
		}
	}
}
