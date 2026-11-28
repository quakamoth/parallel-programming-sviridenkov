package solution

import (
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func waitUntil(name string, condition func() bool) bool {
	deadline := time.Now().Add(5 * time.Second)
	for !condition() {
		if time.Now().After(deadline) {
			return false
		}
		runtime.Gosched()
	}
	return true
}

func TestCondVarWaitsForPredicate(t *testing.T) {
	mutex := &Mutex{}
	cond := NewCondVar()
	var ready atomic.Bool

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		mutex.Lock()
		ready.Store(true)
		mutex.Unlock()
		cond.NotifyAll()
	}()

	mutex.Lock()
	cond.WaitUntil(mutex, func() bool { return ready.Load() })
	got := ready.Load()
	mutex.Unlock()
	wg.Wait()

	if !got {
		t.Fatal("предикат не выполнился к моменту возврата из ожидания")
	}
}

func TestCondVarSpuriousNotificationKeepsWaiting(t *testing.T) {
	mutex := &Mutex{}
	cond := NewCondVar()
	var ready atomic.Bool

	go func() {
		cond.NotifyAll()
		cond.NotifyAll()

		mutex.Lock()
		ready.Store(true)
		mutex.Unlock()
		cond.NotifyAll()
	}()

	mutex.Lock()
	cond.WaitUntil(mutex, ready.Load)
	got := ready.Load()
	mutex.Unlock()

	if !got {
		t.Fatal("ожидание вернулось до выполнения предиката")
	}
}

func TestCondVarNotifyOneWakesEveryoneInGo(t *testing.T) {
	const waiters = 2

	mutex := &Mutex{}
	cond := NewCondVar()
	var woken atomic.Int32

	var wg sync.WaitGroup
	wg.Add(waiters)
	for i := 0; i < waiters; i++ {
		go func() {
			defer wg.Done()
			mutex.Lock()
			cond.Wait(mutex)
			woken.Add(1)
			mutex.Unlock()
		}()
	}

	registered := waitUntil("condvar waiters", func() bool { return cond.Waiters() == waiters })

	mutex.Lock()
	cond.NotifyOne()
	mutex.Unlock()

	wg.Wait()

	if !registered {
		t.Fatalf("зарегистрировалось %d из %d ожидающих", cond.Waiters(), waiters)
	}

	if got := woken.Load(); got != waiters {
		t.Fatalf("проснулось %d из %d: в Go notify_one будит всех", got, waiters)
	}
	if cond.Notifications() == 0 {
		t.Fatal("оповещение не учтено")
	}
}

func TestCondVarNotifyAllWakesMoreThan64Waiters(t *testing.T) {
	const waiters = 96
	mutex := &Mutex{}
	cond := NewCondVar()
	var woken atomic.Int32

	var wg sync.WaitGroup
	wg.Add(waiters)
	for i := 0; i < waiters; i++ {
		go func() {
			defer wg.Done()
			mutex.Lock()
			cond.Wait(mutex)
			woken.Add(1)
			mutex.Unlock()
		}()
	}

	registered := waitUntil("condvar waiters", func() bool { return cond.Waiters() == waiters })
	mutex.Lock()
	cond.NotifyAll()
	mutex.Unlock()
	wg.Wait()

	if !registered {
		t.Fatalf("зарегистрировалось %d из %d ожидающих", cond.Waiters(), waiters)
	}
	if got := woken.Load(); got != waiters {
		t.Fatalf("проснулось %d из %d", got, waiters)
	}
}

func TestMutexRegistersAndWakesMoreThan64Waiters(t *testing.T) {
	const waiters = 96
	mutex := &Mutex{}
	var completed atomic.Int64
	var wg sync.WaitGroup

	mutex.Lock()
	wg.Add(waiters)
	for i := 0; i < waiters; i++ {
		go func() {
			defer wg.Done()
			mutex.Lock()
			completed.Add(1)
			mutex.Unlock()
		}()
	}

	registered := waitUntil("mutex waiters", func() bool { return mutex.parks.Load() == waiters })
	mutex.Unlock()
	wg.Wait()

	if !registered {
		t.Fatalf("зарегистрировалось %d из %d ожидающих", mutex.parks.Load(), waiters)
	}
	if got := completed.Load(); got != waiters {
		t.Fatalf("завершилось %d из %d", got, waiters)
	}
}

func TestSemaphoreNeverLetsMoreThanPermits(t *testing.T) {
	result := RunSemaphore(8, 3, 2000)

	if result.Total != 16000 || result.Expected != 16000 {
		t.Fatalf("total=%d expected=%d", result.Total, result.Expected)
	}
	if result.MaxInside > 3 {
		t.Fatalf("внутри оказалось %d потоков при 3 разрешениях", result.MaxInside)
	}
	if result.Permits != 3 {
		t.Fatalf("разрешений после работы %d, ожидалось 3", result.Permits)
	}
}

func TestSemaphoreTryAcquireRespectsLimit(t *testing.T) {
	semaphore := NewSemaphore(1)

	if !semaphore.TryAcquire() {
		t.Fatal("первое разрешение должно достаться")
	}
	if semaphore.TryAcquire() {
		t.Fatal("второе разрешение брать неоткуда")
	}
	semaphore.Release(1)
	if !semaphore.TryAcquire() {
		t.Fatal("после освобождения разрешение должно быть доступно")
	}
	semaphore.Release(1)
	if semaphore.Available() != 1 {
		t.Fatalf("доступно %d, ожидалось 1", semaphore.Available())
	}
}

func TestBarrierOneLeaderPerPhase(t *testing.T) {
	result := RunBarrier(8, 200)

	if result.Leaders != 200 || result.ExpectedLeaders != 200 {
		t.Fatalf("лидеров %d из %d", result.Leaders, result.ExpectedLeaders)
	}
	if result.Violations != 0 {
		t.Fatalf("нарушений %d", result.Violations)
	}
}

func TestBarrierManyPhasesPreserveExactGeneration(t *testing.T) {
	result := RunBarrier(8, 5000)

	if result.Leaders != 5000 || result.ExpectedLeaders != 5000 {
		t.Fatalf("лидеров %d из %d", result.Leaders, result.ExpectedLeaders)
	}
	if result.Violations != 0 {
		t.Fatalf("нарушений %d", result.Violations)
	}
}

func TestBarrierSinglePartyNeverBlocks(t *testing.T) {
	barrier := NewBarrier(1)

	if !barrier.ArriveAndWait() {
		t.Fatal("единственный участник обязан быть лидером")
	}
	if !barrier.ArriveAndWait() {
		t.Fatal("вторая фаза тоже должна пройти сразу")
	}
}

func TestLatchWaitersDoNotWakeEarly(t *testing.T) {
	result := RunLatch(8)

	if result.Threads != 8 || result.Completed != 8 {
		t.Fatalf("завершилось %d из %d", result.Completed, result.Threads)
	}
	if result.Premature != 0 {
		t.Fatalf("преждевременных пробуждений %d", result.Premature)
	}
}

func TestLatchZeroIsOpenAndTryWaitIsNonBlocking(t *testing.T) {
	open := NewLatch(0)
	if !open.TryWait() {
		t.Fatal("latch на нуле обязан быть открыт")
	}
	open.Wait()

	closed := NewLatch(2)
	if closed.TryWait() {
		t.Fatal("latch с двумя отсчётами закрыт")
	}
	closed.CountDown(1)
	if closed.TryWait() {
		t.Fatal("после одного отсчёта latch ещё закрыт")
	}
	closed.CountDown(1)
	if !closed.TryWait() {
		t.Fatal("после двух отсчётов latch открыт")
	}
	if closed.Remaining() != 0 {
		t.Fatalf("остаток %d", closed.Remaining())
	}
}

func TestQueueNothingIsLost(t *testing.T) {
	result := RunQueue(1, 1, 1000, 16)

	if result.Produced != 1000 || result.Consumed != 1000 {
		t.Fatalf("положено %d, забрано %d", result.Produced, result.Consumed)
	}
	if result.Sum != result.ExpectedSum {
		t.Fatalf("сумма %d, ожидалась %d", result.Sum, result.ExpectedSum)
	}
}

func TestQueueCapacityOneAndSkew(t *testing.T) {
	narrow := RunQueue(1, 1, 500, 1)
	if narrow.Consumed != 500 || narrow.Sum != narrow.ExpectedSum {
		t.Fatalf("узкая очередь: забрано %d, сумма %d из %d", narrow.Consumed, narrow.Sum, narrow.ExpectedSum)
	}

	skewed := RunQueue(8, 1, 800, 2)
	if skewed.Consumed != 800 || skewed.Sum != skewed.ExpectedSum {
		t.Fatalf("перекос: забрано %d, сумма %d из %d", skewed.Consumed, skewed.Sum, skewed.ExpectedSum)
	}
}

func TestQueueCloseReleasesConsumers(t *testing.T) {
	queue := NewBoundedQueue[uint64](4)

	if !queue.Push(42) {
		t.Fatal("элемент должен поместиться")
	}
	queue.Close()

	if value, ok := queue.Pop(); !ok || value != 42 {
		t.Fatalf("забрали %d, %v", value, ok)
	}
	if _, ok := queue.Pop(); ok {
		t.Fatal("закрытая и пустая очередь обязана вернуть false")
	}
	if queue.Push(1) {
		t.Fatal("в закрытую очередь класть нельзя")
	}
}

func TestQueueSurvivesNotificationStorm(t *testing.T) {
	result := RunNotifyStorm(4, 5000)

	if result.Consumed != result.Expected {
		t.Fatalf("забрано %d из %d", result.Consumed, result.Expected)
	}
	if result.Notifications == 0 {
		t.Fatal("оповещения не учтены")
	}
}

func TestBenchQueueReportsPositiveThroughput(t *testing.T) {
	result := RunBenchQueue(2, 2, 20000, 64)

	if result.Items != 20000 {
		t.Fatalf("обработано %d", result.Items)
	}
	if result.ItemsPerSec <= 0 {
		t.Fatalf("пропускная способность %f", result.ItemsPerSec)
	}
}
