package solution

import (
	"context"
	"runtime"
	"sync/atomic"
	"testing"
	"time"
)

func waitForSignal(signal *atomic.Bool, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for !signal.Load() {
		if time.Now().After(deadline) {
			return false
		}
		runtime.Gosched()
	}
	return true
}

func TestSumCompletesEveryTask(t *testing.T) {
	result := RunSum(4, 2000)

	if result.Completed != 2000 || result.Total != 2000 || result.Rejected != 0 {
		t.Fatalf("completed=%d total=%d rejected=%d", result.Completed, result.Total, result.Rejected)
	}
}

func TestHundredWorkersShutdownCleanly(t *testing.T) {
	result := RunSum(100, 10000)

	if result.Completed != 10000 || result.Total != 10000 || result.Rejected != 0 {
		t.Fatalf("completed=%d total=%d rejected=%d", result.Completed, result.Total, result.Rejected)
	}
}

func TestGrowingQueueKeepsSeventyThousandTasks(t *testing.T) {
	pool := NewThreadPool(1)
	var started, release atomic.Bool
	var completed atomic.Uint64

	if !pool.Submit(context.Background(), func(ctx context.Context) {
		started.Store(true)
		for !release.Load() {
			if ctx.Err() != nil {
				return
			}
			runtime.Gosched()
		}
	}) {
		t.Fatal("блокирующая задача не принята")
	}
	didStart := waitForSignal(&started, 5*time.Second)

	for i := uint64(0); i < 70000; i++ {
		if !pool.Submit(context.Background(), func(context.Context) { completed.Add(1) }) {
			release.Store(true)
			pool.Shutdown()
			t.Fatalf("очередь отклонила задачу %d", i)
		}
	}
	release.Store(true)
	pool.Shutdown()

	if !didStart {
		t.Fatal("рабочий не начал блокирующую задачу")
	}
	if got := completed.Load(); got != 70000 {
		t.Fatalf("выполнено %d из 70000", got)
	}
}

func TestFuturesReturnTheirValues(t *testing.T) {
	result := RunFutures(4, 500)

	if result.Sum != 125250 || result.Expected != 125250 || result.Abandoned != 0 {
		t.Fatalf("sum=%d expected=%d abandoned=%d", result.Sum, result.Expected, result.Abandoned)
	}
}

func TestFutureGetWaitsForResult(t *testing.T) {
	pool := NewThreadPool(2)

	future := SubmitValue(context.Background(), pool, func(context.Context) uint64 {
		time.Sleep(20 * time.Millisecond)
		return 7
	})

	value, ok := future.Get()
	if !ok || value != 7 {
		t.Fatalf("получили %d, %v", value, ok)
	}
	pool.Shutdown()
}

func TestFutureIsReadyIsNonBlocking(t *testing.T) {
	pool := NewThreadPool(1)

	future := SubmitValue(context.Background(), pool, func(context.Context) uint64 {
		time.Sleep(50 * time.Millisecond)
		return 1
	})

	if future.IsReady() {
		t.Fatal("результат не мог быть готов сразу")
	}
	if _, ok := future.Get(); !ok {
		t.Fatal("результат обязан быть")
	}
	pool.Shutdown()
}

func TestHardShutdownAbandonsQueuedFutures(t *testing.T) {
	pool := NewThreadPool(2)

	const tasks = 200
	futures := make([]*Future[uint64], 0, tasks)
	for i := 0; i < tasks; i++ {
		futures = append(futures, SubmitValue(context.Background(), pool, func(ctx context.Context) uint64 {
			for k := 0; k < 50; k++ {
				if ctx.Err() != nil {
					return 0
				}
				time.Sleep(time.Millisecond)
			}
			return 1
		}))
	}

	pool.ShutdownNow()

	var fulfilled, abandoned int
	for _, future := range futures {
		if _, ok := future.Get(); ok {
			fulfilled++
		} else {
			abandoned++
		}
	}

	if fulfilled+abandoned != tasks {
		t.Fatalf("выполнено %d, отброшено %d из %d", fulfilled, abandoned, tasks)
	}
	if abandoned == 0 {
		t.Fatal("жёсткая остановка обязана отбросить очередь")
	}
}

func TestSoftShutdownDrainsQueue(t *testing.T) {
	result := RunShutdown(4, 40, 2, true)

	if result.Submitted != 40 || result.Completed != 40 {
		t.Fatalf("принято %d, выполнено %d", result.Submitted, result.Completed)
	}
}

func TestHardShutdownReturnsQuickly(t *testing.T) {
	result := RunShutdown(4, 400, 300, false)

	if result.Submitted != 400 {
		t.Fatalf("принято %d", result.Submitted)
	}
	if result.Completed > 4 {
		t.Fatalf("доработать успели %d задач", result.Completed)
	}
	if result.ElapsedMS > 2000 {
		t.Fatalf("жёсткая остановка заняла %.3f мс", result.ElapsedMS)
	}
}

func TestSubmitIsRejectedAfterShutdown(t *testing.T) {
	result := RunReject(2)

	if result.AcceptedBefore != 1 || result.AcceptedAfter != 0 || !result.Rejected {
		t.Fatalf("до %d, после %d, отказ %v", result.AcceptedBefore, result.AcceptedAfter, result.Rejected)
	}
}

func TestNestedTasksCompleteOnSingleWorker(t *testing.T) {
	result, err := RunNested(1, 10)
	if err != nil {
		t.Fatal(err)
	}

	if result.Expected != 1023 || result.Completed != 1023 {
		t.Fatalf("completed=%d expected=%d", result.Completed, result.Expected)
	}
}

func TestNestedDepthZeroRunsNoTasks(t *testing.T) {
	result, err := RunNested(1, 0)
	if err != nil {
		t.Fatal(err)
	}
	if result.Completed != 0 || result.Expected != 0 {
		t.Fatalf("completed=%d expected=%d", result.Completed, result.Expected)
	}
}

func TestNestedDepthFourteenCompletesOnOneFourAndEightWorkers(t *testing.T) {
	for _, workers := range []int{1, 4, 8} {
		result, err := RunNested(workers, 14)
		if err != nil {
			t.Fatalf("workers=%d: %v", workers, err)
		}
		if result.Completed != 16383 || result.Expected != 16383 {
			t.Fatalf("workers=%d completed=%d expected=%d", workers, result.Completed, result.Expected)
		}
	}
}

func TestNestedRejectsUnsupportedDepth(t *testing.T) {
	if _, err := RunNested(1, 63); err == nil {
		t.Fatal("глубина 63 должна быть отклонена")
	}
	if _, err := RunNested(1, MaxNestedDepth+1); err == nil {
		t.Fatal("глубина выше ограничения должна быть отклонена")
	}
}

func TestSubmitFromTaskDoesNotDeadlock(t *testing.T) {
	result, err := RunNested(1, 6)
	if err != nil {
		t.Fatal(err)
	}

	if result.Completed != 63 {
		t.Fatalf("completed=%d", result.Completed)
	}
}

func TestDoubleShutdownIsSafe(t *testing.T) {
	pool := NewThreadPool(2)
	var counter atomic.Uint64

	for i := 0; i < 10; i++ {
		if !pool.Submit(context.Background(), func(context.Context) { counter.Add(1) }) {
			t.Fatal("задача должна приниматься до остановки")
		}
	}

	pool.Shutdown()
	pool.Shutdown()
	pool.ShutdownNow()

	if got := counter.Load(); got != 10 {
		t.Fatalf("выполнено %d из 10", got)
	}
}

func TestRunningTaskSeesShutdownCancellation(t *testing.T) {
	pool := NewThreadPool(1)
	var started, finished atomic.Bool

	pool.Submit(context.Background(), func(ctx context.Context) {
		started.Store(true)
		for i := 0; i < 5000; i++ {
			if ctx.Err() != nil {
				finished.Store(true)
				return
			}
			time.Sleep(time.Millisecond)
		}
		finished.Store(true)
	})

	if !waitForSignal(&started, 5*time.Second) {
		t.Fatal("задача не началась")
	}
	begin := time.Now()
	pool.ShutdownNow()
	if !waitForSignal(&finished, 2*time.Second) {
		t.Fatal("задача не увидела отмену")
	}

	if elapsed := time.Since(begin); elapsed > 2*time.Second {
		t.Fatalf("отмена не сработала: %.3f с", elapsed.Seconds())
	}
}

func TestCallerContextCancelsTask(t *testing.T) {
	pool := NewThreadPool(1)
	ctx, cancel := context.WithCancel(context.Background())
	var started, finished atomic.Bool

	pool.Submit(ctx, func(taskCtx context.Context) {
		started.Store(true)
		for taskCtx.Err() == nil {
			runtime.Gosched()
		}
		finished.Store(true)
	})
	if !waitForSignal(&started, 5*time.Second) {
		t.Fatal("задача не началась")
	}
	cancel()
	if !waitForSignal(&finished, 2*time.Second) {
		t.Fatal("отмена контекста вызывающего не дошла до задачи")
	}
	pool.Shutdown()
}

func TestPanicDoesNotKillWorkerOrHangFuture(t *testing.T) {
	pool := NewThreadPool(1)

	pool.Submit(context.Background(), func(context.Context) { panic("сбой обычной задачи") })
	failed := SubmitValue(context.Background(), pool, func(context.Context) uint64 {
		panic("сбой задачи с результатом")
	})
	next := SubmitValue(context.Background(), pool, func(context.Context) uint64 { return 7 })
	pool.Shutdown()

	if _, ok := failed.Get(); ok {
		t.Fatal("задание с паникой не должно оставлять результат")
	}
	if value, ok := next.Get(); !ok || value != 7 {
		t.Fatalf("следующая задача: value=%d ok=%v", value, ok)
	}
	if got := pool.Completed(); got != 3 {
		t.Fatalf("workers учли %d задач, ожидалось 3", got)
	}
}

func TestBenchReportsPositiveThroughput(t *testing.T) {
	result, err := RunBench(4, 5000)
	if err != nil {
		t.Fatal(err)
	}

	if result.Tasks != 5000 {
		t.Fatalf("задач %d", result.Tasks)
	}
	if result.TasksPerSec <= 0 {
		t.Fatalf("пропускная способность %f", result.TasksPerSec)
	}
}
