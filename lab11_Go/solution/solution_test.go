package solution

import (
	"errors"
	"testing"
)

func TestPromiseAllWaitersAndLateComer(t *testing.T) {
	for _, waiters := range []int{0, 1, 2, 8, 32} {
		rep, err := RunFutureScenario(waiters)
		if err != nil {
			t.Fatalf("waiters=%d: %v", waiters, err)
		}
		if rep.Waiters != waiters || rep.ExpectedWaiters != waiters {
			t.Fatalf("ожидалось %d получателей, получено %d", waiters, rep.Waiters)
		}
		if !rep.AllGotValue || !rep.SecondSetRefused || !rep.ErrorPropagated {
			t.Fatalf("неожиданный отчёт для waiters=%d: %+v", waiters, rep)
		}
	}
}

func TestPromiseSecondErrorRefused(t *testing.T) {
	p, f := NewPromisePair[int]()
	if err := p.SetError(errors.New("first")); err != nil {
		t.Fatalf("SetError: %v", err)
	}
	if !errors.Is(p.SetError(errors.New("second")), ErrPromiseAlreadySatisfied) {
		t.Fatal("повторная установка ошибки должна быть отвергнута")
	}
	if !errors.Is(p.SetValue(1), ErrPromiseAlreadySatisfied) {
		t.Fatal("установка значения после ошибки должна быть отвергнута")
	}
	_, err := f.Get()
	if err == nil || err.Error() != "first" {
		t.Fatalf("ожидалась ошибка first, получено %v", err)
	}
}

func TestChainDepths(t *testing.T) {
	for _, depth := range []uint64{0, 1, 2, 10, 500, 2000} {
		rep := RunChainScenario(depth)
		if rep.Result != depth || rep.Expected != depth {
			t.Fatalf("depth=%d: получено %d", depth, rep.Result)
		}
	}
}

func TestErrorChainPropagation(t *testing.T) {
	for _, depth := range []uint64{0, 1, 10, 200} {
		rep := RunErrorScenario(depth)
		if !rep.Propagated || rep.Message != "error at chain bottom" {
			t.Fatalf("depth=%d: %+v", depth, rep)
		}
	}
}

func TestParallelLimiterAndSum(t *testing.T) {
	rep4k, err := RunParallelScenario(4000, 4)
	if err != nil {
		t.Fatalf("RunParallelScenario: %v", err)
	}
	const want4k uint64 = 13606829499882125121
	if rep4k.Sum != want4k || rep4k.Expected != want4k {
		t.Fatalf("неверная сумма: got=%d want=%d", rep4k.Sum, want4k)
	}
	if rep4k.PeakConcurrency <= 1 || rep4k.PeakConcurrency > 4 {
		t.Fatalf("неожиданная одновременность: %d", rep4k.PeakConcurrency)
	}

	for _, threads := range []int{1, 2, 4, 8} {
		rep, err := RunParallelScenario(1000, threads)
		if err != nil {
			t.Fatalf("threads=%d: %v", threads, err)
		}
		if rep.Sum != rep.Expected {
			t.Fatalf("threads=%d: sum != expected", threads)
		}
		if rep.PeakConcurrency < 1 || rep.PeakConcurrency > threads {
			t.Fatalf("threads=%d: peak=%d", threads, rep.PeakConcurrency)
		}
	}

	empty, err := RunParallelScenario(0, 4)
	if err != nil || empty.Sum != 0 || empty.PeakConcurrency != 0 {
		t.Fatalf("пустой запуск: %+v, err=%v", empty, err)
	}
	if _, err := RunParallelScenario(10, 0); err == nil {
		t.Fatal("threads=0 должен отвергаться")
	}
}

func TestBenchScenario(t *testing.T) {
	rep, err := RunBenchScenario(1000, 4)
	if err != nil {
		t.Fatalf("RunBenchScenario: %v", err)
	}
	if !rep.Correct || rep.Seconds <= 0 || rep.TasksPerSec <= 0 {
		t.Fatalf("некорректный отчёт bench: %+v", rep)
	}
}
