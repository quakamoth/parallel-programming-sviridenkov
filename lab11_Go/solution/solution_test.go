package solution

import (
	"errors"
	"testing"
)

func TestPromiseAllWaitersAndLateComer(t *testing.T) {
	for _, waiters := range []int{0, 1, 2, 8, 32} {
		r, err := CheckFuturePromise(waiters)
		if err != nil {
			t.Fatalf("waiters=%d: %v", waiters, err)
		}
		if r.Waiters != waiters || !r.AllGotValue || !r.SecondSetRefused || !r.ErrorPropagated {
			t.Fatalf("waiters=%d: %+v", waiters, r)
		}
	}
}

func TestPromiseSecondErrorRefused(t *testing.T) {
	p, f := NewPromisePair[int]()
	if err := p.SetError(errors.New("first")); err != nil {
		t.Fatalf("SetError: %v", err)
	}
	if !errors.Is(p.SetError(errors.New("second")), ErrPromiseAlreadySatisfied) {
		t.Fatal("second SetError must fail")
	}
	if !errors.Is(p.SetValue(1), ErrPromiseAlreadySatisfied) {
		t.Fatal("SetValue after SetError must fail")
	}
	if _, err := f.Get(); err == nil || err.Error() != "first" {
		t.Fatalf("expected 'first', got %v", err)
	}
}

func TestChainAndErrorDepths(t *testing.T) {
	for _, depth := range []uint64{0, 1, 2, 10, 500, 2000} {
		if r := MeasureChain(depth); r.Result != depth {
			t.Fatalf("depth=%d: got %d", depth, r.Result)
		}
	}
	for _, depth := range []uint64{0, 1, 10, 200} {
		if r := CheckErrorChain(depth); !r.Propagated || r.Message != "error at chain bottom" {
			t.Fatalf("depth=%d: %+v", depth, r)
		}
	}
}

func TestParallelAndBench(t *testing.T) {
	r, err := RunParallelTasks(4000, 4)
	if err != nil {
		t.Fatalf("RunParallelTasks: %v", err)
	}
	if r.Sum != 13606829499882125121 || r.PeakConcurrency <= 1 || r.PeakConcurrency > 4 {
		t.Fatalf("unexpected parallel result: %+v", r)
	}

	for _, threads := range []int{1, 2, 4, 8} {
		p, err := RunParallelTasks(1000, threads)
		if err != nil || p.Sum != p.Expected || p.PeakConcurrency < 1 || p.PeakConcurrency > threads {
			t.Fatalf("threads=%d: %+v err=%v", threads, p, err)
		}
	}

	if empty, err := RunParallelTasks(0, 4); err != nil || empty.Sum != 0 || empty.PeakConcurrency != 0 {
		t.Fatalf("empty run: %+v err=%v", empty, err)
	}
	if _, err := RunParallelTasks(10, 0); err == nil {
		t.Fatal("threads=0 must error")
	}

	b, err := BenchExecutor(1000, 4)
	if err != nil || !b.Correct || b.Seconds <= 0 || b.TasksPerSec <= 0 {
		t.Fatalf("bench: %+v err=%v", b, err)
	}
}
