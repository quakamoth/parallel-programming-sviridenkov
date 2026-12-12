package solution

import (
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"
)

const MaxThreads = 256

const (
	golden uint64 = 0x9E3779B97F4A7C15
	mix1   uint64 = 0xBF58476D1CE4E5B9
	mix2   uint64 = 0x94D049BB133111EB
)

type FutureReport struct {
	Waiters          int  `json:"waiters"`
	ExpectedWaiters  int  `json:"expected_waiters"`
	AllGotValue      bool `json:"all_got_value"`
	SecondSetRefused bool `json:"second_set_refused"`
	ErrorPropagated  bool `json:"error_propagated"`
}

type ChainReport struct {
	Result   uint64  `json:"result"`
	Expected uint64  `json:"expected"`
	Depth    uint64  `json:"depth"`
	Seconds  float64 `json:"seconds"`
}

type ParallelReport struct {
	Sum             uint64  `json:"sum"`
	Expected        uint64  `json:"expected"`
	Tasks           uint64  `json:"tasks"`
	PeakConcurrency int     `json:"peak_concurrency"`
	Threads         int     `json:"threads"`
	Seconds         float64 `json:"seconds"`
}

type ErrorReport struct {
	Propagated bool   `json:"propagated"`
	Depth      uint64 `json:"depth"`
	Message    string `json:"message"`
}

type BenchReport struct {
	Tasks       uint64  `json:"tasks"`
	Seconds     float64 `json:"seconds"`
	TasksPerSec float64 `json:"tasks_per_sec"`
	Correct     bool    `json:"correct"`
}

func SplitMix64Task(index uint64) uint64 {
	state := index
	for round := 0; round < 64; round++ {
		state += golden
		z := state
		z = (z ^ (z >> 30)) * mix1
		z = (z ^ (z >> 27)) * mix2
		state = z ^ (z >> 31)
	}
	return state
}

func ExpectedParallelSum(tasks uint64) uint64 {
	var sum uint64
	for i := uint64(1); i <= tasks; i++ {
		sum += SplitMix64Task(i)
	}
	return sum
}

func ChainValue(depth uint64) uint64 {
	if depth == 0 {
		return 0
	}
	ch := make(chan uint64, 1)
	go func() {
		ch <- ChainValue(depth - 1)
	}()
	return <-ch + 1
}

type chainOutcome struct {
	value uint64
	err   error
}

func ChainError(depth uint64, message string) (uint64, error) {
	if depth == 0 {
		return 0, errors.New(message)
	}
	ch := make(chan chainOutcome, 1)
	go func() {
		v, err := ChainError(depth-1, message)
		ch <- chainOutcome{value: v, err: err}
	}()
	res := <-ch
	if res.err != nil {
		return 0, res.err
	}
	return res.value + 1, nil
}

func executeParallelBatch(tasks uint64, threads int) (uint64, int, error) {
	if threads <= 0 || threads > MaxThreads {
		return 0, 0, fmt.Errorf("threads должно быть от 1 до %d", MaxThreads)
	}
	if tasks == 0 {
		return 0, 0, nil
	}

	limiter, err := NewLimiter(threads)
	if err != nil {
		return 0, 0, err
	}

	var tracker concurrencyTracker
	results := make([]uint64, tasks)
	var wg sync.WaitGroup
	wg.Add(int(tasks))

	// В Go горутина запускается немедленно, поэтому ограничиваем одновременность каналом-семафором.
	for i := uint64(1); i <= tasks; i++ {
		idx := i
		go func() {
			defer wg.Done()
			limiter.Acquire()
			tracker.enter()
			results[idx-1] = SplitMix64Task(idx)
			tracker.leave()
			limiter.Release()
		}()
	}

	wg.Wait()

	var sum uint64
	for _, v := range results {
		sum += v
	}
	return sum, int(tracker.peak.Load()), nil
}

func RunFutureScenario(waiters int) (FutureReport, error) {
	if waiters < 0 || waiters > 4096 {
		return FutureReport{}, errors.New("waiters должно быть от 0 до 4096")
	}
	const expectedValue uint64 = 0x123456789ABCDEF0

	promise, future := NewPromisePair[uint64]()
	var readyWG sync.WaitGroup
	readyWG.Add(waiters)
	var doneWG sync.WaitGroup
	doneWG.Add(waiters)

	results := make([]uint64, waiters)
	errs := make([]error, waiters)

	for i := 0; i < waiters; i++ {
		idx := i
		go func() {
			defer doneWG.Done()
			readyWG.Done()
			v, err := future.Get()
			results[idx] = v
			errs[idx] = err
		}()
	}

	readyWG.Wait()
	if err := promise.SetValue(expectedValue); err != nil {
		return FutureReport{}, err
	}
	secondRefused := errors.Is(promise.SetValue(expectedValue+1), ErrPromiseAlreadySatisfied)

	doneWG.Wait()

	gotCount := 0
	allOK := true
	for i := 0; i < waiters; i++ {
		if errs[i] == nil && results[i] == expectedValue {
			gotCount++
		} else {
			allOK = false
		}
	}
	// Проверяем также опоздавшего ожидающего.
	if lateVal, lateErr := future.Get(); lateErr != nil || lateVal != expectedValue {
		allOK = false
	}

	errPromise, errFuture := NewPromisePair[uint64]()
	go func() {
		_ = errPromise.SetError(errors.New("promise error"))
	}()
	_, gotErr := errFuture.Get()
	errPropagated := gotErr != nil && gotErr.Error() == "promise error"

	return FutureReport{
		Waiters:          gotCount,
		ExpectedWaiters:  waiters,
		AllGotValue:      allOK,
		SecondSetRefused: secondRefused,
		ErrorPropagated:  errPropagated,
	}, nil
}

func RunChainScenario(depth uint64) ChainReport {
	t0 := time.Now()
	result := ChainValue(depth)
	seconds := time.Since(t0).Seconds()
	return ChainReport{
		Result:   result,
		Expected: depth,
		Depth:    depth,
		Seconds:  seconds,
	}
}

func RunParallelScenario(tasks uint64, threads int) (ParallelReport, error) {
	t0 := time.Now()
	sum, peak, err := executeParallelBatch(tasks, threads)
	if err != nil {
		return ParallelReport{}, err
	}
	seconds := time.Since(t0).Seconds()
	expected := ExpectedParallelSum(tasks)
	return ParallelReport{
		Sum:             sum,
		Expected:        expected,
		Tasks:           tasks,
		PeakConcurrency: peak,
		Threads:         threads,
		Seconds:         seconds,
	}, nil
}

func RunErrorScenario(depth uint64) ErrorReport {
	const msg = "error at chain bottom"
	_, err := ChainError(depth, msg)
	if err == nil {
		return ErrorReport{
			Propagated: false,
			Depth:      depth,
			Message:    "",
		}
	}
	return ErrorReport{
		Propagated: err.Error() == msg,
		Depth:      depth,
		Message:    err.Error(),
	}
}

func RunBenchScenario(tasks uint64, threads int) (BenchReport, error) {
	if threads <= 0 || threads > MaxThreads {
		return BenchReport{}, fmt.Errorf("threads должно быть от 1 до %d", MaxThreads)
	}
	expected := ExpectedParallelSum(tasks)
	warmSum, _, err := executeParallelBatch(tasks, threads)
	if err != nil {
		return BenchReport{}, err
	}
	correct := warmSum == expected

	const runs = 5
	samples := make([]float64, 0, runs)
	for r := 0; r < runs; r++ {
		t0 := time.Now()
		sum, _, runErr := executeParallelBatch(tasks, threads)
		if runErr != nil {
			return BenchReport{}, runErr
		}
		dt := time.Since(t0).Seconds()
		if sum != expected {
			correct = false
		}
		samples = append(samples, dt)
	}
	sort.Float64s(samples)
	median := samples[runs/2]
	if median < 1e-9 {
		median = 1e-9
	}
	tps := float64(tasks) / median

	return BenchReport{
		Tasks:       tasks,
		Seconds:     median,
		TasksPerSec: tps,
		Correct:     correct,
	}, nil
}
