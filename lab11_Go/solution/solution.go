package solution

import (
	"errors"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

const MaxThreads = 256

var (
	ErrPromiseAlreadySatisfied = errors.New("promise already satisfied")
	ErrEmptyPromiseError       = errors.New("empty promise error")
)

type sharedState[T any] struct {
	mu    sync.Mutex
	once  bool
	done  chan struct{}
	value T
	err   error
}

type Promise[T any] struct {
	s *sharedState[T]
}

type Future[T any] struct {
	s *sharedState[T]
}

func NewPromisePair[T any]() (*Promise[T], *Future[T]) {
	s := &sharedState[T]{done: make(chan struct{})}
	return &Promise[T]{s: s}, &Future[T]{s: s}
}

func (p *Promise[T]) complete(val T, err error) error {
	p.s.mu.Lock()
	defer p.s.mu.Unlock()
	if p.s.once {
		return ErrPromiseAlreadySatisfied
	}
	p.s.value = val
	p.s.err = err
	p.s.once = true
	// Закрытие канала сразу будит всех ожидающих и пропускает опоздавших.
	close(p.s.done)
	return nil
}

func (p *Promise[T]) SetValue(value T) error {
	return p.complete(value, nil)
}

func (p *Promise[T]) SetError(err error) error {
	if err == nil {
		err = ErrEmptyPromiseError
	}
	var zero T
	return p.complete(zero, err)
}

func (f *Future[T]) IsReady() bool {
	select {
	case <-f.s.done:
		return true
	default:
		return false
	}
}

func (f *Future[T]) Get() (T, error) {
	<-f.s.done
	return f.s.value, f.s.err
}

type FutureCheck struct {
	Waiters          int
	ExpectedWaiters  int
	AllGotValue      bool
	SecondSetRefused bool
	ErrorPropagated  bool
}

type ChainResult struct {
	Result   uint64
	Expected uint64
	Depth    uint64
	Seconds  float64
}

type ParallelResult struct {
	Sum             uint64
	Expected        uint64
	Tasks           uint64
	PeakConcurrency int
	Threads         int
	Seconds         float64
}

type ErrorCheck struct {
	Propagated bool
	Depth      uint64
	Message    string
}

type BenchResult struct {
	Tasks       uint64
	Seconds     float64
	TasksPerSec float64
	Correct     bool
}

func Mix64Task(index uint64) uint64 {
	state := index
	for range 64 {
		state += 0x9E3779B97F4A7C15
		z := state
		z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9
		z = (z ^ (z >> 27)) * 0x94D049BB133111EB
		state = z ^ (z >> 31)
	}
	return state
}

func ExpectedParallelSum(tasks uint64) uint64 {
	var sum uint64
	for i := uint64(1); i <= tasks; i++ {
		sum += Mix64Task(i)
	}
	return sum
}

func ChainValue(depth uint64) uint64 {
	if depth == 0 {
		return 0
	}
	ch := make(chan uint64, 1)
	go func() { ch <- ChainValue(depth - 1) }()
	return <-ch + 1
}

func ChainError(depth uint64, message string) (uint64, error) {
	if depth == 0 {
		return 0, errors.New(message)
	}
	type outcome struct {
		v   uint64
		err error
	}
	ch := make(chan outcome, 1)
	go func() {
		v, err := ChainError(depth-1, message)
		ch <- outcome{v, err}
	}()
	res := <-ch
	if res.err != nil {
		return 0, res.err
	}
	return res.v + 1, nil
}

func bumpPeak(peak *atomic.Int64, cur int64) {
	for {
		seen := peak.Load()
		if cur <= seen || peak.CompareAndSwap(seen, cur) {
			return
		}
	}
}

func executeBatch(tasks uint64, threads int, trackPeak bool) (uint64, int, error) {
	if threads <= 0 || threads > MaxThreads {
		return 0, 0, fmt.Errorf("число потоков должно быть в [1, %d]", MaxThreads)
	}
	if tasks == 0 {
		return 0, 0, nil
	}

	// Буферизованный канал ограничивает число одновременно работающих горутин.
	sem := make(chan struct{}, threads)
	results := make([]uint64, tasks)
	var active, peak atomic.Int64
	var wg sync.WaitGroup
	wg.Add(int(tasks))

	for i := uint64(1); i <= tasks; i++ {
		go func(idx uint64) {
			defer wg.Done()
			sem <- struct{}{}
			if trackPeak {
				bumpPeak(&peak, active.Add(1))
			}
			results[idx-1] = Mix64Task(idx)
			if trackPeak {
				active.Add(-1)
			}
			<-sem
		}(i)
	}
	wg.Wait()

	var sum uint64
	for _, v := range results {
		sum += v
	}
	return sum, int(peak.Load()), nil
}

func CheckFuturePromise(waiters int) (FutureCheck, error) {
	if waiters < 0 || waiters > 4096 {
		return FutureCheck{}, errors.New("число ожидающих должно быть в [0, 4096]")
	}
	const expected uint64 = 0x123456789ABCDEF0

	p, f := NewPromisePair[uint64]()
	var ready, done sync.WaitGroup
	ready.Add(waiters)
	done.Add(waiters)

	got := make([]uint64, waiters)
	errs := make([]error, waiters)
	for i := range waiters {
		go func(idx int) {
			defer done.Done()
			ready.Done()
			got[idx], errs[idx] = f.Get()
		}(i)
	}

	ready.Wait()
	if err := p.SetValue(expected); err != nil {
		return FutureCheck{}, err
	}
	secondRefused := errors.Is(p.SetValue(expected+1), ErrPromiseAlreadySatisfied)
	done.Wait()

	okCount := 0
	allOK := true
	for i := range waiters {
		if errs[i] == nil && got[i] == expected {
			okCount++
		} else {
			allOK = false
		}
	}
	if late, err := f.Get(); err != nil || late != expected {
		allOK = false
	}

	ep, ef := NewPromisePair[uint64]()
	go func() { _ = ep.SetError(errors.New("promise error")) }()
	_, err := ef.Get()

	return FutureCheck{
		Waiters:          okCount,
		ExpectedWaiters:  waiters,
		AllGotValue:      allOK,
		SecondSetRefused: secondRefused,
		ErrorPropagated:  err != nil && err.Error() == "promise error",
	}, nil
}

func MeasureChain(depth uint64) ChainResult {
	t0 := time.Now()
	res := ChainValue(depth)
	return ChainResult{res, depth, depth, time.Since(t0).Seconds()}
}

func RunParallelTasks(tasks uint64, threads int) (ParallelResult, error) {
	t0 := time.Now()
	sum, peak, err := executeBatch(tasks, threads, true)
	if err != nil {
		return ParallelResult{}, err
	}
	return ParallelResult{
		Sum:             sum,
		Expected:        ExpectedParallelSum(tasks),
		Tasks:           tasks,
		PeakConcurrency: peak,
		Threads:         threads,
		Seconds:         time.Since(t0).Seconds(),
	}, nil
}

func CheckErrorChain(depth uint64) ErrorCheck {
	const msg = "error at chain bottom"
	if _, err := ChainError(depth, msg); err != nil {
		return ErrorCheck{err.Error() == msg, depth, err.Error()}
	}
	return ErrorCheck{false, depth, ""}
}

func BenchExecutor(tasks uint64, threads int) (BenchResult, error) {
	expected := ExpectedParallelSum(tasks)
	warm, _, err := executeBatch(tasks, threads, false)
	if err != nil {
		return BenchResult{}, err
	}
	correct := warm == expected

	var samples [5]float64
	for i := range samples {
		t0 := time.Now()
		sum, _, err := executeBatch(tasks, threads, false)
		if err != nil {
			return BenchResult{}, err
		}
		samples[i] = time.Since(t0).Seconds()
		correct = correct && (sum == expected)
	}
	sort.Float64s(samples[:])
	median := samples[2]
	if median < 1e-9 {
		median = 1e-9
	}
	return BenchResult{tasks, median, float64(tasks) / median, correct}, nil
}
