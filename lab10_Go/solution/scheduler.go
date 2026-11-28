package solution

import (
	"fmt"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

const SequentialThreshold uint32 = 20
const MaxThreads = 256

type SchedulerMode uint8

const (
	ModeWorkStealing SchedulerMode = iota
	ModeShared
)

func (m SchedulerMode) String() string {
	if m == ModeShared {
		return "shared"
	}
	return "ws"
}

type SchedulerReport struct {
	Result        uint64   `json:"result"`
	Expected      uint64   `json:"expected"`
	Tasks         uint64   `json:"tasks"`
	ExpectedTasks uint64   `json:"expected_tasks"`
	Steals        uint64   `json:"steals"`
	Aborts        uint64   `json:"aborts"`
	Attempts      uint64   `json:"attempts"`
	Pending       uint64   `json:"pending"`
	MaxPerWorker  uint64   `json:"max_per_worker"`
	MinPerWorker  uint64   `json:"min_per_worker"`
	Threads       int      `json:"threads"`
	PerWorker     []uint64 `json:"per_worker"`
	Mode          string   `json:"mode"`
	Correct       bool     `json:"correct"`
}

type BenchmarkReport struct {
	Tasks       uint64  `json:"tasks"`
	Seconds     float64 `json:"seconds"`
	TasksPerSec float64 `json:"tasks_per_sec"`
	Correct     bool    `json:"correct"`
	Steals      uint64  `json:"steals"`
	Threads     int     `json:"threads"`
	Mode        string  `json:"mode"`
}

type BenchmarkPairReport struct {
	WS         BenchmarkReport
	Shared     BenchmarkReport
	Rounds     int
	PairedWins int
	Speedup    float64
}

func ValidateThreads(threads int) error {
	if threads < 1 || threads > MaxThreads {
		return fmt.Errorf("threads: ожидалось от 1 до %d", MaxThreads)
	}
	return nil
}

func validateFib(n uint32, threads int) error {
	if err := ValidateThreads(threads); err != nil {
		return err
	}
	if n > 93 {
		return fmt.Errorf("n: fib(94) и выше не помещаются в uint64")
	}
	return nil
}

func FibonacciSequential(n uint32) uint64 {
	if n > 93 {
		panic("n: fib(94) и выше не помещаются в uint64")
	}
	if n <= 1 {
		return uint64(n)
	}
	previous, current := uint64(0), uint64(1)
	for i := uint32(2); i <= n; i++ {
		next := previous + current
		previous, current = current, next
	}
	return current
}

func FibonacciExpected(n uint32) uint64 { return FibonacciSequential(n) }

func FibonacciTaskCount(n uint32) uint64 {
	if n > 93 {
		panic("n: fib(94) и выше не помещаются в uint64")
	}
	current, previous := uint64(1), uint64(1)
	for i := n; i > SequentialThreshold; i-- {
		next := 1 + current + previous
		previous, current = current, next
	}
	return current
}

type fibonacciTask struct {
	n uint32
}

type workerStats struct {
	executed     atomic.Uint64
	_padExecuted [56]byte
	result       atomic.Uint64
	_padResult   [56]byte
	steals       atomic.Uint64
	_padSteals   [56]byte
	aborts       atomic.Uint64
	_padAborts   [56]byte
	attempts     atomic.Uint64
	_padAttempts [56]byte
	emptySteals  atomic.Uint64
}

type workerState struct {
	queue *WorkStealingDeque
	stats *workerStats
}

type schedulerCounters struct {
	startupReady atomic.Uint64
	_padReady    [56]byte
	startupDone  atomic.Bool
	_padDone     [63]byte
	pending      atomic.Uint64
	_padPending  [56]byte
}

type StartGate struct {
	ready     atomic.Uint64
	_padReady [56]byte
	go_       atomic.Bool
	_padGo    [63]byte
}

func NewStartGate() *StartGate { return &StartGate{} }

func (g *StartGate) ArriveAndWait() {
	g.ready.Add(1)
	for !g.go_.Load() {
		runtime.Gosched()
	}
}

func (g *StartGate) OpenWhen(participants int) {
	for g.ready.Load() != uint64(participants) {
		runtime.Gosched()
	}
	g.go_.Store(true)
}

func (g *StartGate) Cancel() { g.go_.Store(true) }

type fibScheduler struct {
	n              uint32
	mode           SchedulerMode
	workers        []*workerState
	shared         *SharedQueue
	startupEnabled bool
	counters       schedulerCounters
}

func newFibScheduler(n uint32, threads int, mode SchedulerMode) (*fibScheduler, error) {
	if err := validateFib(n, threads); err != nil {
		return nil, err
	}
	scheduler := &fibScheduler{
		n:              n,
		mode:           mode,
		workers:        make([]*workerState, threads),
		shared:         NewSharedQueue(),
		startupEnabled: threads > 1 && FibonacciTaskCount(n) >= uint64(threads),
	}
	for index := range scheduler.workers {
		worker := &workerState{stats: &workerStats{}}
		if mode == ModeWorkStealing {
			worker.queue = NewWorkStealingDeque(16)
		}
		scheduler.workers[index] = worker
	}
	return scheduler, nil
}

func (s *fibScheduler) run() SchedulerReport {
	s.counters.pending.Add(1)
	s.submit(fibonacciTask{n: s.n}, 0)

	if len(s.workers) == 1 {
		s.workerLoop(0)
	} else {
		gate := NewStartGate()
		var wait sync.WaitGroup
		wait.Add(len(s.workers) - 1)
		for index := 1; index < len(s.workers); index++ {
			go func(index int) {
				defer wait.Done()
				gate.ArriveAndWait()
				s.workerLoop(index)
			}(index)
		}
		gate.OpenWhen(len(s.workers) - 1)
		s.workerLoop(0)
		wait.Wait()
	}
	return s.makeReport()
}

func (s *fibScheduler) makeReport() SchedulerReport {
	report := SchedulerReport{
		Expected:      FibonacciExpected(s.n),
		ExpectedTasks: FibonacciTaskCount(s.n),
		Pending:       s.counters.pending.Load(),
		Threads:       len(s.workers),
		PerWorker:     make([]uint64, len(s.workers)),
		Mode:          s.mode.String(),
		MinPerWorker:  ^uint64(0),
	}
	for index, worker := range s.workers {
		count := worker.stats.executed.Load()
		report.Tasks += count
		report.Result += worker.stats.result.Load()
		report.Steals += worker.stats.steals.Load()
		report.Aborts += worker.stats.aborts.Load()
		report.Attempts += worker.stats.attempts.Load()
		if count > report.MaxPerWorker {
			report.MaxPerWorker = count
		}
		if count < report.MinPerWorker {
			report.MinPerWorker = count
		}
		report.PerWorker[index] = count
	}
	report.Correct = report.Result == report.Expected &&
		report.Tasks == report.ExpectedTasks && report.Pending == 0
	return report
}

func (s *fibScheduler) submit(task fibonacciTask, worker int) {
	if s.mode == ModeWorkStealing {
		s.workers[worker].queue.Push(uint64(task.n))
		return
	}
	s.shared.Push(uint64(task.n))
}

func (s *fibScheduler) execute(task fibonacciTask, worker int) {
	if task.n <= SequentialThreshold {
		s.workers[worker].stats.result.Add(FibonacciSequential(task.n))
		s.counters.pending.Add(^uint64(0))
		return
	}
	s.counters.pending.Add(1)
	if s.mode == ModeWorkStealing {
		s.workers[worker].queue.PushPair(uint64(task.n-1), uint64(task.n-2))
		return
	}
	s.submit(fibonacciTask{n: task.n - 1}, worker)
	s.submit(fibonacciTask{n: task.n - 2}, worker)
}

func (s *fibScheduler) nextTask(worker int, random *uint64) (fibonacciTask, bool) {
	if s.mode == ModeWorkStealing {
		if value, ok := s.workers[worker].queue.Pop(); ok {
			return fibonacciTask{n: uint32(value)}, true
		}
		if len(s.workers) == 1 {
			return fibonacciTask{}, false
		}
		victimCount := len(s.workers) - 1
		stats := s.workers[worker].stats
		for attempt := 0; attempt < 4; attempt++ {
			value := nextRandom(random)
			var offset uint64
			if victimCount&(victimCount-1) == 0 {
				offset = value & uint64(victimCount-1)
			} else {
				offset = ((value >> 32) * uint64(victimCount)) >> 32
			}
			victim := int(offset)
			if victim >= worker {
				victim++
			}
			queue := s.workers[victim].queue
			if queue.Empty() {
				stats.emptySteals.Add(1)
				continue
			}
			stats.attempts.Add(1)
			result := queue.Steal()
			switch result.Status {
			case StealSuccess:
				stats.steals.Add(1)
				return fibonacciTask{n: uint32(result.Value)}, true
			case StealEmpty:
				stats.emptySteals.Add(1)
			case StealAbort:
				stats.aborts.Add(1)
			}
		}
		return fibonacciTask{}, false
	}
	value, ok := s.shared.Pop()
	return fibonacciTask{n: uint32(value)}, ok
}

func (s *fibScheduler) executeTask(task fibonacciTask, worker int) {
	s.execute(task, worker)
	s.workers[worker].stats.executed.Add(1)
}

func (s *fibScheduler) startupRound(index int, random *uint64) {
	for s.counters.pending.Load() != 0 {
		if task, ok := s.nextTask(index, random); ok {
			s.executeTask(task, index)
			break
		}
		runtime.Gosched()
	}
	if s.counters.startupReady.Add(1) == uint64(len(s.workers)) {
		s.counters.startupDone.Store(true)
	}
	for !s.counters.startupDone.Load() {
		runtime.Gosched()
	}
}

func (s *fibScheduler) workerLoop(index int) {
	random := uint64(0x9E3779B97F4A7C15) ^ ((uint64(index) + 1) * 0xD1B54A32D192ED03)
	if s.startupEnabled {
		s.startupRound(index, &random)
	}
	for {
		if s.counters.pending.Load() == 0 {
			return
		}
		if task, ok := s.nextTask(index, &random); ok {
			s.executeTask(task, index)
			continue
		}
		if s.counters.pending.Load() == 0 {
			return
		}
		runtime.Gosched()
	}
}

func nextRandom(state *uint64) uint64 {
	value := *state
	value ^= value << 12
	value ^= value >> 25
	value ^= value << 27
	*state = value
	return value * 0x2545F4914F6CDD1D
}

func RunFib(n uint32, threads int, mode SchedulerMode) (SchedulerReport, error) {
	scheduler, err := newFibScheduler(n, threads, mode)
	if err != nil {
		return SchedulerReport{}, err
	}
	return scheduler.run(), nil
}

type timedReport struct {
	seconds float64
	report  SchedulerReport
}

func median(samples []timedReport) timedReport {
	sort.Slice(samples, func(i, j int) bool { return samples[i].seconds < samples[j].seconds })
	return samples[len(samples)/2]
}

func makeBenchmarkReport(sample timedReport) BenchmarkReport {
	tasksPerSec := 0.0
	if sample.seconds > 0 {
		tasksPerSec = float64(sample.report.Tasks) / sample.seconds
	}
	return BenchmarkReport{
		Tasks:       sample.report.Tasks,
		Seconds:     sample.seconds,
		TasksPerSec: tasksPerSec,
		Correct:     sample.report.Correct,
		Steals:      sample.report.Steals,
		Threads:     sample.report.Threads,
		Mode:        sample.report.Mode,
	}
}

func BenchmarkFib(n uint32, threads int, mode SchedulerMode) (BenchmarkReport, error) {
	warmup, err := RunFib(n, threads, mode)
	if err != nil {
		return BenchmarkReport{}, err
	}
	if !warmup.Correct {
		return BenchmarkReport{}, fmt.Errorf("прогрев bench вернул неверный результат")
	}
	samples := make([]timedReport, 5)
	for index := range samples {
		start := time.Now()
		report, err := RunFib(n, threads, mode)
		seconds := time.Since(start).Seconds()
		if err != nil {
			return BenchmarkReport{}, err
		}
		if !report.Correct {
			return BenchmarkReport{}, fmt.Errorf("измерение bench вернуло неверный результат")
		}
		samples[index] = timedReport{seconds: seconds, report: report}
	}
	return makeBenchmarkReport(median(samples)), nil
}

func BenchmarkPair(n uint32, threads, rounds int) (BenchmarkPairReport, error) {
	if rounds <= 0 {
		return BenchmarkPairReport{}, fmt.Errorf("rounds: ожидалось положительное число")
	}
	for _, mode := range []SchedulerMode{ModeWorkStealing, ModeShared} {
		warmup, err := RunFib(n, threads, mode)
		if err != nil {
			return BenchmarkPairReport{}, err
		}
		if !warmup.Correct {
			return BenchmarkPairReport{}, fmt.Errorf("прогрев парного benchmark вернул неверный результат")
		}
	}

	wsSamples := make([]timedReport, 0, rounds)
	sharedSamples := make([]timedReport, 0, rounds)
	pair := BenchmarkPairReport{Rounds: rounds}
	for round := 0; round < rounds; round++ {
		order := []SchedulerMode{ModeWorkStealing, ModeShared}
		if round%2 != 0 {
			order[0], order[1] = order[1], order[0]
		}
		seconds := [2]float64{}
		for index, mode := range order {
			start := time.Now()
			report, err := RunFib(n, threads, mode)
			seconds[index] = time.Since(start).Seconds()
			if err != nil {
				return BenchmarkPairReport{}, err
			}
			if !report.Correct {
				return BenchmarkPairReport{}, fmt.Errorf("парный benchmark вернул неверный результат")
			}
			sample := timedReport{seconds: seconds[index], report: report}
			if mode == ModeWorkStealing {
				wsSamples = append(wsSamples, sample)
			} else {
				sharedSamples = append(sharedSamples, sample)
			}
		}
		wsIndex, sharedIndex := 0, 1
		if order[0] == ModeShared {
			wsIndex, sharedIndex = 1, 0
		}
		if seconds[wsIndex] < seconds[sharedIndex] {
			pair.PairedWins++
		}
	}
	pair.WS = makeBenchmarkReport(median(wsSamples))
	pair.Shared = makeBenchmarkReport(median(sharedSamples))
	if pair.WS.Seconds > 0 {
		pair.Speedup = pair.Shared.Seconds / pair.WS.Seconds
	}
	return pair, nil
}
