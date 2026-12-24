package solution

import (
	"errors"
	"fmt"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

const (
	SequentialThreshold uint32 = 20
	MaxThreads                 = 256
	MaxThieves                 = 64
	MaxItems                   = 10_000_000
)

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

type SpinLock struct {
	locked atomic.Bool
	_      [63]byte
}

func (l *SpinLock) Lock() {
	for spins := 0; ; {
		if !l.locked.Load() && l.locked.CompareAndSwap(false, true) {
			return
		}
		spins++
		if spins >= 4 {
			runtime.Gosched()
			spins = 0
		}
	}
}

func (l *SpinLock) Unlock() { l.locked.Store(false) }

type SharedQueue struct {
	lock  SpinLock
	tasks []uint32
	head  int
}

func NewSharedQueue() *SharedQueue {
	return &SharedQueue{tasks: make([]uint32, 0, 16)}
}

func (q *SharedQueue) Push(task uint32) {
	q.lock.Lock()
	q.tasks = append(q.tasks, task)
	q.lock.Unlock()
}

func (q *SharedQueue) PushPair(a, b uint32) {
	q.lock.Lock()
	q.tasks = append(q.tasks, a, b)
	q.lock.Unlock()
}

func (q *SharedQueue) Pop() (uint32, bool) {
	q.lock.Lock()
	defer q.lock.Unlock()
	if q.head == len(q.tasks) {
		return 0, false
	}
	task := q.tasks[q.head]
	q.head++
	if q.head > 1024 && q.head*2 >= len(q.tasks) {
		n := copy(q.tasks, q.tasks[q.head:])
		q.tasks = q.tasks[:n]
		q.head = 0
	}
	return task, true
}

func FibSeq(n uint32) uint64 {
	if n > 93 {
		panic("fib(n) переполняет uint64 при n > 93")
	}
	var a, b uint64 = 0, 1
	for range n {
		a, b = b, a+b
	}
	return a
}

func FibTaskCount(n uint32) uint64 {
	if n > 93 {
		panic("fib(n) переполняет uint64 при n > 93")
	}
	var a, b uint64 = 1, 1
	for i := n; i > SequentialThreshold; i-- {
		a, b = b, 1+a+b
	}
	return b
}

type DequeCheck struct {
	Lifo            bool
	EmptyPopNull    bool
	Grew            bool
	Popped          uint64
	InitialCapacity uint64
	FinalCapacity   uint64
	RetainedBuffers uint64
}

type StealCheck struct {
	Pushed      uint64
	Retrieved   uint64
	Sum         uint64
	ExpectedSum uint64
	Xor         uint64
	ExpectedXor uint64
	Steals      uint64
	Aborts      uint64
	Attempts    uint64
	Unique      uint64
	Duplicates  uint64
	Thieves     int
	Correct     bool
}

type FibResult struct {
	Result        uint64
	Expected      uint64
	Tasks         uint64
	ExpectedTasks uint64
	Steals        uint64
	Aborts        uint64
	Attempts      uint64
	Pending       uint64
	MaxPerWorker  uint64
	MinPerWorker  uint64
	Threads       int
	PerWorker     []uint64
	Mode          string
	Correct       bool
}

type FibBench struct {
	Tasks       uint64
	Seconds     float64
	TasksPerSec float64
	Correct     bool
	Steals      uint64
	Threads     int
	Mode        string
}

type BenchPair struct {
	WS         FibBench
	Shared     FibBench
	Rounds     int
	PairedWins int
	Speedup    float64
}

type workerStats struct {
	executed atomic.Uint64
	result   atomic.Uint64
	steals   atomic.Uint64
	aborts   atomic.Uint64
	attempts atomic.Uint64
	_        [24]byte
}

type fibScheduler struct {
	n            uint32
	mode         SchedulerMode
	queues       []*WorkStealingDeque
	stats        []workerStats
	shared       *SharedQueue
	startup      bool
	startupReady paddedU64
	startupDone  atomic.Bool
	_            [63]byte
	pending      paddedU64
}

func newFibScheduler(n uint32, threads int, mode SchedulerMode) (*fibScheduler, error) {
	if threads < 1 || threads > MaxThreads {
		return nil, fmt.Errorf("число потоков должно быть в [1, %d]", MaxThreads)
	}
	if n > 93 {
		return nil, errors.New("fib(n) переполняет uint64 при n > 93")
	}
	s := &fibScheduler{
		n:       n,
		mode:    mode,
		stats:   make([]workerStats, threads),
		shared:  NewSharedQueue(),
		startup: threads > 1 && FibTaskCount(n) >= uint64(threads),
	}
	if mode == ModeWorkStealing {
		s.queues = make([]*WorkStealingDeque, threads)
		for i := range s.queues {
			s.queues[i] = NewWorkStealingDeque(16)
		}
	}
	return s, nil
}

func (s *fibScheduler) execute(n uint32, w int) {
	if n <= SequentialThreshold {
		s.stats[w].result.Add(FibSeq(n))
		s.pending.Add(^uint64(0))
		return
	}
	s.pending.Add(1)
	if s.mode == ModeWorkStealing {
		s.queues[w].PushPair(uint64(n-1), uint64(n-2))
	} else {
		s.shared.PushPair(n-1, n-2)
	}
}

func (s *fibScheduler) nextTask(w int, rng *uint64) (uint32, bool) {
	if s.mode == ModeShared {
		return s.shared.Pop()
	}
	if v, ok := s.queues[w].Pop(); ok {
		return uint32(v), true
	}
	nWorkers := len(s.queues)
	if nWorkers == 1 {
		return 0, false
	}
	for range 4 {
		*rng ^= *rng << 13
		*rng ^= *rng >> 7
		*rng ^= *rng << 17
		idx := int(*rng % uint64(nWorkers-1))
		if idx >= w {
			idx++
		}
		q := s.queues[idx]
		if q.Empty() {
			continue
		}
		s.stats[w].attempts.Add(1)
		res := q.Steal()
		if res.Status == StealSuccess {
			s.stats[w].steals.Add(1)
			return uint32(res.Value), true
		}
		if res.Status == StealAbort {
			s.stats[w].aborts.Add(1)
		}
	}
	return 0, false
}

func (s *fibScheduler) workerLoop(idx int) {
	rng := uint64(0x9E3779B97F4A7C15) ^ (uint64(idx+1) * 0xD1B54A32D192ED03)
	// Барьер холодного старта: даёт всем воркерам успеть подключиться на коротких деревьях.
	if s.startup {
		for s.pending.Load() != 0 {
			if t, ok := s.nextTask(idx, &rng); ok {
				s.execute(t, idx)
				s.stats[idx].executed.Add(1)
				break
			}
			runtime.Gosched()
		}
		if s.startupReady.Add(1) == uint64(len(s.stats)) {
			s.startupDone.Store(true)
		}
		for !s.startupDone.Load() {
			runtime.Gosched()
		}
	}
	for s.pending.Load() != 0 {
		if t, ok := s.nextTask(idx, &rng); ok {
			s.execute(t, idx)
			s.stats[idx].executed.Add(1)
		} else {
			runtime.Gosched()
		}
	}
}

func (s *fibScheduler) run() FibResult {
	s.pending.Add(1)
	if s.mode == ModeWorkStealing {
		s.queues[0].Push(uint64(s.n))
	} else {
		s.shared.Push(s.n)
	}

	if len(s.stats) == 1 {
		s.workerLoop(0)
	} else {
		var wg sync.WaitGroup
		wg.Add(len(s.stats) - 1)
		for i := 1; i < len(s.stats); i++ {
			go func(id int) {
				defer wg.Done()
				s.workerLoop(id)
			}(i)
		}
		s.workerLoop(0)
		wg.Wait()
	}

	expected := FibSeq(s.n)
	expectedTasks := FibTaskCount(s.n)
	pending := s.pending.Load()
	perWorker := make([]uint64, len(s.stats))
	var tasks, result, steals, aborts, attempts, maxW uint64
	minW := ^uint64(0)
	for i := range s.stats {
		cnt := s.stats[i].executed.Load()
		tasks += cnt
		result += s.stats[i].result.Load()
		steals += s.stats[i].steals.Load()
		aborts += s.stats[i].aborts.Load()
		attempts += s.stats[i].attempts.Load()
		if cnt > maxW {
			maxW = cnt
		}
		if cnt < minW {
			minW = cnt
		}
		perWorker[i] = cnt
	}
	return FibResult{
		Result:        result,
		Expected:      expected,
		Tasks:         tasks,
		ExpectedTasks: expectedTasks,
		Steals:        steals,
		Aborts:        aborts,
		Attempts:      attempts,
		Pending:       pending,
		MaxPerWorker:  maxW,
		MinPerWorker:  minW,
		Threads:       len(s.stats),
		PerWorker:     perWorker,
		Mode:          s.mode.String(),
		Correct:       result == expected && tasks == expectedTasks && pending == 0,
	}
}

func CheckDeque(operations uint64) (DequeCheck, error) {
	if operations > MaxItems {
		return DequeCheck{}, fmt.Errorf("число операций должно быть <= %d", MaxItems)
	}
	q := NewWorkStealingDeque(16)
	initCap := q.Capacity()
	for v := uint64(1); v <= operations; v++ {
		q.Push(v)
	}
	lifo := true
	for exp := operations; exp > 0; exp-- {
		if v, ok := q.Pop(); !ok || v != exp {
			lifo = false
		}
	}
	_, hasAny := q.Pop()
	return DequeCheck{lifo, !hasAny, q.GrowthCount() != 0, operations, initCap, q.Capacity(), q.RetainedBuffers()}, nil
}

func CheckSteal(thieves, items uint64) (StealCheck, error) {
	if thieves > MaxThieves || items > MaxItems {
		return StealCheck{}, errors.New("число воров или элементов вне допустимого диапазона")
	}
	q := NewWorkStealingDeque(16)
	seen := make([]atomic.Uint32, int(items))
	var sum, xr, completed, unique, dupes, pushed paddedU64
	var done atomic.Bool

	execute := func(id uint64) {
		if seen[id-1].CompareAndSwap(0, 1) {
			unique.Add(1)
		} else {
			dupes.Add(1)
		}
		sum.Add(id)
		for {
			old := xr.Load()
			if xr.CompareAndSwap(old, old^id) {
				break
			}
		}
		completed.Add(1)
	}

	var ready paddedU64
	var wg sync.WaitGroup
	wg.Add(int(thieves))
	for range int(thieves) {
		go func() {
			defer wg.Done()
			ready.Add(1)
			for !done.Load() {
				if completed.Load() >= items {
					break
				}
				if res := q.Steal(); res.Status == StealSuccess {
					execute(res.Value)
				} else {
					runtime.Gosched()
				}
			}
		}()
	}
	for ready.Load() < thieves {
		runtime.Gosched()
	}

	for id := uint64(1); id <= items; id++ {
		q.Push(id)
		pushed.Add(1)
		if id&1 != 0 {
			if v, ok := q.Pop(); ok {
				execute(v)
			}
		}
	}
	for {
		v, ok := q.Pop()
		if !ok {
			break
		}
		execute(v)
	}
	done.Store(true)
	wg.Wait()

	var expSum uint64
	if items%2 == 0 {
		expSum = (items / 2) * (items + 1)
	} else {
		expSum = ((items + 1) / 2) * items
	}
	var expXor uint64
	switch items & 3 {
	case 0:
		expXor = items
	case 1:
		expXor = 1
	case 2:
		expXor = items + 1
	}
	p, c, u, d := pushed.Load(), completed.Load(), unique.Load(), dupes.Load()
	s, x := sum.Load(), xr.Load()
	return StealCheck{
		Pushed:      p,
		Retrieved:   c,
		Sum:         s,
		ExpectedSum: expSum,
		Xor:         x,
		ExpectedXor: expXor,
		Steals:      q.SuccessfulSteals(),
		Aborts:      q.AbortedSteals(),
		Attempts:    q.StealAttempts(),
		Unique:      u,
		Duplicates:  d,
		Thieves:     int(thieves),
		Correct:     p == items && c == items && u == items && d == 0 && s == expSum && x == expXor && q.Empty(),
	}, nil
}

func RunFib(n uint32, threads int, mode SchedulerMode) (FibResult, error) {
	s, err := newFibScheduler(n, threads, mode)
	if err != nil {
		return FibResult{}, err
	}
	return s.run(), nil
}

func toBench(sec float64, r FibResult) FibBench {
	tps := 0.0
	if sec > 0 {
		tps = float64(r.Tasks) / sec
	}
	return FibBench{r.Tasks, sec, tps, r.Correct, r.Steals, r.Threads, r.Mode}
}

func BenchFib(n uint32, threads int, mode SchedulerMode) (FibBench, error) {
	warm, err := RunFib(n, threads, mode)
	if err != nil {
		return FibBench{}, err
	}
	if !warm.Correct {
		return FibBench{}, errors.New("прогрев бенчмарка не прошёл")
	}
	type sample struct {
		sec float64
		res FibResult
	}
	samples := make([]sample, 5)
	for i := range samples {
		t0 := time.Now()
		r, err := RunFib(n, threads, mode)
		sec := time.Since(t0).Seconds()
		if err != nil || !r.Correct {
			return FibBench{}, errors.New("прогон бенчмарка завершился с ошибкой")
		}
		samples[i] = sample{sec, r}
	}
	sort.Slice(samples, func(i, j int) bool { return samples[i].sec < samples[j].sec })
	return toBench(samples[2].sec, samples[2].res), nil
}

func BenchmarkPair(n uint32, threads, rounds int) (BenchPair, error) {
	if rounds <= 0 {
		return BenchPair{}, errors.New("число раундов должно быть больше нуля")
	}
	for _, m := range []SchedulerMode{ModeWorkStealing, ModeShared} {
		w, err := RunFib(n, threads, m)
		if err != nil || !w.Correct {
			return BenchPair{}, errors.New("прогрев парного бенчмарка не прошёл")
		}
	}
	type sample struct {
		sec float64
		res FibResult
	}
	wsS, shS := make([]sample, 0, rounds), make([]sample, 0, rounds)
	wins := 0
	for round := range rounds {
		modes := [2]SchedulerMode{ModeWorkStealing, ModeShared}
		if round%2 != 0 {
			modes = [2]SchedulerMode{ModeShared, ModeWorkStealing}
		}
		var secs [2]float64
		for i, m := range modes {
			t0 := time.Now()
			r, err := RunFib(n, threads, m)
			secs[i] = time.Since(t0).Seconds()
			if err != nil || !r.Correct {
				return BenchPair{}, errors.New("прогон парного бенчмарка завершился с ошибкой")
			}
			if m == ModeWorkStealing {
				wsS = append(wsS, sample{secs[i], r})
			} else {
				shS = append(shS, sample{secs[i], r})
			}
		}
		wsT, shT := secs[0], secs[1]
		if modes[0] == ModeShared {
			wsT, shT = secs[1], secs[0]
		}
		if wsT < shT {
			wins++
		}
	}
	sort.Slice(wsS, func(i, j int) bool { return wsS[i].sec < wsS[j].sec })
	sort.Slice(shS, func(i, j int) bool { return shS[i].sec < shS[j].sec })
	ws := toBench(wsS[rounds/2].sec, wsS[rounds/2].res)
	sh := toBench(shS[rounds/2].sec, shS[rounds/2].res)
	speedup := 0.0
	if ws.Seconds > 0 {
		speedup = sh.Seconds / ws.Seconds
	}
	return BenchPair{ws, sh, rounds, wins, speedup}, nil
}
