package solution

import (
	"context"
	"fmt"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"time"
)

const MaxNestedDepth uint64 = 20

type queueLock struct {
	locked atomic.Bool
}

func (l *queueLock) Lock() {
	for !l.locked.CompareAndSwap(false, true) {
		runtime.Gosched()
	}
}

func (l *queueLock) Unlock() {
	l.locked.Store(false)
}

type Future[T any] struct {
	mu        *queueLock
	ready     *sync.Cond
	done      bool
	value     T
	fulfilled bool
}

func newFuture[T any]() *Future[T] {
	lock := &queueLock{}
	return &Future[T]{
		mu:    lock,
		ready: sync.NewCond(lock),
	}
}

func (f *Future[T]) fulfil(value T) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.done {
		return
	}
	f.value = value
	f.fulfilled = true
	f.done = true
	f.ready.Broadcast()
}

func (f *Future[T]) abandon() {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.done {
		return
	}
	f.done = true
	f.ready.Broadcast()
}

func (f *Future[T]) Get() (T, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for !f.done {
		f.ready.Wait()
	}
	return f.value, f.fulfilled
}

func (f *Future[T]) IsReady() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.done
}

type task struct {
	ctx     context.Context
	run     func(context.Context)
	cancel  context.CancelFunc
	abandon func()
}

type taskQueue struct {
	items []task
	head  int
	size  int
}

func (q *taskQueue) push(value task) {
	if q.size == len(q.items) {
		capacity := len(q.items) * 2
		if capacity == 0 {
			capacity = 64
		}
		grown := make([]task, capacity)
		for i := 0; i < q.size; i++ {
			grown[i] = q.items[(q.head+i)%len(q.items)]
		}
		q.items = grown
		q.head = 0
	}
	q.items[(q.head+q.size)%len(q.items)] = value
	q.size++
}

func (q *taskQueue) pop() (task, bool) {
	if q.size == 0 {
		return task{}, false
	}
	value := q.items[q.head]
	q.items[q.head] = task{}
	q.head = (q.head + 1) % len(q.items)
	q.size--
	if q.size == 0 {
		q.head = 0
	}
	return value, true
}

func (q *taskQueue) drain() []task {
	dropped := make([]task, 0, q.size)
	for {
		value, ok := q.pop()
		if !ok {
			break
		}
		dropped = append(dropped, value)
	}
	q.items = nil
	q.head = 0
	return dropped
}

type Handle struct {
	pool *ThreadPool
}

type ThreadPool struct {
	mu             queueLock
	ready          *sync.Cond
	tasks          taskQueue
	waitingWorkers int
	stopped        bool
	ctx            context.Context
	cancel         context.CancelFunc
	completed      atomic.Uint64
	workers        sync.WaitGroup
	threads        int
}

func NewThreadPool(threads int) *ThreadPool {
	if threads < 1 {
		threads = 1
	}

	ctx, cancel := context.WithCancel(context.Background())
	p := &ThreadPool{
		ctx:     ctx,
		cancel:  cancel,
		threads: threads,
	}
	p.ready = sync.NewCond(&p.mu)

	p.workers.Add(threads)
	for i := 0; i < threads; i++ {
		go p.worker()
	}
	return p
}

func (p *ThreadPool) Threads() int { return p.threads }

func (p *ThreadPool) Completed() uint64 { return p.completed.Load() }

func (p *ThreadPool) Context() context.Context { return p.ctx }

func (p *ThreadPool) Handle() Handle { return Handle{pool: p} }

func (p *ThreadPool) makeTask(ctx context.Context, run func(context.Context), abandon func()) task {
	if ctx == nil {
		ctx = context.Background()
	}
	taskCtx, cancel := context.WithCancelCause(ctx)
	stopPool := context.AfterFunc(p.ctx, func() {
		cancel(context.Cause(p.ctx))
	})
	return task{
		ctx:     taskCtx,
		run:     run,
		cancel:  func() { stopPool(); cancel(context.Canceled) },
		abandon: abandon,
	}
}

func (p *ThreadPool) Submit(ctx context.Context, run func(context.Context)) bool {
	return p.submit(p.makeTask(ctx, run, nil))
}

func (p *ThreadPool) submit(value task) bool {
	p.mu.Lock()
	if p.stopped {
		p.mu.Unlock()
		p.discard(value)
		return false
	}
	shouldNotify := p.waitingWorkers > 0
	p.tasks.push(value)
	p.mu.Unlock()

	if shouldNotify {
		p.ready.Signal()
	}
	return true
}

func (p *ThreadPool) discard(value task) {
	if value.cancel != nil {
		value.cancel()
	}
	if value.abandon != nil {
		value.abandon()
	}
}

func SubmitValue[T any](ctx context.Context, p *ThreadPool, run func(context.Context) T) *Future[T] {
	future := newFuture[T]()
	p.submit(p.makeTask(ctx, func(taskCtx context.Context) {
		defer future.abandon()
		future.fulfil(run(taskCtx))
	}, future.abandon))
	return future
}

func (p *ThreadPool) Shutdown() { p.stopPool(false) }

func (p *ThreadPool) ShutdownNow() { p.stopPool(true) }

func (p *ThreadPool) stopPool(now bool) {
	p.mu.Lock()
	if p.stopped {
		p.mu.Unlock()
		p.workers.Wait()
		p.cancel()
		return
	}
	p.stopped = true
	var dropped []task
	if now {
		dropped = p.tasks.drain()
	}
	p.mu.Unlock()

	p.ready.Broadcast()
	if now {
		for _, value := range dropped {
			p.discard(value)
		}
		p.cancel()
	}

	p.workers.Wait()
	p.cancel()
}

func (p *ThreadPool) nextTask() (task, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for p.tasks.size == 0 && !p.stopped {
		p.waitingWorkers++
		p.ready.Wait()
		p.waitingWorkers--
	}
	if p.tasks.size == 0 {
		return task{}, false
	}
	return p.tasks.pop()
}

func (p *ThreadPool) worker() {
	defer p.workers.Done()
	for {
		value, ok := p.nextTask()
		if !ok {
			return
		}
		p.execute(value)
	}
}

func (p *ThreadPool) execute(value task) {
	defer p.completed.Add(1)
	defer value.cancel()
	defer func() {
		if recovered := recover(); recovered != nil {
			fmt.Fprintf(os.Stderr, "lab4: panic в задаче: %v; рабочий продолжает работу\n", recovered)
		}
	}()
	value.run(value.ctx)
}

func (h Handle) Submit(ctx context.Context, run func(context.Context)) bool {
	return h.pool.Submit(ctx, run)
}

func (h Handle) Completed() uint64 { return h.pool.Completed() }

type SumResult struct {
	Completed uint64
	Total     uint64
	Expected  uint64
	Rejected  uint64
}

type FuturesResult struct {
	Sum       uint64
	Expected  uint64
	Abandoned uint64
}

type ShutdownResult struct {
	Submitted uint64
	Completed uint64
	ElapsedMS float64
}

type RejectResult struct {
	AcceptedBefore uint64
	AcceptedAfter  uint64
	Rejected       bool
}

type NestedResult struct {
	Completed uint64
	Expected  uint64
}

type BenchResult struct {
	Tasks       uint64
	Seconds     float64
	TasksPerSec float64
}

func RunSum(threads int, tasks uint64) SumResult {
	pool := NewThreadPool(threads)
	var counter atomic.Uint64
	var accepted uint64

	for i := uint64(0); i < tasks; i++ {
		if pool.Submit(context.Background(), func(context.Context) { counter.Add(1) }) {
			accepted++
		}
	}
	pool.Shutdown()

	return SumResult{
		Completed: counter.Load(),
		Total:     accepted,
		Expected:  tasks,
		Rejected:  tasks - accepted,
	}
}

func RunFutures(threads int, tasks uint64) FuturesResult {
	pool := NewThreadPool(threads)

	futures := make([]*Future[uint64], 0, tasks)
	for i := uint64(1); i <= tasks; i++ {
		value := i
		futures = append(futures, SubmitValue(context.Background(), pool,
			func(context.Context) uint64 { return value }))
	}

	var sum, abandoned uint64
	for _, future := range futures {
		value, ok := future.Get()
		if !ok {
			abandoned++
			continue
		}
		sum += value
	}
	pool.Shutdown()

	return FuturesResult{
		Sum:       sum,
		Expected:  tasks * (tasks + 1) / 2,
		Abandoned: abandoned,
	}
}

func RunShutdown(threads int, tasks, taskMS uint64, drain bool) ShutdownResult {
	pool := NewThreadPool(threads)
	var completed atomic.Uint64
	var accepted uint64

	for i := uint64(0); i < tasks; i++ {
		if pool.Submit(context.Background(), func(ctx context.Context) {
			for left := taskMS; left > 0; left-- {
				if ctx.Err() != nil {
					return
				}
				time.Sleep(time.Millisecond)
			}
			completed.Add(1)
		}) {
			accepted++
		}
	}

	start := time.Now()
	if drain {
		pool.Shutdown()
	} else {
		pool.ShutdownNow()
	}
	elapsed := time.Since(start).Seconds() * 1000

	return ShutdownResult{
		Submitted: accepted,
		Completed: completed.Load(),
		ElapsedMS: elapsed,
	}
}

func RunReject(threads int) RejectResult {
	pool := NewThreadPool(threads)

	var before uint64
	if pool.Submit(context.Background(), func(context.Context) {}) {
		before = 1
	}
	pool.Shutdown()

	var after uint64
	if pool.Submit(context.Background(), func(context.Context) {}) {
		after = 1
	}

	return RejectResult{AcceptedBefore: before, AcceptedAfter: after, Rejected: after == 0}
}

func spawnTree(handle Handle, completed *atomic.Uint64, failed *atomic.Uint64, depth uint64) bool {
	if depth == 0 {
		return true
	}
	return handle.Submit(context.Background(), func(context.Context) {
		completed.Add(1)
		if depth > 1 {
			left := spawnTree(handle, completed, failed, depth-1)
			right := spawnTree(handle, completed, failed, depth-1)
			if !left || !right {
				failed.Add(1)
			}
		}
	})
}

func waitForCounter(counter *atomic.Uint64, target uint64, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for counter.Load() < target {
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(100 * time.Microsecond)
	}
	return true
}

func RunNested(threads int, depth uint64) (NestedResult, error) {
	if depth > MaxNestedDepth {
		return NestedResult{}, fmt.Errorf("nested: неподдерживаемая глубина %d; максимум %d",
			depth, MaxNestedDepth)
	}
	if depth == 0 {
		return NestedResult{}, nil
	}

	pool := NewThreadPool(threads)
	completed := &atomic.Uint64{}
	failed := &atomic.Uint64{}
	expected := (uint64(1) << depth) - 1

	if !spawnTree(pool.Handle(), completed, failed, depth) {
		pool.Shutdown()
		return NestedResult{}, fmt.Errorf("nested: пул отклонил корень дерева")
	}
	if !waitForCounter(completed, expected, 30*time.Second) || failed.Load() != 0 {
		pool.ShutdownNow()
		return NestedResult{}, fmt.Errorf("nested: дерево не завершилось или пул отклонил задачи")
	}

	pool.Shutdown()
	return NestedResult{Completed: completed.Load(), Expected: expected}, nil
}

func RunBench(threads int, tasks uint64) (BenchResult, error) {
	pool := NewThreadPool(threads)
	var counter atomic.Uint64
	var accepted uint64

	start := time.Now()
	for i := uint64(0); i < tasks; i++ {
		if !pool.Submit(context.Background(), func(context.Context) { counter.Add(1) }) {
			pool.ShutdownNow()
			return BenchResult{}, fmt.Errorf("bench: пул отклонил задачу")
		}
		accepted++
	}
	if !waitForCounter(&counter, accepted, 30*time.Second) {
		pool.ShutdownNow()
		return BenchResult{}, fmt.Errorf("bench: задачи не завершились за отведённое время")
	}
	seconds := time.Since(start).Seconds()
	pool.Shutdown()

	perSec := 0.0
	if seconds > 0 {
		perSec = float64(accepted) / seconds
	}
	return BenchResult{Tasks: counter.Load(), Seconds: seconds, TasksPerSec: perSec}, nil
}
