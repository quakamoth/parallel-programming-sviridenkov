package solution

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

const (
	MaxStages  = 128
	MaxWorkers = 256
)

const (
	rvIdle = iota
	rvOffered
	rvOfferedNoWait
	rvTaken
)

type BoundedChannel[T any] struct {
	capacity         int
	mu               sync.Mutex
	notEmpty         *sync.Cond
	notFull          *sync.Cond
	buffer           []T
	head             int
	tail             int
	size             int
	waitingSenders   int
	waitingReceivers int
	sendBlocks       int
	closed           bool

	rvState int
	rvItem  T
}

func NewBoundedChannel[T any](capacity int) *BoundedChannel[T] {
	if capacity < 0 {
		capacity = 0
	}
	ch := &BoundedChannel[T]{capacity: capacity}
	if capacity > 0 {
		ch.buffer = make([]T, capacity)
	}
	ch.notEmpty = sync.NewCond(&ch.mu)
	ch.notFull = sync.NewCond(&ch.mu)
	return ch
}

func (c *BoundedChannel[T]) Capacity() int { return c.capacity }

func (c *BoundedChannel[T]) Send(value T) bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.capacity == 0 {
		for c.rvState != rvIdle && !c.closed {
			c.waitingSenders++
			c.notFull.Wait()
			c.waitingSenders--
		}
		if c.closed {
			return false
		}
		c.rvState = rvOffered
		c.rvItem = value
		c.sendBlocks++
		if c.waitingReceivers > 0 {
			c.notEmpty.Signal()
		}
		for (c.rvState == rvOffered) && !c.closed {
			c.waitingSenders++
			c.notFull.Wait()
			c.waitingSenders--
		}
		delivered := c.rvState == rvTaken
		var zero T
		c.rvItem = zero
		c.rvState = rvIdle
		if c.waitingSenders > 0 {
			c.notFull.Signal()
		}
		return delivered
	}

	for c.size == c.capacity && !c.closed {
		c.sendBlocks++
		c.waitingSenders++
		c.notFull.Wait()
		c.waitingSenders--
	}
	if c.closed {
		return false
	}
	c.pushBuffered(value)
	return true
}

func (c *BoundedChannel[T]) TrySend(value T) bool {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.closed {
		return false
	}
	if c.capacity == 0 {
		if c.rvState != rvIdle || c.waitingReceivers == 0 {
			return false
		}
		c.rvState = rvOfferedNoWait
		c.rvItem = value
		c.notEmpty.Signal()
		return true
	}
	if c.size == c.capacity {
		return false
	}
	c.pushBuffered(value)
	return true
}

func (c *BoundedChannel[T]) Receive() (T, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.capacity == 0 {
		for c.rvState != rvOffered && c.rvState != rvOfferedNoWait && !c.closed {
			c.waitingReceivers++
			c.notEmpty.Wait()
			c.waitingReceivers--
		}
		return c.popLocked()
	}

	for c.size == 0 && !c.closed {
		c.waitingReceivers++
		c.notEmpty.Wait()
		c.waitingReceivers--
	}
	// Сначала дренируем оставшиеся элементы, даже если канал уже закрыт.
	return c.popLocked()
}

func (c *BoundedChannel[T]) TryReceive() (T, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.popLocked()
}

func (c *BoundedChannel[T]) pushBuffered(value T) {
	c.buffer[c.tail] = value
	c.tail = (c.tail + 1) % c.capacity
	c.size++
	if c.waitingReceivers > 0 {
		c.notEmpty.Signal()
	}
}

func (c *BoundedChannel[T]) popLocked() (T, bool) {
	var zero T
	if c.capacity == 0 {
		if c.rvState != rvOffered && c.rvState != rvOfferedNoWait {
			return zero, false
		}
		out := c.rvItem
		c.rvItem = zero
		if c.rvState == rvOffered {
			c.rvState = rvTaken
			c.notFull.Broadcast()
		} else {
			c.rvState = rvIdle
			if c.waitingSenders > 0 {
				c.notFull.Signal()
			}
		}
		return out, true
	}
	if c.size == 0 {
		return zero, false
	}
	out := c.buffer[c.head]
	c.buffer[c.head] = zero
	c.head = (c.head + 1) % c.capacity
	c.size--
	if c.waitingSenders > 0 {
		c.notFull.Signal()
	}
	return out, true
}

func (c *BoundedChannel[T]) Close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = true
	c.notEmpty.Broadcast()
	c.notFull.Broadcast()
}

func (c *BoundedChannel[T]) SendBlocks() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.sendBlocks
}

func (c *BoundedChannel[T]) IsClosed() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.closed
}

type TaskScope struct {
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu        sync.Mutex
	firstErr  error
	hooks     []func()
	cancelled bool

	spawned   atomic.Int64
	completed atomic.Int64
}

func NewTaskScope() *TaskScope {
	ctx, cancel := context.WithCancel(context.Background())
	return &TaskScope{ctx: ctx, cancel: cancel}
}

func (s *TaskScope) Context() context.Context { return s.ctx }
func (s *TaskScope) Spawned() int             { return int(s.spawned.Load()) }
func (s *TaskScope) Completed() int           { return int(s.completed.Load()) }

func (s *TaskScope) OnCancel(hook func()) {
	if hook == nil {
		return
	}
	s.mu.Lock()
	if !s.cancelled {
		s.hooks = append(s.hooks, hook)
		s.mu.Unlock()
		return
	}
	s.mu.Unlock()
	hook()
}

func (s *TaskScope) Cancel() {
	s.mu.Lock()
	s.cancelled = true
	hooks := append([]func(){}, s.hooks...)
	s.mu.Unlock()

	s.cancel()
	for _, hook := range hooks {
		hook()
	}
}

func (s *TaskScope) Spawn(fn func(ctx context.Context) error) {
	s.spawned.Add(1)
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		defer s.completed.Add(1)
		if err := fn(s.ctx); err != nil {
			s.mu.Lock()
			if s.firstErr == nil {
				s.firstErr = err
			}
			s.mu.Unlock()
			s.Cancel()
		}
	}()
}

func (s *TaskScope) Join() error {
	s.wg.Wait()
	s.mu.Lock()
	err := s.firstErr
	s.mu.Unlock()
	return err
}

func (s *TaskScope) Close() {
	s.wg.Wait()
	s.cancel()
}

type ChannelCheck struct {
	Sent                   uint64
	Received               uint64
	Sum                    uint64
	ExpectedSum            uint64
	Xor                    uint64
	ExpectedXor            uint64
	SendBlocks             int
	SendAfterCloseRefused  bool
	ReceiveAfterCloseDrain bool
}

type PipelineResult struct {
	Items    uint64
	Stages   int
	Checksum uint64
	Expected uint64
	Received uint64
}

type CancelResult struct {
	ElapsedMs float64
	Processed uint64
	Spawned   int
	Completed int
	AllJoined bool
}

type ScopeCheck struct {
	Spawned         int
	Completed       int
	ErrorPropagated bool
	Message         string
}

type BenchResult struct {
	Items       uint64
	Seconds     float64
	ItemsPerSec float64
	Correct     bool
}

func StageTransform(value uint64, stage int) uint64 {
	s := value + uint64(stage) + 1
	s ^= s >> 33
	s *= 0xFF51AFD7ED558CCD
	return s ^ (s >> 33)
}

func ExpectedPipelineChecksum(items uint64, stages int) uint64 {
	var sum uint64
	for v := uint64(1); v <= items; v++ {
		cur := v
		for s := range stages {
			cur = StageTransform(cur, s)
		}
		sum += cur
	}
	return sum
}

func makeStageChannels(stages, cap int, scope *TaskScope) ([]*BoundedChannel[uint64], error) {
	if stages < 0 || stages > MaxStages {
		return nil, fmt.Errorf("число стадий должно быть в [0, %d]", MaxStages)
	}
	if cap < 0 {
		return nil, errors.New("ёмкость канала должна быть >= 0")
	}
	channels := make([]*BoundedChannel[uint64], stages+1)
	for i := range channels {
		ch := NewBoundedChannel[uint64](cap)
		channels[i] = ch
		scope.OnCancel(func() { ch.Close() })
	}
	return channels, nil
}

func runPipelineRaw(items uint64, stages, cap int) (uint64, uint64, error) {
	scope := NewTaskScope()
	defer scope.Close()
	channels, err := makeStageChannels(stages, cap, scope)
	if err != nil {
		return 0, 0, err
	}

	in0 := channels[0]
	scope.Spawn(func(ctx context.Context) error {
		defer in0.Close()
		for v := uint64(1); v <= items; v++ {
			if ctx.Err() != nil || !in0.Send(v) {
				break
			}
		}
		return nil
	})

	for s := range stages {
		stage := s
		inCh, outCh := channels[s], channels[s+1]
		scope.Spawn(func(ctx context.Context) error {
			defer outCh.Close()
			for ctx.Err() == nil {
				val, ok := inCh.Receive()
				if !ok || !outCh.Send(StageTransform(val, stage)) {
					break
				}
			}
			return nil
		})
	}

	var checksum, received uint64
	tail := channels[stages]
	for {
		val, ok := tail.Receive()
		if !ok {
			break
		}
		checksum += val
		received++
	}
	return checksum, received, scope.Join()
}

func CheckChannel(cap int, items uint64, senders, receivers int) (ChannelCheck, error) {
	if cap < 0 {
		return ChannelCheck{}, errors.New("ёмкость канала должна быть >= 0")
	}
	if senders < 0 || senders > MaxWorkers || receivers < 0 || receivers > MaxWorkers {
		return ChannelCheck{}, fmt.Errorf("число потоков должно быть в [0, %d]", MaxWorkers)
	}
	if senders > 0 && items > 0 && receivers == 0 {
		return ChannelCheck{}, errors.New("нужен хотя бы один получатель")
	}

	ch := NewBoundedChannel[uint64](cap)
	var sentCount atomic.Uint64
	var active atomic.Int64
	active.Store(int64(senders))

	type acc struct {
		count uint64
		sum   uint64
		xr    uint64
	}
	accums := make([]acc, receivers)
	var recvWG, sendWG sync.WaitGroup
	recvWG.Add(receivers)
	for r := range receivers {
		go func(idx int) {
			defer recvWG.Done()
			var local acc
			for {
				v, ok := ch.Receive()
				if !ok {
					break
				}
				local.count++
				local.sum += v
				local.xr ^= v
			}
			accums[idx] = local
		}(r)
	}

	if senders == 0 {
		ch.Close()
	} else {
		sendWG.Add(senders)
		for s := range senders {
			go func(sid int) {
				defer sendWG.Done()
				base := uint64(sid) * items
				var local uint64
				for k := uint64(1); k <= items; k++ {
					if ch.Send(base + k) {
						local++
					}
				}
				sentCount.Add(local)
				if active.Add(-1) == 0 {
					ch.Close()
				}
			}(s)
		}
	}
	sendWG.Wait()
	recvWG.Wait()

	var received, sum, xr uint64
	for _, a := range accums {
		received += a.count
		sum += a.sum
		xr ^= a.xr
	}
	total := uint64(senders) * items
	var expSum uint64
	if total%2 == 0 {
		expSum = (total / 2) * (total + 1)
	} else {
		expSum = ((total + 1) / 2) * total
	}
	var expXor uint64
	switch total & 3 {
	case 0:
		expXor = total
	case 1:
		expXor = 1
	case 2:
		expXor = total + 1
	}

	refused := !ch.TrySend(999) && !ch.Send(999)

	drain := NewBoundedChannel[uint64](4)
	drainOK := drain.TrySend(10) && drain.TrySend(20) && drain.TrySend(30)
	drain.Close()
	d1, ok1 := drain.Receive()
	d2, ok2 := drain.Receive()
	d3, ok3 := drain.Receive()
	_, ok4 := drain.Receive()
	drainOK = drainOK && ok1 && d1 == 10 && ok2 && d2 == 20 && ok3 && d3 == 30 && !ok4

	return ChannelCheck{
		Sent:                   sentCount.Load(),
		Received:               received,
		Sum:                    sum,
		ExpectedSum:            expSum,
		Xor:                    xr,
		ExpectedXor:            expXor,
		SendBlocks:             ch.SendBlocks(),
		SendAfterCloseRefused:  refused,
		ReceiveAfterCloseDrain: drainOK,
	}, nil
}

func RunPipeline(items uint64, stages, cap int) (PipelineResult, error) {
	checksum, received, err := runPipelineRaw(items, stages, cap)
	if err != nil {
		return PipelineResult{}, err
	}
	return PipelineResult{items, stages, checksum, ExpectedPipelineChecksum(items, stages), received}, nil
}

func RunCancel(stages, holdMs int) (CancelResult, error) {
	if holdMs < 0 {
		return CancelResult{}, errors.New("hold_ms должно быть >= 0")
	}
	scope := NewTaskScope()
	defer scope.Close()
	channels, err := makeStageChannels(stages, 8, scope)
	if err != nil {
		return CancelResult{}, err
	}

	in0 := channels[0]
	scope.Spawn(func(ctx context.Context) error {
		defer in0.Close()
		for seq := uint64(1); ctx.Err() == nil && in0.Send(seq); seq++ {
		}
		return nil
	})

	for s := range stages {
		stage := s
		inCh, outCh := channels[s], channels[s+1]
		scope.Spawn(func(ctx context.Context) error {
			defer outCh.Close()
			for ctx.Err() == nil {
				val, ok := inCh.Receive()
				if !ok {
					break
				}
				for range holdMs {
					if ctx.Err() != nil {
						return nil
					}
					time.Sleep(time.Millisecond)
				}
				if ctx.Err() != nil || !outCh.Send(StageTransform(val, stage)) {
					break
				}
			}
			return nil
		})
	}

	var processed uint64
	tail := channels[stages]
	deadline := time.Now().Add(20 * time.Millisecond)
	for time.Now().Before(deadline) {
		for {
			if _, ok := tail.TryReceive(); !ok {
				break
			}
			processed++
		}
		time.Sleep(time.Millisecond)
	}

	t0 := time.Now()
	scope.Cancel()
	_ = scope.Join()
	elapsedMs := time.Since(t0).Seconds() * 1000.0

	for {
		if _, ok := tail.TryReceive(); !ok {
			break
		}
		processed++
	}

	spawned, completed := scope.Spawned(), scope.Completed()
	return CancelResult{elapsedMs, processed, spawned, completed, spawned == completed}, nil
}

func CheckScope(children int, fail bool) (ScopeCheck, error) {
	if children < 0 || children > MaxWorkers {
		return ScopeCheck{}, fmt.Errorf("число дочерних задач должно быть в [0, %d]", MaxWorkers)
	}
	scope := NewTaskScope()
	defer scope.Close()

	for i := range children {
		idx := i
		scope.Spawn(func(ctx context.Context) error {
			if fail && idx == 0 {
				time.Sleep(2 * time.Millisecond)
				return errors.New("child task failed")
			}
			for step := range 50 {
				if ctx.Err() != nil || (!fail && step >= 2) {
					return nil
				}
				time.Sleep(time.Millisecond)
			}
			return nil
		})
	}

	err := scope.Join()
	msg := ""
	if err != nil {
		msg = err.Error()
	}
	return ScopeCheck{scope.Spawned(), scope.Completed(), err != nil, msg}, nil
}

func BenchPipeline(items uint64, stages, cap int) (BenchResult, error) {
	expected := ExpectedPipelineChecksum(items, stages)
	warmSum, warmRecv, err := runPipelineRaw(items, stages, cap)
	if err != nil {
		return BenchResult{}, err
	}
	correct := warmSum == expected && warmRecv == items

	var samples [5]float64
	for i := range samples {
		t0 := time.Now()
		sum, recv, err := runPipelineRaw(items, stages, cap)
		if err != nil {
			return BenchResult{}, err
		}
		samples[i] = time.Since(t0).Seconds()
		correct = correct && sum == expected && recv == items
	}
	sort.Float64s(samples[:])
	median := samples[2]
	if median < 1e-9 {
		median = 1e-9
	}
	return BenchResult{items, median, float64(items) / median, correct}, nil
}
