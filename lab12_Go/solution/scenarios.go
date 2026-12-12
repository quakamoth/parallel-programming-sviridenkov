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

type ChannelReport struct {
	Sent                   uint64 `json:"sent"`
	Received               uint64 `json:"received"`
	Sum                    uint64 `json:"sum"`
	ExpectedSum            uint64 `json:"expected_sum"`
	Xor                    uint64 `json:"xor"`
	ExpectedXor            uint64 `json:"expected_xor"`
	SendBlocks             int    `json:"send_blocks"`
	SendAfterCloseRefused  bool   `json:"send_after_close_refused"`
	ReceiveAfterCloseDrain bool   `json:"receive_after_close_drains"`
}

type PipelineReport struct {
	Items    uint64 `json:"items"`
	Stages   int    `json:"stages"`
	Checksum uint64 `json:"checksum"`
	Expected uint64 `json:"expected"`
	Received uint64 `json:"received"`
}

type CancelReport struct {
	ElapsedMs float64 `json:"elapsed_ms"`
	Processed uint64  `json:"processed"`
	Spawned   int     `json:"spawned"`
	Completed int     `json:"completed"`
	AllJoined bool    `json:"all_joined"`
}

type ScopeReport struct {
	Spawned         int    `json:"spawned"`
	Completed       int    `json:"completed"`
	ErrorPropagated bool   `json:"error_propagated"`
	Message         string `json:"message"`
}

type BenchReport struct {
	Items       uint64  `json:"items"`
	Seconds     float64 `json:"seconds"`
	ItemsPerSec float64 `json:"items_per_sec"`
	Correct     bool    `json:"correct"`
}

func StageTransform(value uint64, stage int) uint64 {
	state := value + uint64(stage) + 1
	state ^= state >> 33
	state *= 0xFF51AFD7ED558CCD
	state ^= state >> 33
	return state
}

func ExpectedPipelineChecksum(items uint64, stages int) uint64 {
	var sum uint64
	for v := uint64(1); v <= items; v++ {
		cur := v
		for s := 0; s < stages; s++ {
			cur = StageTransform(cur, s)
		}
		sum += cur
	}
	return sum
}

func executePipeline(items uint64, stages, cap int) (uint64, uint64, error) {
	if stages < 0 || stages > MaxStages {
		return 0, 0, fmt.Errorf("stages должно быть от 0 до %d", MaxStages)
	}
	if cap < 0 {
		return 0, 0, errors.New("cap должен быть >= 0")
	}

	channels := make([]*BoundedChannel[uint64], stages+1)
	for i := 0; i <= stages; i++ {
		channels[i] = NewBoundedChannel[uint64](cap)
	}

	scope := NewTaskScope()
	defer scope.Close()
	for _, ch := range channels {
		c := ch
		scope.OnCancel(func() { c.Close() })
	}

	in0 := channels[0]
	scope.Spawn(func(ctx context.Context) error {
		for v := uint64(1); v <= items; v++ {
			if ctx.Err() != nil || !in0.Send(v) {
				break
			}
		}
		in0.Close()
		return nil
	})

	for s := 0; s < stages; s++ {
		stage := s
		inCh := channels[s]
		outCh := channels[s+1]
		scope.Spawn(func(ctx context.Context) error {
			for ctx.Err() == nil {
				val, ok := inCh.Receive()
				if !ok {
					break
				}
				if !outCh.Send(StageTransform(val, stage)) {
					break
				}
			}
			outCh.Close()
			return nil
		})
	}

	var checksum uint64
	var received uint64
	tail := channels[stages]
	for {
		val, ok := tail.Receive()
		if !ok {
			break
		}
		checksum += val
		received++
	}

	if err := scope.Join(); err != nil {
		return 0, 0, err
	}
	return checksum, received, nil
}

func RunChannelScenario(cap int, items uint64, senders, receivers int) (ChannelReport, error) {
	if cap < 0 {
		return ChannelReport{}, errors.New("cap должен быть >= 0")
	}
	if senders < 0 || senders > MaxWorkers || receivers < 0 || receivers > MaxWorkers {
		return ChannelReport{}, fmt.Errorf("число потоков должно быть от 0 до %d", MaxWorkers)
	}
	if senders > 0 && items > 0 && receivers == 0 {
		return ChannelReport{}, errors.New("при ненулевых отправителях и элементах нужен хотя бы 1 получатель")
	}

	ch := NewBoundedChannel[uint64](cap)
	var sentCount atomic.Uint64
	var activeSenders atomic.Int64
	activeSenders.Store(int64(senders))

	type accum struct {
		count uint64
		sum   uint64
		xor   uint64
		_     [40]byte
	}
	accums := make([]accum, receivers)

	var recvWG sync.WaitGroup
	recvWG.Add(receivers)
	for r := 0; r < receivers; r++ {
		idx := r
		go func() {
			defer recvWG.Done()
			var cnt, sum, xv uint64
			for {
				val, ok := ch.Receive()
				if !ok {
					break
				}
				cnt++
				sum += val
				xv ^= val
			}
			accums[idx].count = cnt
			accums[idx].sum = sum
			accums[idx].xor = xv
		}()
	}

	var sendWG sync.WaitGroup
	if senders == 0 {
		ch.Close()
	} else {
		sendWG.Add(senders)
		for s := 0; s < senders; s++ {
			senderID := uint64(s)
			go func() {
				defer sendWG.Done()
				base := senderID * items
				var localSent uint64
				for k := uint64(1); k <= items; k++ {
					if ch.Send(base + k) {
						localSent++
					}
				}
				sentCount.Add(localSent)
				if activeSenders.Add(-1) == 0 {
					ch.Close()
				}
			}()
		}
	}

	sendWG.Wait()
	recvWG.Wait()

	var totalReceived, totalSum, totalXor uint64
	for _, a := range accums {
		totalReceived += a.count
		totalSum += a.sum
		totalXor ^= a.xor
	}

	totalItems := uint64(senders) * items
	var expectedSum, expectedXor uint64
	for v := uint64(1); v <= totalItems; v++ {
		expectedSum += v
		expectedXor ^= v
	}

	refused := !ch.TrySend(999) && !ch.Send(999)

	drainCh := NewBoundedChannel[uint64](4)
	drainOK := drainCh.TrySend(10) && drainCh.TrySend(20) && drainCh.TrySend(30)
	drainCh.Close()
	v1, ok1 := drainCh.Receive()
	v2, ok2 := drainCh.Receive()
	v3, ok3 := drainCh.Receive()
	_, ok4 := drainCh.Receive()
	drainOK = drainOK && ok1 && v1 == 10 && ok2 && v2 == 20 && ok3 && v3 == 30 && !ok4

	return ChannelReport{
		Sent:                   sentCount.Load(),
		Received:               totalReceived,
		Sum:                    totalSum,
		ExpectedSum:            expectedSum,
		Xor:                    totalXor,
		ExpectedXor:            expectedXor,
		SendBlocks:             ch.SendBlocks(),
		SendAfterCloseRefused:  refused,
		ReceiveAfterCloseDrain: drainOK,
	}, nil
}

func RunPipelineScenario(items uint64, stages, cap int) (PipelineReport, error) {
	checksum, received, err := executePipeline(items, stages, cap)
	if err != nil {
		return PipelineReport{}, err
	}
	expected := ExpectedPipelineChecksum(items, stages)
	return PipelineReport{
		Items:    items,
		Stages:   stages,
		Checksum: checksum,
		Expected: expected,
		Received: received,
	}, nil
}

func RunCancelScenario(stages, holdMs int) (CancelReport, error) {
	if stages < 0 || stages > MaxStages {
		return CancelReport{}, fmt.Errorf("stages должно быть от 0 до %d", MaxStages)
	}
	if holdMs < 0 {
		return CancelReport{}, errors.New("hold_ms должен быть >= 0")
	}

	const capVal = 8
	channels := make([]*BoundedChannel[uint64], stages+1)
	for i := 0; i <= stages; i++ {
		channels[i] = NewBoundedChannel[uint64](capVal)
	}

	scope := NewTaskScope()
	defer scope.Close()
	for _, ch := range channels {
		c := ch
		scope.OnCancel(func() { c.Close() })
	}

	in0 := channels[0]
	scope.Spawn(func(ctx context.Context) error {
		var seq uint64 = 1
		for ctx.Err() == nil {
			if !in0.Send(seq) {
				break
			}
			seq++
		}
		in0.Close()
		return nil
	})

	for s := 0; s < stages; s++ {
		stage := s
		inCh := channels[s]
		outCh := channels[s+1]
		scope.Spawn(func(ctx context.Context) error {
			for ctx.Err() == nil {
				val, ok := inCh.Receive()
				if !ok {
					break
				}
				for ms := 0; ms < holdMs; ms++ {
					if ctx.Err() != nil {
						return nil
					}
					time.Sleep(time.Millisecond)
				}
				if ctx.Err() != nil {
					return nil
				}
				if !outCh.Send(StageTransform(val, stage)) {
					break
				}
			}
			outCh.Close()
			return nil
		})
	}

	var processed uint64
	tail := channels[stages]
	deadline := time.Now().Add(20 * time.Millisecond)
	for time.Now().Before(deadline) {
		for {
			if _, ok := tail.TryReceive(); ok {
				processed++
			} else {
				break
			}
		}
		time.Sleep(time.Millisecond)
	}

	cancelT0 := time.Now()
	scope.Cancel()
	_ = scope.Join()
	elapsedMs := float64(time.Since(cancelT0).Nanoseconds()) / 1e6

	for {
		if _, ok := tail.TryReceive(); ok {
			processed++
		} else {
			break
		}
	}

	spawned := scope.Spawned()
	completed := scope.Completed()
	return CancelReport{
		ElapsedMs: elapsedMs,
		Processed: processed,
		Spawned:   spawned,
		Completed: completed,
		AllJoined: spawned == completed,
	}, nil
}

func RunScopeScenario(children int, fail bool) (ScopeReport, error) {
	if children < 0 || children > MaxWorkers {
		return ScopeReport{}, fmt.Errorf("children должно быть от 0 до %d", MaxWorkers)
	}

	scope := NewTaskScope()
	defer scope.Close()

	for i := 0; i < children; i++ {
		idx := i
		scope.Spawn(func(ctx context.Context) error {
			if fail && idx == 0 {
				time.Sleep(2 * time.Millisecond)
				return errors.New("child task failed")
			}
			for step := 0; step < 50; step++ {
				if ctx.Err() != nil {
					return nil
				}
				if !fail && step >= 2 {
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
	return ScopeReport{
		Spawned:         scope.Spawned(),
		Completed:       scope.Completed(),
		ErrorPropagated: err != nil,
		Message:         msg,
	}, nil
}

func RunBenchScenario(items uint64, stages, cap int) (BenchReport, error) {
	expected := ExpectedPipelineChecksum(items, stages)
	warmSum, warmRecv, err := executePipeline(items, stages, cap)
	if err != nil {
		return BenchReport{}, err
	}
	correct := warmSum == expected && warmRecv == items

	const runs = 5
	samples := make([]float64, 0, runs)
	for r := 0; r < runs; r++ {
		t0 := time.Now()
		sum, recv, runErr := executePipeline(items, stages, cap)
		if runErr != nil {
			return BenchReport{}, runErr
		}
		dt := time.Since(t0).Seconds()
		if sum != expected || recv != items {
			correct = false
		}
		samples = append(samples, dt)
	}
	sort.Float64s(samples)
	median := samples[runs/2]
	if median < 1e-9 {
		median = 1e-9
	}
	ips := float64(items) / median

	return BenchReport{
		Items:       items,
		Seconds:     median,
		ItemsPerSec: ips,
		Correct:     correct,
	}, nil
}
