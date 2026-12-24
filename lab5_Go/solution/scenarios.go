package solution

import (
	"runtime"
	"sync"
	"sync/atomic"
	"time"
)

type StackResult struct {
	Pushed       uint64
	Popped       uint64
	PushSum      uint64
	PopSum       uint64
	RemainingSum uint64
	Allocated    uint64
	Freed        uint64
}

type AbaResult struct {
	Mode         string
	Reproduced   bool
	PushedSum    uint64
	PoppedSum    uint64
	RemainingSum uint64
}

type DrainResult struct {
	Popped         uint64
	LIFO           bool
	EmptyPopFailed bool
}

type BenchResult struct {
	Operations uint64
	Seconds    float64
	OpsPerSec  float64
}

func newGuardedStack() *Stack { return NewGuardedStack() }

func newNaiveStack() (*Stack, *NodePool) {
	pool := NewNodePool()
	return NewNaiveStack(pool), pool
}

func RunStack(threads int, ops uint64, naive bool) StackResult {
	var stack *Stack
	if naive {
		stack, _ = newNaiveStack()
	} else {
		stack = newGuardedStack()
	}

	var pushed, popped, pushSum, popSum atomic.Uint64
	var wg sync.WaitGroup
	wg.Add(threads)

	for threadIndex := range threads {
		go func(index int) {
			defer wg.Done()
			var localPushed, localPopped, localPushSum, localPopSum uint64
			for step := range ops {
				value := uint64(index)*1_000_003 + step + 1
				stack.Push(value)
				localPushed++
				localPushSum += value

				var taken uint64
				var ok bool
				if naive {
					taken, ok = stack.PopNaive()
				} else {
					taken, ok = stack.Pop()
				}
				if ok {
					localPopped++
					localPopSum += taken
				}
			}
			pushed.Add(localPushed)
			popped.Add(localPopped)
			pushSum.Add(localPushSum)
			popSum.Add(localPopSum)
		}(threadIndex)
	}
	wg.Wait()

	remaining := uint64(0)
	if naive {
		remaining = stack.DrainSumNaive()
	} else {
		remaining = stack.DrainSum()
	}

	return StackResult{
		Pushed:       pushed.Load(),
		Popped:       popped.Load(),
		PushSum:      pushSum.Load(),
		PopSum:       popSum.Load(),
		RemainingSum: remaining,
		Allocated:    stack.Allocated(),
		Freed:        stack.Freed(),
	}
}

func RunAba(mode string) AbaResult {
	guarded := mode == "guarded"
	var stack *Stack
	if guarded {
		stack = newGuardedStack()
	} else {
		stack, _ = newNaiveStack()
	}

	stack.Push(3)
	stack.Push(2)
	stack.Push(1)

	var ready, proceed, victimOK atomic.Bool
	var victimValue atomic.Uint64
	var victimWG sync.WaitGroup

	popFn := stack.PopNaive
	hookPopFn := stack.PopNaiveWithHook
	drainFn := stack.DrainSumNaive
	modeName := "naive"
	if guarded {
		popFn = stack.Pop
		hookPopFn = stack.PopGuardedWithHook
		drainFn = stack.DrainSum
		modeName = "guarded"
	}

	victimWG.Add(1)
	go func() {
		defer victimWG.Done()
		var once sync.Once
		value, ok := hookPopFn(func(_, _ *Node) {
			once.Do(func() { ready.Store(true) })
			for !proceed.Load() {
				runtime.Gosched()
			}
		})
		victimValue.Store(value)
		victimOK.Store(ok)
	}()

	for !ready.Load() {
		runtime.Gosched()
	}

	first, _ := popFn()
	second, _ := popFn()
	stack.Push(1)

	proceed.Store(true)
	victimWG.Wait()

	poppedSum := first + second
	if victimOK.Load() {
		poppedSum += victimValue.Load()
	}

	remaining := drainFn()
	const pushedSum = 1 + 2 + 3 + 1

	return AbaResult{
		Mode:         modeName,
		Reproduced:   pushedSum != poppedSum+remaining,
		PushedSum:    pushedSum,
		PoppedSum:    poppedSum,
		RemainingSum: remaining,
	}
}

func RunDrain(items uint64) DrainResult {
	stack := newGuardedStack()

	for value := range items {
		stack.Push(value + 1)
	}

	popped := uint64(0)
	lifo := true
	expected := items
	for {
		value, ok := stack.Pop()
		if !ok {
			break
		}
		if value != expected {
			lifo = false
		}
		popped++
		if expected > 0 {
			expected--
		}
	}

	_, emptyPopOK := stack.Pop()

	return DrainResult{Popped: popped, LIFO: lifo, EmptyPopFailed: !emptyPopOK}
}

func RunBench(threads int, ops uint64, naive bool) BenchResult {
	start := time.Now()
	result := RunStack(threads, ops, naive)
	seconds := time.Since(start).Seconds()

	total := result.Pushed + result.Popped
	perSec := 0.0
	if seconds > 0 {
		perSec = float64(total) / seconds
	}
	return BenchResult{Operations: total, Seconds: seconds, OpsPerSec: perSec}
}
