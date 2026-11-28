package solution

import (
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
)

const MaxItems = 10_000_000
const MaxThieves = 64

type DequeReport struct {
	Lifo            bool   `json:"lifo"`
	EmptyPopNull    bool   `json:"empty_pop_null"`
	Grew            bool   `json:"grew"`
	Popped          uint64 `json:"popped"`
	InitialCapacity uint64 `json:"initial_capacity"`
	FinalCapacity   uint64 `json:"final_capacity"`
	RetainedBuffers uint64 `json:"retained_buffers"`
}

type StealReport struct {
	Pushed      uint64 `json:"pushed"`
	Retrieved   uint64 `json:"retrieved"`
	Sum         uint64 `json:"sum"`
	ExpectedSum uint64 `json:"expected_sum"`
	Xor         uint64 `json:"xor"`
	ExpectedXor uint64 `json:"expected_xor"`
	Steals      uint64 `json:"steals"`
	Aborts      uint64 `json:"aborts"`
	Attempts    uint64 `json:"attempts"`
	Unique      uint64 `json:"unique"`
	Duplicates  uint64 `json:"duplicates"`
	Thieves     int    `json:"thieves"`
	Correct     bool   `json:"correct"`
}

func RunDeque(operations uint64) (DequeReport, error) {
	if operations > MaxItems {
		return DequeReport{}, fmt.Errorf("operations: не более %d", MaxItems)
	}
	queue := NewWorkStealingDeque(16)
	report := DequeReport{
		Lifo:            true,
		InitialCapacity: queue.Capacity(),
	}
	for value := uint64(1); value <= operations; value++ {
		queue.Push(value)
	}
	for expected := operations; expected > 0; expected-- {
		value, ok := queue.Pop()
		if !ok || value != expected {
			report.Lifo = false
		}
		report.Popped++
	}
	_, empty := queue.Pop()
	report.EmptyPopNull = !empty
	report.Grew = queue.GrowthCount() != 0
	report.FinalCapacity = queue.Capacity()
	report.RetainedBuffers = queue.RetainedBuffers()
	return report, nil
}

type stealStats struct {
	sum            atomic.Uint64
	_padSum        [56]byte
	xorValue       atomic.Uint64
	_padXor        [56]byte
	completed      atomic.Uint64
	_padCompleted  [56]byte
	unique         atomic.Uint64
	_padUnique     [56]byte
	duplicates     atomic.Uint64
	_padDuplicates [56]byte
	pushed         atomic.Uint64
}

func RunSteal(thieves, items uint64) (StealReport, error) {
	if thieves > MaxThieves {
		return StealReport{}, fmt.Errorf("thieves: не более %d", MaxThieves)
	}
	if items > MaxItems {
		return StealReport{}, fmt.Errorf("items: не более %d", MaxItems)
	}
	queue := NewWorkStealingDeque(16)
	seen := make([]atomic.Uint32, int(items))
	stats := &stealStats{}
	done := atomic.Bool{}
	gate := NewStartGate()

	execute := func(id uint64) {
		if seen[id-1].CompareAndSwap(0, 1) {
			stats.unique.Add(1)
		} else {
			stats.duplicates.Add(1)
		}
		stats.sum.Add(id)
		xorAtomic(&stats.xorValue, id)
		stats.completed.Add(1)
	}

	var wait sync.WaitGroup
	wait.Add(int(thieves))
	for index := uint64(0); index < thieves; index++ {
		go func() {
			defer wait.Done()
			gate.ArriveAndWait()
			for !done.Load() {
				if stats.completed.Load() >= items {
					break
				}
				result := queue.Steal()
				if result.Status == StealSuccess {
					execute(result.Value)
				} else {
					runtime.Gosched()
				}
			}
		}()
	}
	gate.OpenWhen(int(thieves))

	for id := uint64(1); id <= items; id++ {
		queue.Push(id)
		stats.pushed.Add(1)
		if id&1 != 0 {
			if value, ok := queue.Pop(); ok {
				execute(value)
			}
		}
	}
	for {
		value, ok := queue.Pop()
		if !ok {
			break
		}
		execute(value)
	}
	done.Store(true)
	wait.Wait()

	expectedSum := items * (items + 1) / 2
	expectedXor := uint64(0)
	for id := uint64(1); id <= items; id++ {
		expectedXor ^= id
	}
	sum := stats.sum.Load()
	xorValue := stats.xorValue.Load()
	retrieved := stats.completed.Load()
	unique := stats.unique.Load()
	duplicates := stats.duplicates.Load()
	report := StealReport{
		Pushed:      stats.pushed.Load(),
		Retrieved:   retrieved,
		Sum:         sum,
		ExpectedSum: expectedSum,
		Xor:         xorValue,
		ExpectedXor: expectedXor,
		Steals:      queue.SuccessfulSteals(),
		Aborts:      queue.AbortedSteals(),
		Attempts:    queue.StealAttempts(),
		Unique:      unique,
		Duplicates:  duplicates,
		Thieves:     int(thieves),
	}
	report.Correct = report.Pushed == items && retrieved == items && unique == items &&
		duplicates == 0 && sum == expectedSum && xorValue == expectedXor && queue.Empty()
	return report, nil
}

func xorAtomic(value *atomic.Uint64, id uint64) {
	for {
		old := value.Load()
		if value.CompareAndSwap(old, old^id) {
			return
		}
	}
}
