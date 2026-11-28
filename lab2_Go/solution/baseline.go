package solution

import (
	"sync"
	"sync/atomic"
	"time"
)

func runMutexBaseline(threads int, perThread uint64) MutexResult {
	var mutex sync.Mutex
	var value, inside atomic.Uint64
	var maxInside atomic.Uint32

	start := time.Now()
	var wg sync.WaitGroup
	wg.Add(threads)
	for i := 0; i < threads; i++ {
		go func() {
			defer wg.Done()
			for j := uint64(0); j < perThread; j++ {
				mutex.Lock()
				raiseMax(&maxInside, uint32(inside.Add(1)))
				value.Add(1)
				inside.Add(^uint64(0))
				mutex.Unlock()
			}
		}()
	}
	wg.Wait()

	return MutexResult{
		Total:     value.Load(),
		Expected:  uint64(threads) * perThread,
		MaxInside: maxInside.Load(),
		Seconds:   time.Since(start).Seconds(),
	}
}

func runBenchBaseline(threads int, perThread uint64) BenchResult {
	var mutex sync.Mutex
	var sink atomic.Uint64

	start := time.Now()
	var wg sync.WaitGroup
	wg.Add(threads)
	for i := 0; i < threads; i++ {
		go func() {
			defer wg.Done()
			for j := uint64(0); j < perThread; j++ {
				mutex.Lock()
				sink.Add(1)
				mutex.Unlock()
			}
		}()
	}
	wg.Wait()

	seconds := time.Since(start).Seconds()
	ops := uint64(threads) * perThread
	perSec := 0.0
	if seconds > 0 {
		perSec = float64(ops) / seconds
	}
	return BenchResult{Ops: ops, Seconds: seconds, OpsPerSec: perSec}
}
