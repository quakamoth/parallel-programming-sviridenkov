package solution

import (
	"sync"
	"time"
)

func BaselineBuiltinPipeline(items uint64, stages, cap int) (uint64, uint64, float64) {
	t0 := time.Now()
	channels := make([]chan uint64, stages+1)
	for i := range channels {
		channels[i] = make(chan uint64, cap)
	}

	var wg sync.WaitGroup
	wg.Add(1 + stages)

	go func() {
		defer wg.Done()
		for v := uint64(1); v <= items; v++ {
			channels[0] <- v
		}
		close(channels[0])
	}()

	for s := range stages {
		stage := s
		inCh, outCh := channels[s], channels[s+1]
		go func() {
			defer wg.Done()
			for v := range inCh {
				outCh <- StageTransform(v, stage)
			}
			close(outCh)
		}()
	}

	var checksum, received uint64
	for v := range channels[stages] {
		checksum += v
		received++
	}
	wg.Wait()
	return checksum, received, time.Since(t0).Seconds()
}
