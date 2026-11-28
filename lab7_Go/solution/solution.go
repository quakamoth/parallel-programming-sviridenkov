package solution

import (
	"fmt"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

const (
	MinChunk  = 256
	CacheLine = 64
)

const (
	golden uint64 = 0x9E3779B97F4A7C15
	mix1   uint64 = 0xBF58476D1CE4E5B9
	mix2   uint64 = 0x94D049BB133111EB
)

type Schedule uint8

const (
	Static Schedule = iota
	Dynamic
	Guided
)

func (s Schedule) String() string {
	switch s {
	case Static:
		return "static"
	case Dynamic:
		return "dynamic"
	case Guided:
		return "guided"
	default:
		return "unknown"
	}
}

func ParseSchedule(name string) (Schedule, error) {
	switch name {
	case "static":
		return Static, nil
	case "dynamic":
		return Dynamic, nil
	case "guided":
		return Guided, nil
	default:
		return 0, fmt.Errorf("неизвестная стратегия: %s", name)
	}
}

type RunResult struct {
	Values   []uint64
	Items    []uint64
	Checksum uint64
	Seconds  float64
	MinItems uint64
	MaxItems uint64
}

type Measurement struct {
	Checksum uint64
	Seconds  float64
}

type workerStats struct {
	checksum uint64
	items    uint64
	_        [48]byte
}

type paddedCounter struct {
	value atomic.Uint64
	_     [56]byte
}

func maxInt() int {
	return int(^uint(0) >> 1)
}

func validateN(n int) error {
	if n < 0 || n > maxInt()/63 {
		return fmt.Errorf("n слишком велик")
	}
	return nil
}

func validateThreads(threads int) error {
	if threads <= 0 {
		return fmt.Errorf("число потоков должно быть больше нуля")
	}
	if threads > maxInt()/64 {
		return fmt.Errorf("threads слишком велик")
	}
	return nil
}

func roundsFor(i, n int, skew bool) uint64 {
	if skew {
		return 1 + uint64(63*i)/uint64(n)
	}
	return 16
}

func mix(state uint64, rounds uint64) uint64 {
	for range rounds {
		state += golden
		z := state
		z = (z ^ (z >> 30)) * mix1
		z = (z ^ (z >> 27)) * mix2
		state = z ^ (z >> 31)
	}
	return state
}

func processUniform(output []uint64, begin, end int, stats *workerStats) {
	var checksum uint64
	for i := begin; i < end; i++ {
		value := mix(uint64(i+1), 16)
		output[i] = value
		checksum += value
	}
	stats.checksum += checksum
	stats.items += uint64(end - begin)
}

func processSkew(output []uint64, begin, end, n int, stats *workerStats) {
	var checksum uint64
	for i := begin; i < end; i++ {
		value := mix(uint64(i+1), roundsFor(i, n, true))
		output[i] = value
		checksum += value
	}
	stats.checksum += checksum
	stats.items += uint64(end - begin)
}

func processRange(output []uint64, begin, end, n int, skew bool, stats *workerStats) {
	if skew {
		processSkew(output, begin, end, n, stats)
	} else {
		processUniform(output, begin, end, stats)
	}
}

func dynamicWorker(output []uint64, n, threads int, schedule Schedule, skew bool, cursor *paddedCounter, stats *workerStats) {
	if schedule == Guided {
		for {
			begin := cursor.value.Load()
			if begin >= uint64(n) {
				return
			}
			chunk := max(uint64(MinChunk), (uint64(n)-begin)/uint64(threads)/2)
			next := begin + min(uint64(n)-begin, chunk)
			if cursor.value.CompareAndSwap(begin, next) {
				processRange(output, int(begin), int(next), n, skew, stats)
			}
		}
	}
	for {
		chunk := uint64(MinChunk)
		begin := cursor.value.Add(chunk) - chunk
		if begin >= uint64(n) {
			return
		}
		end := min(uint64(n), begin+chunk)
		processRange(output, int(begin), int(end), n, skew, stats)
	}
}

func runWorkers(n, threads int, schedule Schedule, skew bool, output []uint64, stats []workerStats) {
	cursor := &paddedCounter{}
	worker := func(id int) {
		if schedule == Static {
			base := n / threads
			remainder := n % threads
			begin := id*base + min(id, remainder)
			end := begin + base
			if id < remainder {
				end++
			}
			processRange(output, begin, end, n, skew, &stats[id])
			return
		}
		dynamicWorker(output, n, threads, schedule, skew, cursor, &stats[id])
	}

	if threads == 1 {
		worker(0)
		return
	}
	var workers sync.WaitGroup
	workers.Add(threads - 1)
	for id := 1; id < threads; id++ {
		go func(id int) {
			defer workers.Done()
			worker(id)
		}(id)
	}
	worker(0)
	workers.Wait()
}

func ReferenceChecksum(n int, skew bool) (uint64, error) {
	if err := validateN(n); err != nil {
		return 0, err
	}
	var checksum uint64
	for i := 0; i < n; i++ {
		var rounds uint64
		if skew {
			rounds = roundsFor(i, n, true)
		} else {
			rounds = 16
		}
		checksum += mix(uint64(i+1), rounds)
	}
	return checksum, nil
}

func ParallelMap(n, threads int, schedule Schedule, skew bool) (RunResult, error) {
	if err := validateN(n); err != nil {
		return RunResult{}, err
	}
	if err := validateThreads(threads); err != nil {
		return RunResult{}, err
	}
	values := make([]uint64, n)
	items := make([]uint64, threads)
	stats := make([]workerStats, threads)
	if n == 0 {
		return RunResult{Values: values, Items: items}, nil
	}

	start := time.Now()
	if skew {
		runWorkers(n, threads, schedule, true, values, stats)
	} else {
		runWorkers(n, threads, schedule, false, values, stats)
	}
	seconds := time.Since(start).Seconds()

	var checksum, total uint64
	for id := range stats {
		items[id] = stats[id].items
		checksum += stats[id].checksum
		total += stats[id].items
	}
	if total != uint64(n) {
		return RunResult{}, fmt.Errorf("расписание потеряло или повторило элементы: total=%d n=%d items=%v", total, n, items)
	}
	var minItems, maxItems uint64
	for id, count := range items {
		if id == 0 || count < minItems {
			minItems = count
		}
		if count > maxItems {
			maxItems = count
		}
	}
	return RunResult{
		Values: values, Items: items, Checksum: checksum, Seconds: seconds,
		MinItems: minItems, MaxItems: maxItems,
	}, nil
}

func MeasureMedian(n, threads int, schedule Schedule, skew bool, repetitions int) (Measurement, error) {
	if repetitions <= 0 {
		return Measurement{}, fmt.Errorf("число повторов должно быть больше нуля")
	}
	warmup, err := ParallelMap(n, threads, schedule, skew)
	if err != nil {
		return Measurement{}, err
	}
	samples := make([]float64, repetitions)
	for i := range samples {
		run, err := ParallelMap(n, threads, schedule, skew)
		if err != nil {
			return Measurement{}, err
		}
		if run.Checksum != warmup.Checksum {
			return Measurement{}, fmt.Errorf("checksum изменился между прогонами")
		}
		samples[i] = run.Seconds
	}
	sort.Float64s(samples)
	return Measurement{Checksum: warmup.Checksum, Seconds: samples[repetitions/2]}, nil
}
