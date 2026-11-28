package solution

import (
	"fmt"
	"runtime"
	"sort"
	"sync"
	"time"
	"unsafe"
)

const cacheLineSize = 64
const measuredRuns = 7

type u64Slot struct {
	value uint64
	_     [56]byte
}

type doubleSlot struct {
	sum          float64
	compensation float64
	_            [48]byte
}

var _ [unsafe.Sizeof(u64Slot{}) - cacheLineSize]byte
var _ [cacheLineSize - unsafe.Sizeof(u64Slot{})]byte
var _ [unsafe.Sizeof(doubleSlot{}) - cacheLineSize]byte
var _ [cacheLineSize - unsafe.Sizeof(doubleSlot{})]byte

func alignedSlots[T any](count int) []T {
	if count == 0 {
		return nil
	}
	size := unsafe.Sizeof(*new(T))
	if size != cacheLineSize {
		panic("solution: slot size must equal one cache line")
	}
	raw := make([]byte, (count+1)*cacheLineSize)
	address := uintptr(unsafe.Pointer(&raw[0]))
	shift := int((cacheLineSize - address%cacheLineSize) % cacheLineSize)
	ptr := (*T)(unsafe.Add(unsafe.Pointer(&raw[0]), shift))
	return unsafe.Slice(ptr, count)
}

type ScanMode int

const (
	Inclusive ScanMode = iota
	Exclusive
)

func (mode ScanMode) String() string {
	if mode == Exclusive {
		return "exclusive"
	}
	return "inclusive"
}

type ScanResult struct {
	Values     []uint64
	Checksum   uint64
	Expected   uint64
	Mismatches int
}

type BenchmarkResult struct {
	Seconds        float64
	ElementsPerSec float64
}

func requirePositiveThreads(threads int) error {
	if threads <= 0 {
		return fmt.Errorf("threads must be positive")
	}
	return nil
}

func workerCount(n, threads int) (int, error) {
	if err := requirePositiveThreads(threads); err != nil {
		return 0, err
	}
	if n == 0 {
		return 0, nil
	}
	return min(n, threads), nil
}

func blockRange(n, workers, index int) (int, int) {
	base := n / workers
	remainder := n % workers
	begin := index*base + min(index, remainder)
	end := begin + base
	if index < remainder {
		end++
	}
	return begin, end
}

func kahanAdd(sum, compensation, value float64) (float64, float64) {
	adjusted := value - compensation
	next := sum + adjusted
	return next, (next - sum) - adjusted
}

func MakeIntegerData(n int) []uint64 {
	data := make([]uint64, n)
	for i := range data {
		data[i] = uint64(i%1000) + 1
	}
	return data
}

func MakeFloatData(n int) []float64 {
	data := make([]float64, n)
	for i := range data {
		data[i] = 1.0
	}
	if n != 0 {
		data[0] = 1e16
	}
	return data
}

func SequentialReduce(data []uint64) uint64 {
	var sum uint64
	for _, value := range data {
		sum += value
	}
	return sum
}

func SequentialReduceFloat(data []float64) float64 {
	var sum float64
	for _, value := range data {
		sum += value
	}
	return sum
}

func integerBlockSums(data []uint64, threads int) ([]u64Slot, error) {
	workers, err := workerCount(len(data), threads)
	if err != nil {
		return nil, err
	}
	if workers == 0 {
		return nil, nil
	}
	partials := alignedSlots[u64Slot](workers)
	if workers == 1 {
		partials[0].value = SequentialReduce(data)
		return partials, nil
	}

	var wait sync.WaitGroup
	wait.Add(workers - 1)
	for index := 1; index < workers; index++ {
		go func(index int) {
			defer wait.Done()
			begin, end := blockRange(len(data), workers, index)
			var localSum uint64
			for _, value := range data[begin:end] {
				localSum += value
			}
			partials[index].value = localSum
		}(index)
	}
	begin0, end0 := blockRange(len(data), workers, 0)
	var localSum0 uint64
	for _, value := range data[begin0:end0] {
		localSum0 += value
	}
	partials[0].value = localSum0
	wait.Wait()
	return partials, nil
}

func floatBlockSums(data []float64, threads int, kahan bool) ([]doubleSlot, error) {
	workers, err := workerCount(len(data), threads)
	if err != nil {
		return nil, err
	}
	if workers == 0 {
		return nil, nil
	}
	partials := alignedSlots[doubleSlot](workers)
	if workers == 1 {
		if kahan {
			var sum, compensation float64
			for _, value := range data {
				sum, compensation = kahanAdd(sum, compensation, value)
			}
			partials[0].sum = sum
			partials[0].compensation = compensation
		} else {
			partials[0].sum = SequentialReduceFloat(data)
		}
		return partials, nil
	}

	var wait sync.WaitGroup
	wait.Add(workers - 1)
	for index := 1; index < workers; index++ {
		go func(index int) {
			defer wait.Done()
			begin, end := blockRange(len(data), workers, index)
			if kahan {
				var localSum, localCompensation float64
				for _, value := range data[begin:end] {
					localSum, localCompensation = kahanAdd(localSum, localCompensation, value)
				}
				partials[index].sum = localSum
				partials[index].compensation = localCompensation
			} else {
				var localSum float64
				for _, value := range data[begin:end] {
					localSum += value
				}
				partials[index].sum = localSum
			}
		}(index)
	}
	begin0, end0 := blockRange(len(data), workers, 0)
	if kahan {
		var localSum, localCompensation float64
		for _, value := range data[begin0:end0] {
			localSum, localCompensation = kahanAdd(localSum, localCompensation, value)
		}
		partials[0].sum = localSum
		partials[0].compensation = localCompensation
	} else {
		var localSum float64
		for _, value := range data[begin0:end0] {
			localSum += value
		}
		partials[0].sum = localSum
	}
	wait.Wait()
	return partials, nil
}

func ReduceParallel(data []uint64, threads int) (uint64, error) {
	partials, err := integerBlockSums(data, threads)
	if err != nil {
		return 0, err
	}
	var total uint64
	for i := range partials {
		total += partials[i].value
	}
	return total, nil
}

func ReduceParallelFloat(data []float64, threads int, kahan bool) (float64, error) {
	partials, err := floatBlockSums(data, threads, kahan)
	if err != nil {
		return 0, err
	}
	if !kahan {
		var total float64
		for i := range partials {
			total += partials[i].sum
		}
		return total, nil
	}

	var total, totalCompensation float64
	for i := range partials {
		total, totalCompensation = kahanAdd(total, totalCompensation, partials[i].sum)
		total, totalCompensation = kahanAdd(total, totalCompensation, -partials[i].compensation)
	}
	return total, nil
}

func ExactFloatSum(n int) float64 {
	if n == 0 {
		return 0
	}
	return 1e16 + float64(n-1)
}

func ScanParallel(input, output []uint64, threads int, mode ScanMode) error {
	if err := requirePositiveThreads(threads); err != nil {
		return err
	}
	if len(input) != len(output) {
		return fmt.Errorf("input and output sizes must match")
	}
	workers, err := workerCount(len(input), threads)
	if err != nil {
		return err
	}
	if workers == 0 {
		return nil
	}

	partials, err := integerBlockSums(input, threads)
	if err != nil {
		return err
	}

	var offset uint64
	for i := range partials {
		blockSum := partials[i].value
		partials[i].value = offset
		offset += blockSum
	}

	if workers == 1 {
		local := partials[0].value
		if mode == Inclusive {
			for i, value := range input {
				local += value
				output[i] = local
			}
		} else {
			for i, value := range input {
				output[i] = local
				local += value
			}
		}
		return nil
	}

	var wait sync.WaitGroup
	wait.Add(workers - 1)
	for index := 1; index < workers; index++ {
		go func(index int) {
			defer wait.Done()
			begin, end := blockRange(len(input), workers, index)
			local := partials[index].value
			if mode == Inclusive {
				for i, value := range input[begin:end] {
					local += value
					output[begin+i] = local
				}
			} else {
				for i, value := range input[begin:end] {
					output[begin+i] = local
					local += value
				}
			}
		}(index)
	}
	begin0, end0 := blockRange(len(input), workers, 0)
	local0 := partials[0].value
	if mode == Inclusive {
		for i, value := range input[begin0:end0] {
			local0 += value
			output[begin0+i] = local0
		}
	} else {
		for i, value := range input[begin0:end0] {
			output[begin0+i] = local0
			local0 += value
		}
	}
	wait.Wait()
	return nil
}

func ScanChecked(input []uint64, threads int, mode ScanMode) (ScanResult, error) {
	result := ScanResult{Values: make([]uint64, len(input))}
	if err := ScanParallel(input, result.Values, threads, mode); err != nil {
		return ScanResult{}, err
	}
	var running uint64
	for i, value := range input {
		var expected uint64
		if mode == Inclusive {
			running += value
			expected = running
		} else {
			expected = running
			running += value
		}
		result.Checksum += result.Values[i]
		result.Expected += expected
		if result.Values[i] != expected {
			result.Mismatches++
		}
	}
	return result, nil
}

func medianSeconds(samples []float64) float64 {
	sort.Float64s(samples)
	return samples[len(samples)/2]
}

func finishBenchmark(n int, seconds float64) BenchmarkResult {
	result := BenchmarkResult{Seconds: seconds}
	if seconds > 0 {
		result.ElementsPerSec = float64(n) / seconds
	}
	return result
}

func BenchmarkReduce(data []uint64, threads int) (BenchmarkResult, error) {
	if err := requirePositiveThreads(threads); err != nil {
		return BenchmarkResult{}, err
	}
	sink, err := ReduceParallel(data, threads)
	if err != nil {
		return BenchmarkResult{}, err
	}
	samples := make([]float64, measuredRuns)
	for run := range samples {
		start := time.Now()
		value, err := ReduceParallel(data, threads)
		if err != nil {
			return BenchmarkResult{}, err
		}
		sink ^= value
		samples[run] = time.Since(start).Seconds()
	}
	runtime.KeepAlive(sink)
	return finishBenchmark(len(data), medianSeconds(samples)), nil
}

func BenchmarkScan(data []uint64, threads int) (BenchmarkResult, error) {
	if err := requirePositiveThreads(threads); err != nil {
		return BenchmarkResult{}, err
	}
	output := make([]uint64, len(data))
	if err := ScanParallel(data, output, threads, Inclusive); err != nil {
		return BenchmarkResult{}, err
	}
	runtime.KeepAlive(output)
	samples := make([]float64, measuredRuns)
	var sink uint64
	for run := range samples {
		start := time.Now()
		if err := ScanParallel(data, output, threads, Inclusive); err != nil {
			return BenchmarkResult{}, err
		}
		if len(output) != 0 {
			sink ^= output[len(output)/2]
		}
		samples[run] = time.Since(start).Seconds()
	}
	runtime.KeepAlive(sink)
	runtime.KeepAlive(output)
	return finishBenchmark(len(data), medianSeconds(samples)), nil
}
