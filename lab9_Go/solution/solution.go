package solution

import (
	"fmt"
	"math/bits"
	"slices"
	"sort"
	"sync"
	"time"
)

const MergeSortThreshold = 4096

type Algorithm string

const (
	AlgorithmMerge      Algorithm = "merge"
	AlgorithmSample     Algorithm = "sample"
	AlgorithmSequential Algorithm = "sequential"
)

type Dataset string

const (
	DatasetRandom    Dataset = "random"
	DatasetSorted    Dataset = "sorted"
	DatasetReversed  Dataset = "reversed"
	DatasetEqual     Dataset = "equal"
	DatasetFewUnique Dataset = "few-unique"
)

type Checksums struct {
	Sum uint64
	Xor uint64
}

type SortReport struct {
	Sorted     bool
	ChecksumOK bool
	Actual     Checksums
	Expected   Checksums
}

type BenchmarkResult struct {
	Elements       int
	Seconds        float64
	ElementsPerSec float64
	Sorted         bool
	ChecksumOK     bool
}

type xorshift64 struct {
	state uint64
}

func newXorShift64(seed uint64) xorshift64 {
	if seed == 0 {
		seed = 0x9E3779B97F4A7C15
	}
	return xorshift64{state: seed}
}

func (random *xorshift64) next() uint64 {
	random.state ^= random.state << 13
	random.state ^= random.state >> 7
	random.state ^= random.state << 17
	return random.state
}

func ParseAlgorithm(name string) (Algorithm, error) {
	switch Algorithm(name) {
	case AlgorithmMerge:
		return AlgorithmMerge, nil
	case AlgorithmSample:
		return AlgorithmSample, nil
	case AlgorithmSequential:
		return AlgorithmSequential, nil
	default:
		return "", fmt.Errorf("неизвестный алгоритм: %s", name)
	}
}

func ParseDataset(name string) (Dataset, error) {
	switch Dataset(name) {
	case DatasetRandom:
		return DatasetRandom, nil
	case DatasetSorted:
		return DatasetSorted, nil
	case DatasetReversed:
		return DatasetReversed, nil
	case DatasetEqual:
		return DatasetEqual, nil
	case DatasetFewUnique:
		return DatasetFewUnique, nil
	default:
		return "", fmt.Errorf("неизвестный набор: %s", name)
	}
}

func spawnDepth(threads int) int {
	if threads <= 1 {
		return 0
	}
	depth := 0
	for leaves := 1; leaves <= threads/2; leaves *= 2 {
		depth++
	}
	return depth
}

func parallelFor(count int, function func(int)) {
	if count == 0 {
		return
	}
	if count == 1 {
		function(0)
		return
	}

	var workers sync.WaitGroup
	workers.Add(count - 1)
	for index := 1; index < count; index++ {
		go func(index int) {
			defer workers.Done()
			function(index)
		}(index)
	}
	function(0)
	workers.Wait()
}

func parallelRangesMut[T any](data []T, offsets []int, function func(int, []T)) {
	first, rest := data[:offsets[1]], data[offsets[1]:]
	var workers sync.WaitGroup
	workers.Add(len(offsets) - 2)
	for index := 1; index < len(offsets)-1; index++ {
		length := offsets[index+1] - offsets[index]
		current, tail := rest[:length], rest[length:]
		rest = tail
		go func(index int, current []T) {
			defer workers.Done()
			function(index, current)
		}(index, current)
	}
	function(0, first)
	workers.Wait()
}

func mergeSortRange(data, buffer []uint64, depth, maxDepth int) {
	if len(data) <= MergeSortThreshold || depth == maxDepth {
		slices.Sort(data)
		return
	}

	middle := len(data) / 2
	left, right := data[:middle], data[middle:]
	leftBuffer, rightBuffer := buffer[:middle], buffer[middle:]

	var worker sync.WaitGroup
	worker.Add(1)
	go func() {
		defer worker.Done()
		mergeSortRange(left, leftBuffer, depth+1, maxDepth)
	}()
	mergeSortRange(right, rightBuffer, depth+1, maxDepth)
	worker.Wait()

	leftIndex, rightIndex, output := 0, 0, 0
	for leftIndex < len(left) && rightIndex < len(right) {
		if left[leftIndex] <= right[rightIndex] {
			buffer[output] = left[leftIndex]
			leftIndex++
		} else {
			buffer[output] = right[rightIndex]
			rightIndex++
		}
		output++
	}
	copy(buffer[output:], left[leftIndex:])
	output += len(left) - leftIndex
	copy(buffer[output:], right[rightIndex:])
	copy(data, buffer)
}

func mergeSort(data []uint64, threads int) {
	if threads <= 1 || len(data) <= MergeSortThreshold {
		slices.Sort(data)
		return
	}

	buffer := make([]uint64, len(data))
	mergeSortRange(data, buffer, 0, spawnDepth(threads))
}

func samplePosition(index, length, count int) int {
	high, low := bits.Mul64(uint64(index), uint64(length))
	low, carry := bits.Add64(low, uint64(length/2), 0)
	high += carry
	position, _ := bits.Div64(high, low, uint64(count))
	return int(position)
}

func sampleSort(data []uint64, threads int) error {
	if len(data) <= 1 || threads <= 1 {
		slices.Sort(data)
		return nil
	}

	count := min(threads, len(data))
	if count > int(^uint(0)>>1)/count {
		return fmt.Errorf("слишком большое число потоков для выборки PSRS")
	}
	base, remainder := len(data)/count, len(data)%count
	blockOffsets := make([]int, count+1)
	for block := 0; block < count; block++ {
		length := base
		if block < remainder {
			length++
		}
		blockOffsets[block+1] = blockOffsets[block] + length
	}

	parallelRangesMut(data, blockOffsets, func(_ int, block []uint64) {
		slices.Sort(block)
	})

	sampleCount := count * count
	samples := make([]uint64, 0, sampleCount)
	for block := 0; block < count; block++ {
		length := blockOffsets[block+1] - blockOffsets[block]
		for index := 0; index < count; index++ {
			position := samplePosition(index, length, count)
			samples = append(samples, data[blockOffsets[block]+position])
		}
	}
	slices.Sort(samples)

	splitters := make([]uint64, count-1)
	for index := range splitters {
		step := index + 1
		splitters[index] = samples[step*count-1]
	}

	boundaries := make([][]int, count)
	for block := range boundaries {
		boundaries[block] = make([]int, count+1)
	}
	parallelFor(count, func(block int) {
		row := boundaries[block]
		row[0] = blockOffsets[block]
		row[count] = blockOffsets[block+1]
		for bucket := 1; bucket < count; bucket++ {
			first := row[bucket-1]
			last := blockOffsets[block+1]
			relative := sort.Search(last-first, func(index int) bool {
				return data[first+index] > splitters[bucket-1]
			})
			row[bucket] = first + relative
		}
	})

	bucketOffsets := make([]int, count+1)
	for bucket := 0; bucket < count; bucket++ {
		length := 0
		for block := 0; block < count; block++ {
			length += boundaries[block][bucket+1] - boundaries[block][bucket]
		}
		bucketOffsets[bucket+1] = bucketOffsets[bucket] + length
	}
	if bucketOffsets[count] != len(data) {
		return fmt.Errorf("PSRS потерял элементы при разбиении")
	}

	output := make([]uint64, len(data))
	parallelRangesMut(output, bucketOffsets, func(bucket int, bucketData []uint64) {
		destination := 0
		for block := 0; block < count; block++ {
			first := boundaries[block][bucket]
			last := boundaries[block][bucket+1]
			length := last - first
			copy(bucketData[destination:destination+length], data[first:last])
			destination += length
		}
		slices.Sort(bucketData)
	})

	copy(data, output)
	return nil
}

func GenerateDataset(n int, dataset Dataset, seed uint64) []uint64 {
	data := make([]uint64, n)
	random := newXorShift64(seed)
	for index := range data {
		switch dataset {
		case DatasetRandom:
			data[index] = random.next()
		case DatasetSorted:
			data[index] = uint64(index)
		case DatasetReversed:
			data[index] = uint64(n - index)
		case DatasetEqual:
			data[index] = 42
		case DatasetFewUnique:
			data[index] = random.next() % 8
		default:
			panic("неизвестный набор данных")
		}
	}
	return data
}

func SortInPlace(data []uint64, algorithm Algorithm, threads int) error {
	if threads <= 0 {
		return fmt.Errorf("число потоков должно быть положительным")
	}

	switch algorithm {
	case AlgorithmMerge:
		mergeSort(data, threads)
	case AlgorithmSample:
		return sampleSort(data, threads)
	case AlgorithmSequential:
		slices.Sort(data)
	default:
		return fmt.Errorf("неизвестный алгоритм: %s", algorithm)
	}
	return nil
}

func ComputeChecksums(data []uint64) Checksums {
	var result Checksums
	for _, value := range data {
		result.Sum += value
		result.Xor ^= value
	}
	return result
}

func IsSorted(data []uint64) bool {
	return slices.IsSorted(data)
}

func SortAndCheck(data []uint64, algorithm Algorithm, threads int) (SortReport, error) {
	expected := ComputeChecksums(data)
	if err := SortInPlace(data, algorithm, threads); err != nil {
		return SortReport{}, err
	}
	actual := ComputeChecksums(data)
	return SortReport{
		Sorted:     IsSorted(data),
		ChecksumOK: actual == expected,
		Actual:     actual,
		Expected:   expected,
	}, nil
}

func Benchmark(n, threads int, algorithm Algorithm, seed uint64, repeats int) (BenchmarkResult, error) {
	if n < 0 {
		return BenchmarkResult{}, fmt.Errorf("размер массива не может быть отрицательным")
	}
	if threads <= 0 {
		return BenchmarkResult{}, fmt.Errorf("число потоков должно быть положительным")
	}
	if repeats <= 0 {
		return BenchmarkResult{}, fmt.Errorf("число повторов должно быть положительным")
	}

	original := GenerateDataset(n, DatasetRandom, seed)
	expected := ComputeChecksums(original)
	warmup := slices.Clone(original)
	warmed, err := SortAndCheck(warmup, algorithm, threads)
	if err != nil {
		return BenchmarkResult{}, err
	}
	if !warmed.Sorted || !warmed.ChecksumOK {
		return BenchmarkResult{}, fmt.Errorf("прогрев benchmark дал неверный результат")
	}

	measurements := make([]float64, repeats)
	for repeat := range measurements {
		data := slices.Clone(original)
		start := time.Now()
		err := SortInPlace(data, algorithm, threads)
		seconds := time.Since(start).Seconds()
		if err != nil {
			return BenchmarkResult{}, err
		}
		measurements[repeat] = seconds
		if !IsSorted(data) || ComputeChecksums(data) != expected {
			return BenchmarkResult{}, fmt.Errorf("benchmark дал неверный результат")
		}
	}

	sort.Float64s(measurements)
	var seconds float64
	if repeats%2 == 1 {
		seconds = measurements[repeats/2]
	} else {
		seconds = (measurements[repeats/2-1] + measurements[repeats/2]) / 2
	}
	result := BenchmarkResult{
		Elements:   n,
		Seconds:    seconds,
		Sorted:     true,
		ChecksumOK: true,
	}
	if seconds > 0 {
		result.ElementsPerSec = float64(n) / seconds
	}
	return result, nil
}
