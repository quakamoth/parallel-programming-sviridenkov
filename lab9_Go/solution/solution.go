package solution

import (
	"fmt"
	"math/bits"
	"slices"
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

func nextXorShift64(state *uint64) uint64 {
	*state ^= *state << 13
	*state ^= *state >> 7
	*state ^= *state << 17
	return *state
}

func ParseAlgorithm(name string) (Algorithm, error) {
	switch Algorithm(name) {
	case AlgorithmMerge, AlgorithmSample, AlgorithmSequential:
		return Algorithm(name), nil
	default:
		return "", fmt.Errorf("неизвестный алгоритм: %s", name)
	}
}

func ParseDataset(name string) (Dataset, error) {
	switch Dataset(name) {
	case DatasetRandom, DatasetSorted, DatasetReversed, DatasetEqual, DatasetFewUnique:
		return Dataset(name), nil
	default:
		return "", fmt.Errorf("неизвестный набор: %s", name)
	}
}

func spawnDepth(threads int) int {
	if threads <= 1 {
		return 0
	}
	return bits.Len(uint(threads)) - 1
}

func parallelFor(count int, fn func(int)) {
	if count <= 1 {
		if count == 1 {
			fn(0)
		}
		return
	}
	var wg sync.WaitGroup
	wg.Add(count - 1)
	for i := 1; i < count; i++ {
		go func(idx int) {
			defer wg.Done()
			fn(idx)
		}(i)
	}
	fn(0)
	wg.Wait()
}

func mergeSortRange(data, buf []uint64, depth, maxDepth int) {
	if len(data) <= MergeSortThreshold || depth == maxDepth {
		slices.Sort(data)
		return
	}
	mid := len(data) / 2
	left, right := data[:mid], data[mid:]
	lbuf, rbuf := buf[:mid], buf[mid:]

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		mergeSortRange(left, lbuf, depth+1, maxDepth)
	}()
	mergeSortRange(right, rbuf, depth+1, maxDepth)
	wg.Wait()

	li, ri, out := 0, 0, 0
	for li < len(left) && ri < len(right) {
		if left[li] <= right[ri] {
			buf[out] = left[li]
			li++
		} else {
			buf[out] = right[ri]
			ri++
		}
		out++
	}
	out += copy(buf[out:], left[li:])
	copy(buf[out:], right[ri:])
	copy(data, buf)
}

func upperBound(s []uint64, target uint64) int {
	lo, hi := 0, len(s)
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		if s[mid] <= target {
			lo = mid + 1
		} else {
			hi = mid
		}
	}
	return lo
}

func samplePosition(index, length, count int) int {
	hi, lo := bits.Mul64(uint64(index), uint64(length))
	lo, carry := bits.Add64(lo, uint64(length/2), 0)
	q, _ := bits.Div64(hi+carry, lo, uint64(count))
	return int(q)
}

func sampleSort(data []uint64, threads int) error {
	if len(data) <= 1 || threads <= 1 {
		slices.Sort(data)
		return nil
	}
	count := min(threads, len(data))
	if count > int(^uint(0)>>1)/count {
		return fmt.Errorf("слишком много потоков для PSRS")
	}

	base, rem := len(data)/count, len(data)%count
	offsets := make([]int, count+1)
	for b := range count {
		length := base
		if b < rem {
			length++
		}
		offsets[b+1] = offsets[b] + length
	}

	parallelFor(count, func(b int) {
		slices.Sort(data[offsets[b]:offsets[b+1]])
	})

	samples := make([]uint64, 0, count*count)
	for b := range count {
		length := offsets[b+1] - offsets[b]
		for i := range count {
			samples = append(samples, data[offsets[b]+samplePosition(i, length, count)])
		}
	}
	slices.Sort(samples)

	splitters := make([]uint64, count-1)
	for i := range splitters {
		splitters[i] = samples[(i+1)*count-1]
	}

	bounds := make([][]int, count)
	for b := range bounds {
		bounds[b] = make([]int, count+1)
	}
	parallelFor(count, func(b int) {
		row := bounds[b]
		row[0], row[count] = offsets[b], offsets[b+1]
		for k := 1; k < count; k++ {
			lo := row[k-1]
			row[k] = lo + upperBound(data[lo:offsets[b+1]], splitters[k-1])
		}
	})

	bucketOffsets := make([]int, count+1)
	for k := range count {
		length := 0
		for b := range count {
			length += bounds[b][k+1] - bounds[b][k]
		}
		bucketOffsets[k+1] = bucketOffsets[k] + length
	}

	out := make([]uint64, len(data))
	parallelFor(count, func(k int) {
		dst := out[bucketOffsets[k]:bucketOffsets[k+1]]
		pos := 0
		for b := range count {
			pos += copy(dst[pos:], data[bounds[b][k]:bounds[b][k+1]])
		}
		slices.Sort(dst)
	})
	copy(data, out)
	return nil
}

func GenerateDataset(n int, dataset Dataset, seed uint64) []uint64 {
	if seed == 0 {
		seed = 0x9E3779B97F4A7C15
	}
	data := make([]uint64, n)
	state := seed
	for i := range data {
		switch dataset {
		case DatasetRandom:
			data[i] = nextXorShift64(&state)
		case DatasetSorted:
			data[i] = uint64(i)
		case DatasetReversed:
			data[i] = uint64(n - i)
		case DatasetEqual:
			data[i] = 42
		case DatasetFewUnique:
			data[i] = nextXorShift64(&state) % 8
		default:
			panic("неизвестный набор данных")
		}
	}
	return data
}

func SortInPlace(data []uint64, algorithm Algorithm, threads int) error {
	if threads <= 0 {
		return fmt.Errorf("число потоков должно быть больше нуля")
	}
	switch algorithm {
	case AlgorithmMerge:
		if threads == 1 || len(data) <= MergeSortThreshold {
			slices.Sort(data)
		} else {
			mergeSortRange(data, make([]uint64, len(data)), 0, spawnDepth(threads))
		}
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
	var r Checksums
	for _, v := range data {
		r.Sum += v
		r.Xor ^= v
	}
	return r
}

func IsSorted(data []uint64) bool { return slices.IsSorted(data) }

func SortAndCheck(data []uint64, algorithm Algorithm, threads int) (SortReport, error) {
	exp := ComputeChecksums(data)
	if err := SortInPlace(data, algorithm, threads); err != nil {
		return SortReport{}, err
	}
	act := ComputeChecksums(data)
	return SortReport{IsSorted(data), act == exp, act, exp}, nil
}

func Benchmark(n, threads int, algorithm Algorithm, seed uint64, repeats int) (BenchmarkResult, error) {
	if n < 0 || threads <= 0 || repeats <= 0 {
		return BenchmarkResult{}, fmt.Errorf("некорректные параметры бенчмарка")
	}
	orig := GenerateDataset(n, DatasetRandom, seed)
	exp := ComputeChecksums(orig)

	warm, err := SortAndCheck(slices.Clone(orig), algorithm, threads)
	if err != nil || !warm.Sorted || !warm.ChecksumOK {
		return BenchmarkResult{}, fmt.Errorf("прогрев бенчмарка завершился с ошибкой: %v", err)
	}

	times := make([]float64, repeats)
	for i := range times {
		data := slices.Clone(orig)
		t0 := time.Now()
		if err := SortInPlace(data, algorithm, threads); err != nil {
			return BenchmarkResult{}, err
		}
		times[i] = time.Since(t0).Seconds()
		if !IsSorted(data) || ComputeChecksums(data) != exp {
			return BenchmarkResult{}, fmt.Errorf("проверка результата бенчмарка не прошла")
		}
	}
	slices.Sort(times)
	sec := times[repeats/2]
	if repeats%2 == 0 {
		sec = (times[repeats/2-1] + times[repeats/2]) / 2
	}
	tps := 0.0
	if sec > 0 {
		tps = float64(n) / sec
	}
	return BenchmarkResult{n, sec, tps, true, true}, nil
}
