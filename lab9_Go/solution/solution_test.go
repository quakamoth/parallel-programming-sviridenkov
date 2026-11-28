package solution

import (
	"slices"
	"strconv"
	"testing"
)

var (
	threadCounts = [...]int{1, 2, 3, 8, 17}
	seeds        = [...]uint64{0, 1, 0x0123456789ABCDEF}
	sizes        = [...]int{0, 1, 2, 3, 17, 1000}
	datasets     = [...]Dataset{
		DatasetRandom,
		DatasetSorted,
		DatasetReversed,
		DatasetEqual,
		DatasetFewUnique,
	}
	parallelAlgorithms = [...]Algorithm{AlgorithmMerge, AlgorithmSample}
	allAlgorithms      = [...]Algorithm{AlgorithmMerge, AlgorithmSample, AlgorithmSequential}
)

func referenceRandom(n int, seed uint64) []uint64 {
	if seed == 0 {
		seed = 0x9E3779B97F4A7C15
	}
	data := make([]uint64, n)
	state := seed
	for index := range data {
		state ^= state << 13
		state ^= state >> 7
		state ^= state << 17
		data[index] = state
	}
	return data
}

func verifySort(t *testing.T, input []uint64, algorithm Algorithm, threads int, context string) {
	t.Helper()
	reference := slices.Clone(input)
	slices.Sort(reference)
	expected := ComputeChecksums(input)

	actual := slices.Clone(input)
	report, err := SortAndCheck(actual, algorithm, threads)
	if err != nil {
		t.Fatalf("%s: %v", context, err)
	}
	if !report.Sorted || !report.ChecksumOK {
		t.Fatalf("%s: sorted=%t checksum_ok=%t", context, report.Sorted, report.ChecksumOK)
	}
	if report.Expected != expected || report.Actual != expected {
		t.Fatalf("%s: ожидалось %+v, report expected=%+v actual=%+v", context, expected, report.Expected, report.Actual)
	}
	if !slices.Equal(actual, reference) {
		t.Fatalf("%s: массив отличается от эталона", context)
	}

	baseline := slices.Clone(input)
	if err := SortInPlace(baseline, AlgorithmSequential, threads); err != nil {
		t.Fatalf("%s: sequential: %v", context, err)
	}
	if !slices.Equal(baseline, reference) || ComputeChecksums(baseline) != expected {
		t.Fatalf("%s: sequential или его контрольные суммы неверны", context)
	}
}

func TestXorShiftAndAllDatasetsAreExact(t *testing.T) {
	known := []uint64{
		0xDC1B77AE0BF34DAD,
		0x64F0EEB9026E6076,
		0x7B07CE91E5906136,
		0x305F050C368DCC74,
		0x2CEB16E0A1C54AEC,
		0x97101DCE4E7BFB79,
		0x9AD2E144D6E8F2CF,
		0xD9AA792E1AF470EA,
	}
	if got := GenerateDataset(len(known), DatasetRandom, 0); !slices.Equal(got, known) {
		t.Fatalf("xorshift seed=0: got %v, want %v", got, known)
	}
	if got, want := GenerateDataset(1000, DatasetRandom, 777), referenceRandom(1000, 777); !slices.Equal(got, want) {
		t.Fatal("xorshift seed=777 отличается от независимой реализации")
	}
	if slices.Equal(GenerateDataset(100, DatasetRandom, 0), GenerateDataset(100, DatasetRandom, 1)) {
		t.Fatal("seed=0 и seed=1 дали одинаковый random")
	}
	if got, want := GenerateDataset(8, DatasetFewUnique, 0), []uint64{5, 6, 6, 4, 4, 1, 7, 2}; !slices.Equal(got, want) {
		t.Fatalf("few-unique: got %v, want %v", got, want)
	}

	sorted := make([]uint64, 17)
	reversed := make([]uint64, 17)
	for index := range sorted {
		sorted[index] = uint64(index)
		reversed[index] = uint64(17 - index)
	}
	if got := GenerateDataset(17, DatasetSorted, 123); !slices.Equal(got, sorted) {
		t.Fatal("sorted неверен")
	}
	if got := GenerateDataset(17, DatasetReversed, 123); !slices.Equal(got, reversed) {
		t.Fatal("reversed неверен")
	}
	equal := make([]uint64, 17)
	for index := range equal {
		equal[index] = 42
	}
	if got := GenerateDataset(17, DatasetEqual, 123); !slices.Equal(got, equal) {
		t.Fatal("equal неверен")
	}
	if got := GenerateDataset(0, DatasetRandom, 0); len(got) != 0 {
		t.Fatal("пустой набор не пуст")
	}
}

func TestAlgorithmsThreadCountsAndSeeds(t *testing.T) {
	for _, algorithm := range parallelAlgorithms {
		for _, threads := range threadCounts {
			for _, seed := range seeds {
				input := GenerateDataset(65537, DatasetRandom, seed)
				verifySort(t, input, algorithm, threads, algorithmName(algorithm, threads, seed))
			}
		}
	}
}

func algorithmName(algorithm Algorithm, threads int, seed uint64) string {
	return string(algorithm) + " threads=" + strconv.Itoa(threads) + " seed=" + strconv.FormatUint(seed, 10)
}

func TestEdgeSizesAtEightThreads(t *testing.T) {
	for _, algorithm := range allAlgorithms {
		for _, n := range sizes {
			verifySort(t, GenerateDataset(n, DatasetRandom, 0), algorithm, 8,
				string(algorithm)+" n="+strconv.Itoa(n))
		}
	}
}

func TestAllSpecialDatasetsAndThreadCounts(t *testing.T) {
	for _, dataset := range datasets {
		for _, algorithm := range parallelAlgorithms {
			for _, threads := range threadCounts {
				verifySort(t, GenerateDataset(65537, dataset, 777), algorithm, threads,
					string(algorithm)+" "+string(dataset)+" threads="+strconv.Itoa(threads))
			}
		}
	}
}

func TestSmallSpecialInputsAndSingleNonemptyPSRSBucket(t *testing.T) {
	for _, dataset := range datasets {
		for _, algorithm := range parallelAlgorithms {
			for _, n := range sizes {
				verifySort(t, GenerateDataset(n, dataset, 777), algorithm, 17,
					string(algorithm)+" "+string(dataset)+" n="+strconv.Itoa(n))
			}
		}
	}
	equal := make([]uint64, 4099)
	for index := range equal {
		equal[index] = 42
	}
	verifySort(t, equal, AlgorithmSample, 8, "equal PSRS one bucket")
}

func TestWrappingSumAndXorArePreserved(t *testing.T) {
	input := []uint64{0, ^uint64(0), ^uint64(0), 1, 1 << 63, (1 << 63) - 1, 42, 42, 0}
	expected := Checksums{Sum: 82, Xor: ^uint64(0) - 1}
	if got := ComputeChecksums(input); got != expected {
		t.Fatalf("checksums: got %+v, want %+v", got, expected)
	}
	for _, algorithm := range parallelAlgorithms {
		verifySort(t, input, algorithm, 3, string(algorithm)+" uint64 overflow")
	}
}

func TestRepeatedParallelStress(t *testing.T) {
	for round := 0; round < 12; round++ {
		for _, algorithm := range parallelAlgorithms {
			input := GenerateDataset(8193+round*257, DatasetRandom, uint64(round*7919))
			verifySort(t, input, algorithm, 8,
				string(algorithm)+" stress round="+strconv.Itoa(round))
		}
	}
}

func TestMergeThresholdAndSpawnDepthAreBounded(t *testing.T) {
	if MergeSortThreshold < 2048 || MergeSortThreshold > 16384 {
		t.Fatalf("порог %d вне ожидаемого диапазона", MergeSortThreshold)
	}
	for _, test := range []struct {
		threads int
		depth   int
	}{{1, 0}, {2, 1}, {3, 1}, {8, 3}, {17, 4}} {
		if got := spawnDepth(test.threads); got != test.depth {
			t.Fatalf("spawnDepth(%d)=%d, want %d", test.threads, got, test.depth)
		}
	}
	for _, n := range []int{MergeSortThreshold, MergeSortThreshold + 1} {
		verifySort(t, GenerateDataset(n, DatasetRandom, 777), AlgorithmMerge, 17,
			"merge threshold n="+strconv.Itoa(n))
	}
	if got, want := samplePosition(2, 5, 3), 4; got != want {
		t.Fatalf("samplePosition=%d, want %d", got, want)
	}
}

func TestZeroThreadsInvalidNamesAndPredicates(t *testing.T) {
	for _, algorithm := range allAlgorithms {
		data := []uint64{3, 1, 2}
		if err := SortInPlace(data, algorithm, 0); err == nil {
			t.Fatalf("%s принял нулевые потоки", algorithm)
		}
		if !slices.Equal(data, []uint64{3, 1, 2}) {
			t.Fatalf("%s изменил данные при ошибке", algorithm)
		}
		if _, err := Benchmark(10, 0, algorithm, 0, 1); err == nil {
			t.Fatalf("benchmark %s принял нулевые потоки", algorithm)
		}
	}
	if _, err := Benchmark(10, 1, AlgorithmMerge, 0, 0); err == nil {
		t.Fatal("benchmark принял нулевые повторы")
	}
	if _, err := ParseAlgorithm("invalid"); err == nil {
		t.Fatal("принято неизвестное имя алгоритма")
	}
	if _, err := ParseDataset("invalid"); err == nil {
		t.Fatal("принято неизвестное имя набора")
	}
	if !IsSorted(nil) || !IsSorted([]uint64{1, 1, 2, ^uint64(0)}) || IsSorted([]uint64{2, 1}) {
		t.Fatal("IsSorted дал неверный результат")
	}
}

func TestBenchmarkChecksEveryRepeatAndReturnsMedian(t *testing.T) {
	result, err := Benchmark(4097, 3, AlgorithmSample, 777, 3)
	if err != nil {
		t.Fatal(err)
	}
	if result.Elements != 4097 || result.Seconds < 0 || result.ElementsPerSec < 0 ||
		!result.Sorted || !result.ChecksumOK {
		t.Fatalf("неверный benchmark: %+v", result)
	}

	empty, err := Benchmark(0, 8, AlgorithmMerge, 777, 5)
	if err != nil {
		t.Fatal(err)
	}
	if empty.Elements != 0 || empty.ElementsPerSec != 0 || !empty.Sorted || !empty.ChecksumOK {
		t.Fatalf("неверный пустой benchmark: %+v", empty)
	}
}
