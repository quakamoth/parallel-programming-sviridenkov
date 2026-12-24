package solution

import (
	"math"
	"testing"
	"unsafe"
)

var sizes = []int{0, 1, 7, 1000, 1_000_000}
var threadCounts = []int{1, 2, 3, 8, 17}

func expectedScan(data []uint64, mode ScanMode) []uint64 {
	values := make([]uint64, len(data))
	var running uint64
	for i, value := range data {
		if mode == Inclusive {
			running += value
			values[i] = running
		} else {
			values[i] = running
			running += value
		}
	}
	return values
}

func TestRemainderAndCacheLineSeparation(t *testing.T) {
	ranges := [][2]int{{0, 3}, {3, 5}, {5, 7}}
	for index, want := range ranges {
		begin, end := blockRange(7, 3, index)
		if begin != want[0] || end != want[1] {
			t.Fatalf("block %d: got [%d,%d), want %v", index, begin, end, want)
		}
	}
	if unsafe.Sizeof(u64Slot{}) != cacheLineSize || unsafe.Sizeof(doubleSlot{}) != cacheLineSize {
		t.Fatalf("slot sizes: u64=%d double=%d", unsafe.Sizeof(u64Slot{}), unsafe.Sizeof(doubleSlot{}))
	}
	integers := alignedSlots[u64Slot](17)
	floats := alignedSlots[doubleSlot](17)
	if uintptr(unsafe.Pointer(&integers[0]))%cacheLineSize != 0 || uintptr(unsafe.Pointer(&floats[0]))%cacheLineSize != 0 {
		t.Fatal("partial arrays are not cache-line aligned")
	}
	for index := 1; index < len(integers); index++ {
		if uintptr(unsafe.Pointer(&integers[index]))-uintptr(unsafe.Pointer(&integers[index-1])) != cacheLineSize {
			t.Fatal("integer partials share a cache line")
		}
		if uintptr(unsafe.Pointer(&floats[index]))-uintptr(unsafe.Pointer(&floats[index-1])) != cacheLineSize {
			t.Fatal("float partials share a cache line")
		}
	}
}

func TestIntegerReduceFullMatrix(t *testing.T) {
	for _, n := range sizes {
		data := MakeIntegerData(n)
		expected := SequentialReduce(data)
		for _, threads := range threadCounts {
			actual, err := ReduceParallel(data, threads)
			if err != nil {
				t.Fatalf("n=%d threads=%d: %v", n, threads, err)
			}
			if actual != expected {
				t.Fatalf("n=%d threads=%d: got %d, want %d", n, threads, actual, expected)
			}
		}
	}
	if got := SequentialReduce(MakeIntegerData(1_000_000)); got != 500_500_000 {
		t.Fatalf("reference sum = %d", got)
	}
}

func TestIntegerArithmeticWrapsModulo2Pow64(t *testing.T) {
	data := []uint64{math.MaxUint64, 1, 2, math.MaxUint64, 3}
	if got := SequentialReduce(data); got != 4 {
		t.Fatalf("sequential wrapping sum = %d, want 4", got)
	}
	for _, threads := range threadCounts {
		got, err := ReduceParallel(data, threads)
		if err != nil || got != 4 {
			t.Fatalf("threads=%d: got %d, err=%v", threads, got, err)
		}
		for _, mode := range []ScanMode{Inclusive, Exclusive} {
			result, err := ScanChecked(data, threads, mode)
			if err != nil || result.Mismatches != 0 {
				t.Fatalf("threads=%d mode=%v: %+v, %v", threads, mode, result, err)
			}
			want := expectedScan(data, mode)
			for i := range want {
				if result.Values[i] != want[i] {
					t.Fatalf("threads=%d mode=%v index=%d: got %d, want %d", threads, mode, i, result.Values[i], want[i])
				}
			}
		}
	}
}

func TestFloatReduceNaiveAndKahanFullMatrix(t *testing.T) {
	for _, n := range sizes {
		data := MakeFloatData(n)
		sequential := SequentialReduceFloat(data)
		exact := ExactFloatSum(n)
		wantSequential, wantExact := 0.0, 0.0
		if n != 0 {
			wantSequential = 1e16
			wantExact = 1e16 + float64(n-1)
		}
		if sequential != wantSequential || exact != wantExact {
			t.Fatalf("n=%d: sequential=%g exact=%g", n, sequential, exact)
		}
		for _, threads := range threadCounts {
			naive, err := ReduceParallelFloat(data, threads, false)
			if err != nil {
				t.Fatal(err)
			}
			kahan, err := ReduceParallelFloat(data, threads, true)
			if err != nil {
				t.Fatal(err)
			}
			if threads == 1 && naive != sequential {
				t.Fatalf("n=%d: naive one-thread=%g, sequential=%g", n, naive, sequential)
			}
			if absErr := math.Abs(kahan - exact); absErr > 2.0 {
				t.Fatalf("n=%d threads=%d: Kahan error %g", n, threads, absErr)
			}
		}
	}
}

func TestNaiveFloatDependsOnThreadCount(t *testing.T) {
	data := MakeFloatData(1_000_000)
	one, err := ReduceParallelFloat(data, 1, false)
	if err != nil {
		t.Fatal(err)
	}
	eight, err := ReduceParallelFloat(data, 8, false)
	if err != nil {
		t.Fatal(err)
	}
	kahan, err := ReduceParallelFloat(data, 8, true)
	if err != nil {
		t.Fatal(err)
	}
	if one != 1e16 || eight != 1e16+875_000.0 || one == eight {
		t.Fatalf("naive: one=%g eight=%g", one, eight)
	}
	if kahan != ExactFloatSum(len(data)) {
		t.Fatalf("Kahan=%g exact=%g", kahan, ExactFloatSum(len(data)))
	}
}

func TestScanBothModesFullMatrixElementwise(t *testing.T) {
	for _, n := range sizes {
		data := MakeIntegerData(n)
		for _, mode := range []ScanMode{Inclusive, Exclusive} {
			want := expectedScan(data, mode)
			wantChecksum := SequentialReduce(want)
			for _, threads := range threadCounts {
				result, err := ScanChecked(data, threads, mode)
				if err != nil {
					t.Fatalf("n=%d threads=%d mode=%v: %v", n, threads, mode, err)
				}
				if result.Mismatches != 0 || result.Checksum != wantChecksum || result.Expected != wantChecksum {
					t.Fatalf("n=%d threads=%d mode=%v: %+v, checksum=%d", n, threads, mode, result, wantChecksum)
				}
				for i := range want {
					if result.Values[i] != want[i] {
						t.Fatalf("n=%d threads=%d mode=%v index=%d: got %d, want %d", n, threads, mode, i, result.Values[i], want[i])
					}
				}
			}
		}
	}
}

func TestScanSmallExampleAndBoundaries(t *testing.T) {
	data := []uint64{5, 3, 8, 1}
	inclusive, err := ScanChecked(data, 3, Inclusive)
	if err != nil {
		t.Fatal(err)
	}
	exclusive, err := ScanChecked(data, 3, Exclusive)
	if err != nil {
		t.Fatal(err)
	}
	for i, want := range []uint64{5, 8, 16, 17} {
		if inclusive.Values[i] != want {
			t.Fatalf("inclusive[%d]=%d, want %d", i, inclusive.Values[i], want)
		}
	}
	for i, want := range []uint64{0, 5, 8, 16} {
		if exclusive.Values[i] != want {
			t.Fatalf("exclusive[%d]=%d, want %d", i, exclusive.Values[i], want)
		}
	}
	for _, mode := range []ScanMode{Inclusive, Exclusive} {
		empty, err := ScanChecked(nil, 17, mode)
		if err != nil || len(empty.Values) != 0 || empty.Checksum != 0 || empty.Expected != 0 || empty.Mismatches != 0 {
			t.Fatalf("empty mode=%v: %+v, %v", mode, empty, err)
		}
	}
	if got, err := ReduceParallel(nil, 17); err != nil || got != 0 {
		t.Fatalf("empty reduce=%d, %v", got, err)
	}
	if got, err := ReduceParallelFloat(nil, 17, true); err != nil || got != 0 {
		t.Fatalf("empty float reduce=%g, %v", got, err)
	}
	if got, err := ScanChecked([]uint64{42}, 17, Inclusive); err != nil || got.Values[0] != 42 {
		t.Fatalf("one inclusive=%+v, %v", got, err)
	}
	if got, err := ScanChecked([]uint64{42}, 17, Exclusive); err != nil || got.Values[0] != 0 {
		t.Fatalf("one exclusive=%+v, %v", got, err)
	}
}

func TestZeroThreadsAndMismatchedBuffersRejected(t *testing.T) {
	data := MakeIntegerData(7)
	floats := MakeFloatData(7)
	output := make([]uint64, 7)
	if _, err := ReduceParallel(data, 0); err == nil {
		t.Fatal("zero-thread integer reduce accepted")
	}
	if _, err := ReduceParallelFloat(floats, 0, false); err == nil {
		t.Fatal("zero-thread naive float reduce accepted")
	}
	if _, err := ReduceParallelFloat(floats, 0, true); err == nil {
		t.Fatal("zero-thread Kahan reduce accepted")
	}
	if err := ScanParallel(data, output, 0, Inclusive); err == nil {
		t.Fatal("zero-thread scan accepted")
	}
	if _, err := ScanChecked(nil, 0, Exclusive); err == nil {
		t.Fatal("zero-thread empty scan accepted")
	}
	if _, err := BenchmarkReduce(data, 0); err == nil {
		t.Fatal("zero-thread reduce benchmark accepted")
	}
	if _, err := BenchmarkScan(data, 0); err == nil {
		t.Fatal("zero-thread scan benchmark accepted")
	}
	if err := ScanParallel(data, output[:6], 3, Inclusive); err == nil {
		t.Fatal("mismatched scan buffers accepted")
	}
}

func TestBenchmarksFiniteAndInputUnchanged(t *testing.T) {
	data := MakeIntegerData(10_000)
	original := append([]uint64(nil), data...)
	for _, threads := range threadCounts {
		reduce, err := BenchmarkReduce(data, threads)
		if err != nil {
			t.Fatal(err)
		}
		scan, err := BenchmarkScan(data, threads)
		if err != nil {
			t.Fatal(err)
		}
		for _, result := range []BenchmarkResult{reduce, scan} {
			if math.IsNaN(result.Seconds) || math.IsInf(result.Seconds, 0) || result.Seconds <= 0 ||
				math.IsNaN(result.ElementsPerSec) || math.IsInf(result.ElementsPerSec, 0) || result.ElementsPerSec <= 0 {
				t.Fatalf("threads=%d: invalid benchmark %+v", threads, result)
			}
		}
	}
	for i := range data {
		if data[i] != original[i] {
			t.Fatalf("benchmark changed input at %d", i)
		}
	}
	empty, err := BenchmarkReduce(nil, 8)
	if err != nil || empty.ElementsPerSec != 0 {
		t.Fatalf("empty benchmark=%+v, %v", empty, err)
	}
}
