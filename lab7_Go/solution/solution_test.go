package solution

import (
	"fmt"
	"reflect"
	"testing"
)

var testSchedules = []Schedule{Static, Dynamic, Guided}
var testThreads = []int{1, 2, 3, 8, 17}
var testSizes = []int{0, 1, 3, 7, 1025}

func splitmixReference(value, rounds uint64) uint64 {
	state := value
	for range rounds {
		state += 0x9E3779B97F4A7C15
		z := state
		z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9
		z = (z ^ (z >> 27)) * 0x94D049BB133111EB
		state = z ^ (z >> 31)
	}
	return state
}

func sequentialValues(n int, skew bool) []uint64 {
	values := make([]uint64, n)
	for i := range values {
		rounds := uint64(16)
		if skew {
			rounds = 1 + uint64(63*i)/uint64(n)
		}
		values[i] = splitmixReference(uint64(i+1), rounds)
	}
	return values
}

func checkRun(t *testing.T, n, threads int, schedule Schedule, skew bool) {
	t.Helper()
	context := fmt.Sprintf("%s/skew=%t n=%d threads=%d", schedule, skew, n, threads)
	result, err := ParallelMap(n, threads, schedule, skew)
	if err != nil {
		t.Fatalf("%s: %v", context, err)
	}
	expected := sequentialValues(n, skew)
	var expectedSum uint64
	for _, value := range expected {
		expectedSum += value
	}
	if !reflect.DeepEqual(result.Values, expected) {
		t.Fatalf("%s: неверные элементы выхода", context)
	}
	if len(result.Items) != threads {
		t.Fatalf("%s: длина items=%d, ожидалось %d", context, len(result.Items), threads)
	}
	var total uint64
	for _, count := range result.Items {
		total += count
	}
	if total != uint64(n) {
		t.Fatalf("%s: сумма items=%d, ожидалось %d", context, total, n)
	}
	if result.Checksum != expectedSum {
		t.Fatalf("%s: checksum=%d, ожидался %d", context, result.Checksum, expectedSum)
	}
	reference, err := ReferenceChecksum(n, skew)
	if err != nil || reference != expectedSum {
		t.Fatalf("%s: reference=%d err=%v, ожидался %d", context, reference, err, expectedSum)
	}
	if result.Seconds < 0 {
		t.Fatalf("%s: отрицательное время", context)
	}
	if result.MinItems != result.Items[0] || result.MaxItems != result.Items[0] {
		var minItems, maxItems uint64
		for id, count := range result.Items {
			if id == 0 || count < minItems {
				minItems = count
			}
			if count > maxItems {
				maxItems = count
			}
		}
		if result.MinItems != minItems || result.MaxItems != maxItems {
			t.Fatalf("%s: неверные min/max", context)
		}
	}
	if n == 0 && (result.MinItems != 0 || result.MaxItems != 0 || result.Seconds != 0) {
		t.Fatalf("%s: пустой вход должен дать нулевые статистику и время", context)
	}
}

func TestKnownChecksumsIncludeAssignmentExample(t *testing.T) {
	cases := []struct {
		n        int
		skew     bool
		expected uint64
	}{
		{0, false, 0},
		{1, false, 12_089_484_548_386_432_177},
		{3, false, 14_074_246_007_451_080_835},
		{7, false, 2_188_655_159_847_384_115},
		{1, true, 10_451_216_379_200_822_465},
		{3, true, 16_544_114_741_149_781_443},
		{7, true, 1_350_831_451_508_887_918},
		{400_000, true, 13_075_937_975_167_880_617},
	}
	for _, test := range cases {
		got, err := ReferenceChecksum(test.n, test.skew)
		if err != nil || got != test.expected {
			t.Fatalf("n=%d skew=%t: got=%d err=%v expected=%d", test.n, test.skew, got, err, test.expected)
		}
	}
}

func TestAllStrategiesThreadsSizesAndLoads(t *testing.T) {
	for _, schedule := range testSchedules {
		for _, threads := range testThreads {
			for _, n := range testSizes {
				checkRun(t, n, threads, schedule, false)
				checkRun(t, n, threads, schedule, true)
			}
		}
	}
}

func TestStaticRemainderGoesToFirstThreads(t *testing.T) {
	for _, n := range []int{0, 1, 3, 7, 100_000} {
		for _, threads := range []int{1, 2, 3, 7, 8, 17} {
			result, err := ParallelMap(n, threads, Static, false)
			if err != nil {
				t.Fatal(err)
			}
			base, remainder := n/threads, n%threads
			for id, count := range result.Items {
				expected := uint64(base)
				if id < remainder {
					expected++
				}
				if count != expected {
					t.Fatalf("n=%d threads=%d id=%d: got=%d expected=%d", n, threads, id, count, expected)
				}
			}
			if n != 0 && result.MaxItems-result.MinItems > 1 {
				t.Fatalf("n=%d threads=%d: разброс больше единицы", n, threads)
			}
			if n == 100_000 && threads == 7 {
				for id, expected := range []uint64{14_286, 14_286, 14_286, 14_286, 14_286, 14_285, 14_285} {
					if result.Items[id] != expected {
						t.Fatalf("100000/7 id=%d: got=%d expected=%d", id, result.Items[id], expected)
					}
				}
			}
		}
	}
}

func TestDynamicAndGuidedUseMinimumChunksAndCoverInput(t *testing.T) {
	if MinChunk != 256 {
		t.Fatalf("MinChunk=%d", MinChunk)
	}
	for _, schedule := range []Schedule{Dynamic, Guided} {
		small, err := ParallelMap(1025, 8, schedule, false)
		if err != nil {
			t.Fatal(err)
		}
		if small.MaxItems < MinChunk {
			t.Fatalf("%s: max_items=%d меньше минимальной порции", schedule, small.MaxItems)
		}
		if !reflect.DeepEqual(small.Values, sequentialValues(1025, false)) {
			t.Fatalf("%s: неверный небольшой выход", schedule)
		}
		large, err := ParallelMap(400_000, 4, schedule, true)
		if err != nil {
			t.Fatal(err)
		}
		if large.Checksum != 13_075_937_975_167_880_617 {
			t.Fatalf("%s: checksum=%d", schedule, large.Checksum)
		}
		if schedule == Dynamic && large.MaxItems <= large.MinItems {
			t.Fatalf("dynamic должен выравнивать skew: min=%d max=%d", large.MinItems, large.MaxItems)
		}
	}
}

func TestInvalidInputsAreRejected(t *testing.T) {
	for _, schedule := range testSchedules {
		for _, n := range []int{0, 10} {
			if _, err := ParallelMap(n, 0, schedule, false); err == nil {
				t.Fatalf("%s n=%d: ноль потоков принят", schedule, n)
			}
		}
	}
	tooLarge := maxInt()/63 + 1
	if _, err := ParallelMap(tooLarge, 1, Static, false); err == nil {
		t.Fatal("слишком большой n принят")
	}
	if _, err := ReferenceChecksum(tooLarge, true); err == nil {
		t.Fatal("слишком большой reference принят")
	}
	if _, err := MeasureMedian(10, 2, Static, false, 0); err == nil {
		t.Fatal("ноль повторов принят")
	}
	if _, err := ParseSchedule("round-robin"); err == nil {
		t.Fatal("неизвестная стратегия принята")
	}
	for _, schedule := range testSchedules {
		parsed, err := ParseSchedule(schedule.String())
		if err != nil || parsed != schedule {
			t.Fatalf("ParseSchedule(%q)=%v, %v", schedule, parsed, err)
		}
	}
}

func TestRepeatedRunsAndMedianAreReproducible(t *testing.T) {
	for range 12 {
		checkRun(t, 20_000, 8, Dynamic, true)
		checkRun(t, 20_000, 8, Guided, false)
	}
	measured, err := MeasureMedian(10_000, 4, Guided, true, 5)
	if err != nil || measured.Seconds <= 0 {
		t.Fatalf("MeasureMedian: %+v, %v", measured, err)
	}
	expected, _ := ReferenceChecksum(10_000, true)
	if measured.Checksum != expected {
		t.Fatalf("MeasureMedian checksum=%d expected=%d", measured.Checksum, expected)
	}
	empty, err := MeasureMedian(0, 8, Dynamic, false, 3)
	if err != nil || empty.Checksum != 0 || empty.Seconds != 0 {
		t.Fatalf("пустая медиана: %+v, %v", empty, err)
	}
}
