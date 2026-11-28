//go:build !race

package solution

import (
	"runtime"
	"sort"
	"testing"
)

func TestDynamicBeatsStaticByTenPercentOnLargeSkew(t *testing.T) {
	if runtime.GOMAXPROCS(0) < 2 || runtime.NumCPU() < 2 {
		t.Skip("нужно минимум 2 ядра для сравнения динамического и статического расписаний")
	}
	const n, threads, repetitions = 400_000, 4, 7
	measure := func(schedule Schedule) float64 {
		measured, err := MeasureMedian(n, threads, schedule, true, 1)
		if err != nil {
			t.Fatal(err)
		}
		return measured.Seconds
	}
	staticSamples := make([]float64, repetitions)
	dynamicSamples := make([]float64, repetitions)
	for repetition := range repetitions {
		if repetition%2 == 0 {
			staticSamples[repetition] = measure(Static)
			dynamicSamples[repetition] = measure(Dynamic)
		} else {
			dynamicSamples[repetition] = measure(Dynamic)
			staticSamples[repetition] = measure(Static)
		}
	}
	sort.Float64s(staticSamples)
	sort.Float64s(dynamicSamples)
	staticSeconds := staticSamples[repetitions/2]
	dynamicSeconds := dynamicSamples[repetitions/2]
	ratio := dynamicSeconds / staticSeconds
	t.Logf("dynamic/static skew n=%d threads=%d: static=%.9fs dynamic=%.9fs ratio=%.6f win=%.2f%%",
		n, threads, staticSeconds, dynamicSeconds, ratio, (1-ratio)*100)
	if ratio > 0.90 {
		t.Fatalf("dynamic %.9fs не быстрее static %.9fs на 10%% (ratio=%.6f)", dynamicSeconds, staticSeconds, ratio)
	}
}
