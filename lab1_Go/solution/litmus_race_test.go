//go:build !race

package solution

import "testing"

func TestLitmusRelaxedReproducesBothZero(t *testing.T) {
	const n = 20000
	result := RunLitmusRelaxed(n)

	if result.Iterations != n {
		t.Fatalf("раундов %d, ожидалось %d", result.Iterations, n)
	}

	total := result.BothZero + result.R1Only + result.R2Only + result.BothOne
	if total != n {
		t.Fatalf("сумма исходов %d, ожидалось %d", total, n)
	}

	if result.BothZero == 0 {
		t.Fatalf("исход (0,0) не воспроизвёлся за %d раундов: %+v", n, result)
	}
}
