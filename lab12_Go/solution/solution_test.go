package solution

import (
	"context"
	"sync/atomic"
	"testing"
	"time"
)

func TestChannelDrainsAfterCloseAndRefusesSend(t *testing.T) {
	ch := NewBoundedChannel[int](4)
	if !ch.TrySend(1) || !ch.TrySend(2) || !ch.TrySend(3) || !ch.TrySend(4) {
		t.Fatal("канал должен принять 4 элемента")
	}
	if ch.TrySend(5) {
		t.Fatal("переполненный канал должен отказать TrySend")
	}
	ch.Close()
	if ch.TrySend(6) || ch.Send(7) {
		t.Fatal("закрытый канал должен отвергать отправку")
	}

	for _, want := range []int{1, 2, 3, 4} {
		v, ok := ch.Receive()
		if !ok || v != want {
			t.Fatalf("ожидалось %d, получено (%d, %v)", want, v, ok)
		}
	}
	if _, ok := ch.Receive(); ok {
		t.Fatal("опустошённый закрытый канал должен вернуть ok=false")
	}
}

func TestZeroCapacityRendezvous(t *testing.T) {
	ch := NewBoundedChannel[int](0)
	if ch.TrySend(1) {
		t.Fatal("без ожидающего получателя TrySend в рандеву должен вернуть false")
	}

	done := make(chan int, 1)
	go func() {
		v, ok := ch.Receive()
		if !ok {
			t.Error("ожидалось получение элемента")
		}
		if _, ok2 := ch.Receive(); ok2 {
			t.Error("после закрытия ожидалось ok=false")
		}
		done <- v
	}()

	if !ch.Send(77) {
		t.Fatal("Send должен доставить элемент")
	}
	ch.Close()
	if got := <-done; got != 77 {
		t.Fatalf("получено %d, ожидалось 77", got)
	}
	if ch.SendBlocks() < 1 {
		t.Fatal("ожидался ненулевой SendBlocks")
	}
}

func TestChannelCapacitiesAndCombinations(t *testing.T) {
	for _, capVal := range []int{1, 2, 8, 64} {
		for _, pair := range [][2]int{{1, 1}, {4, 1}, {1, 4}, {4, 4}} {
			rep, err := RunChannelScenario(capVal, 2000, pair[0], pair[1])
			if err != nil {
				t.Fatalf("cap=%d pair=%v: %v", capVal, pair, err)
			}
			total := uint64(pair[0]) * 2000
			if rep.Sent != total || rep.Received != total {
				t.Fatalf("cap=%d pair=%v: sent=%d recv=%d want=%d", capVal, pair, rep.Sent, rep.Received, total)
			}
			if rep.Sum != rep.ExpectedSum || rep.Xor != rep.ExpectedXor {
				t.Fatalf("cap=%d pair=%v: несовпадение контрольных сумм", capVal, pair)
			}
			if !rep.SendAfterCloseRefused || !rep.ReceiveAfterCloseDrain {
				t.Fatalf("cap=%d pair=%v: нарушен контракт закрытия", capVal, pair)
			}
		}
	}
}

func TestBackpressureBlocksFastSenders(t *testing.T) {
	rep, err := RunChannelScenario(4, 5000, 4, 1)
	if err != nil {
		t.Fatalf("RunChannelScenario: %v", err)
	}
	if rep.Received != 20000 || rep.Sum != rep.ExpectedSum {
		t.Fatalf("неверные суммы: %+v", rep)
	}
	if rep.SendBlocks == 0 {
		t.Fatal("ожидались блокировки отправителя (backpressure)")
	}
}

func TestPipelineAndBaselineMatch(t *testing.T) {
	for _, capVal := range []int{1, 8} {
		for _, stages := range []int{0, 1, 2, 4, 8} {
			rep, err := RunPipelineScenario(1000, stages, capVal)
			if err != nil {
				t.Fatalf("cap=%d stages=%d: %v", capVal, stages, err)
			}
			if rep.Received != 1000 || rep.Checksum != rep.Expected {
				t.Fatalf("cap=%d stages=%d: %+v", capVal, stages, rep)
			}
		}
	}

	baseSum, baseRecv, _ := BaselineBuiltinPipeline(1000, 4, 8)
	if baseRecv != 1000 || baseSum != ExpectedPipelineChecksum(1000, 4) {
		t.Fatalf("baseline mismatch: sum=%d recv=%d", baseSum, baseRecv)
	}
}

func TestCancelStopsPipelineFast(t *testing.T) {
	rep, err := RunCancelScenario(4, 200)
	if err != nil {
		t.Fatalf("RunCancelScenario: %v", err)
	}
	if rep.ElapsedMs >= 2000.0 || rep.Spawned != 5 || rep.Completed != 5 || !rep.AllJoined {
		t.Fatalf("неожиданный отчёт отмены: %+v", rep)
	}
}

func TestScopeErrorAndClose(t *testing.T) {
	okRep, err := RunScopeScenario(6, false)
	if err != nil || okRep.Spawned != 6 || okRep.Completed != 6 || okRep.ErrorPropagated {
		t.Fatalf("некорректный ok scope: %+v, err=%v", okRep, err)
	}

	failRep, err := RunScopeScenario(8, true)
	if err != nil || failRep.Spawned != 8 || failRep.Completed != 8 || !failRep.ErrorPropagated || failRep.Message != "child task failed" {
		t.Fatalf("некорректный fail scope: %+v, err=%v", failRep, err)
	}

	var done atomic.Int32
	func() {
		scope := NewTaskScope()
		defer scope.Close()
		for i := 0; i < 4; i++ {
			scope.Spawn(func(context.Context) error {
				time.Sleep(5 * time.Millisecond)
				done.Add(1)
				return nil
			})
		}
	}()
	if done.Load() != 4 {
		t.Fatalf("Close не дождался всех потомков: %d", done.Load())
	}
}

func TestBenchPipeline(t *testing.T) {
	rep, err := RunBenchScenario(10000, 4, 8)
	if err != nil {
		t.Fatalf("RunBenchScenario: %v", err)
	}
	if !rep.Correct || rep.Seconds <= 0 || rep.ItemsPerSec <= 0 {
		t.Fatalf("некорректный отчёт bench: %+v", rep)
	}
}
