package solution

import (
	"context"
	"sync/atomic"
	"testing"
	"time"
)

func TestChannelDrainAndRefuseSend(t *testing.T) {
	ch := NewBoundedChannel[int](4)
	for i := 1; i <= 4; i++ {
		if !ch.TrySend(i) {
			t.Fatalf("TrySend(%d) failed", i)
		}
	}
	if ch.TrySend(5) {
		t.Fatal("full channel accepted TrySend")
	}
	ch.Close()
	if ch.TrySend(6) || ch.Send(7) {
		t.Fatal("closed channel accepted send")
	}
	for _, want := range []int{1, 2, 3, 4} {
		if v, ok := ch.Receive(); !ok || v != want {
			t.Fatalf("got (%d, %v), want %d", v, ok, want)
		}
	}
	if _, ok := ch.Receive(); ok {
		t.Fatal("drained channel returned ok=true")
	}
}

func TestZeroCapacityRendezvous(t *testing.T) {
	ch := NewBoundedChannel[int](0)
	if ch.TrySend(1) {
		t.Fatal("TrySend without receiver must fail")
	}
	done := make(chan int, 1)
	go func() {
		v, ok := ch.Receive()
		if !ok {
			t.Error("expected value")
		}
		if _, ok2 := ch.Receive(); ok2 {
			t.Error("expected closed")
		}
		done <- v
	}()
	if !ch.Send(77) {
		t.Fatal("Send failed")
	}
	ch.Close()
	if got := <-done; got != 77 || ch.SendBlocks() < 1 {
		t.Fatalf("got=%d blocks=%d", got, ch.SendBlocks())
	}
}

func TestChannelLayoutsAndBackpressure(t *testing.T) {
	for _, capVal := range []int{1, 2, 8, 64} {
		for _, pair := range [][2]int{{1, 1}, {4, 1}, {1, 4}, {4, 4}} {
			r, err := CheckChannel(capVal, 2000, pair[0], pair[1])
			if err != nil {
				t.Fatalf("cap=%d pair=%v: %v", capVal, pair, err)
			}
			total := uint64(pair[0]) * 2000
			if r.Sent != total || r.Received != total || r.Sum != r.ExpectedSum || r.Xor != r.ExpectedXor {
				t.Fatalf("cap=%d pair=%v: %+v", capVal, pair, r)
			}
			if !r.SendAfterCloseRefused || !r.ReceiveAfterCloseDrain {
				t.Fatalf("cap=%d pair=%v: close contract failed", capVal, pair)
			}
		}
	}
	bp, err := CheckChannel(4, 5000, 4, 1)
	if err != nil || bp.Received != 20000 || bp.SendBlocks == 0 {
		t.Fatalf("backpressure: %+v err=%v", bp, err)
	}
}

func TestPipelineBaselineCancelScopeBench(t *testing.T) {
	for _, capVal := range []int{1, 8} {
		for _, stages := range []int{0, 1, 2, 4, 8} {
			r, err := RunPipeline(1000, stages, capVal)
			if err != nil || r.Received != 1000 || r.Checksum != r.Expected {
				t.Fatalf("cap=%d stages=%d: %+v err=%v", capVal, stages, r, err)
			}
		}
	}
	baseSum, baseRecv, _ := BaselineBuiltinPipeline(1000, 4, 8)
	if baseRecv != 1000 || baseSum != ExpectedPipelineChecksum(1000, 4) {
		t.Fatalf("baseline mismatch: %d %d", baseSum, baseRecv)
	}

	c, err := RunCancel(4, 200)
	if err != nil || c.ElapsedMs >= 2000.0 || c.Spawned != 5 || !c.AllJoined {
		t.Fatalf("cancel: %+v err=%v", c, err)
	}

	okS, err := CheckScope(6, false)
	if err != nil || okS.Completed != 6 || okS.ErrorPropagated {
		t.Fatalf("ok scope: %+v err=%v", okS, err)
	}
	failS, err := CheckScope(8, true)
	if err != nil || failS.Completed != 8 || !failS.ErrorPropagated || failS.Message != "child task failed" {
		t.Fatalf("fail scope: %+v err=%v", failS, err)
	}

	var done atomic.Int32
	func() {
		scope := NewTaskScope()
		defer scope.Close()
		for range 4 {
			scope.Spawn(func(context.Context) error {
				time.Sleep(5 * time.Millisecond)
				done.Add(1)
				return nil
			})
		}
	}()
	if done.Load() != 4 {
		t.Fatalf("Close left %d children unfinished", 4-done.Load())
	}

	b, err := BenchPipeline(10000, 4, 8)
	if err != nil || !b.Correct || b.Seconds <= 0 || b.ItemsPerSec <= 0 {
		t.Fatalf("bench: %+v err=%v", b, err)
	}
}
