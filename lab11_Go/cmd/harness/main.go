package main

import (
	"encoding/json"
	"fmt"
	"os"
	"strconv"

	"pp/lab/solution"
)

func usage() {
	fmt.Fprint(os.Stderr, `Использование: harness <команда> [аргументы]
  info
  future <waiters>
  chain <depth>
  parallel <tasks> <threads>
  error <depth>
  stress <tasks> <threads>
  bench <tasks> <threads>
`)
}

func parseUint(text, what string) (uint64, error) {
	v, err := strconv.ParseUint(text, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("аргумент %s: ожидалось целое число, получено %q", what, text)
	}
	return v, nil
}

func parseInt(text, what string) (int, error) {
	v, err := parseUint(text, what)
	if err != nil {
		return 0, err
	}
	if v > uint64(^uint(0)>>1) {
		return 0, fmt.Errorf("аргумент %s слишком велик", what)
	}
	return int(v), nil
}

func emit(v any) error {
	return json.NewEncoder(os.Stdout).Encode(v)
}

func run(args []string) error {
	if len(args) == 0 {
		usage()
		return fmt.Errorf("не указана команда")
	}
	cmd, rest := args[0], args[1:]

	switch cmd {
	case "info":
		if len(rest) != 0 {
			return fmt.Errorf("использование: info")
		}
		fmt.Println(`{"lab":11,"language":"Go","model":"goroutines"}`)
	case "future":
		if len(rest) != 1 {
			return fmt.Errorf("использование: future <waiters>")
		}
		waiters, err := parseInt(rest[0], "waiters")
		if err != nil {
			return err
		}
		r, err := solution.CheckFuturePromise(waiters)
		if err != nil {
			return err
		}
		return emit(struct {
			Waiters          int  `json:"waiters"`
			ExpectedWaiters  int  `json:"expected_waiters"`
			AllGotValue      bool `json:"all_got_value"`
			SecondSetRefused bool `json:"second_set_refused"`
			ErrorPropagated  bool `json:"error_propagated"`
		}{r.Waiters, r.ExpectedWaiters, r.AllGotValue, r.SecondSetRefused, r.ErrorPropagated})
	case "chain":
		if len(rest) != 1 {
			return fmt.Errorf("использование: chain <depth>")
		}
		depth, err := parseUint(rest[0], "depth")
		if err != nil {
			return err
		}
		r := solution.MeasureChain(depth)
		return emit(struct {
			Result   uint64  `json:"result"`
			Expected uint64  `json:"expected"`
			Depth    uint64  `json:"depth"`
			Seconds  float64 `json:"seconds"`
		}{r.Result, r.Expected, r.Depth, r.Seconds})
	case "parallel", "stress":
		if len(rest) != 2 {
			return fmt.Errorf("использование: %s <tasks> <threads>", cmd)
		}
		tasks, err := parseUint(rest[0], "tasks")
		if err != nil {
			return err
		}
		threads, err := parseInt(rest[1], "threads")
		if err != nil {
			return err
		}
		r, err := solution.RunParallelTasks(tasks, threads)
		if err != nil {
			return err
		}
		return emit(struct {
			Sum             uint64  `json:"sum"`
			Expected        uint64  `json:"expected"`
			Tasks           uint64  `json:"tasks"`
			PeakConcurrency int     `json:"peak_concurrency"`
			Threads         int     `json:"threads"`
			Seconds         float64 `json:"seconds"`
		}{r.Sum, r.Expected, r.Tasks, r.PeakConcurrency, r.Threads, r.Seconds})
	case "error":
		if len(rest) != 1 {
			return fmt.Errorf("использование: error <depth>")
		}
		depth, err := parseUint(rest[0], "depth")
		if err != nil {
			return err
		}
		r := solution.CheckErrorChain(depth)
		return emit(struct {
			Propagated bool   `json:"propagated"`
			Depth      uint64 `json:"depth"`
			Message    string `json:"message"`
		}{r.Propagated, r.Depth, r.Message})
	case "bench":
		if len(rest) != 2 {
			return fmt.Errorf("использование: bench <tasks> <threads>")
		}
		tasks, err := parseUint(rest[0], "tasks")
		if err != nil {
			return err
		}
		threads, err := parseInt(rest[1], "threads")
		if err != nil {
			return err
		}
		r, err := solution.BenchExecutor(tasks, threads)
		if err != nil {
			return err
		}
		return emit(struct {
			Tasks       uint64  `json:"tasks"`
			Seconds     float64 `json:"seconds"`
			TasksPerSec float64 `json:"tasks_per_sec"`
			Correct     bool    `json:"correct"`
		}{r.Tasks, r.Seconds, r.TasksPerSec, r.Correct})
	default:
		usage()
		return fmt.Errorf("неизвестная команда: %s", cmd)
	}
	return nil
}

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintf(os.Stderr, "ошибка: %v\n", err)
		os.Exit(2)
	}
}
