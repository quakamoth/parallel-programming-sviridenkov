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
  fib <n> <threads> [ws|shared]
  deque <operations>
  steal <thieves> <items>
  stress <n> <threads>
  bench <n> <threads> [ws|shared]
`)
}

func parseUint(text, what string) (uint64, error) {
	v, err := strconv.ParseUint(text, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("аргумент %s: ожидалось целое число, получено %q", what, text)
	}
	return v, nil
}

func parseFib(text string) (uint32, error) {
	v, err := parseUint(text, "n")
	if err != nil {
		return 0, err
	}
	if v > uint64(^uint32(0)) {
		return 0, fmt.Errorf("слишком большое n")
	}
	return uint32(v), nil
}

func parseThreads(text string) (int, error) {
	v, err := parseUint(text, "threads")
	if err != nil {
		return 0, err
	}
	if v == 0 || v > solution.MaxThreads {
		return 0, fmt.Errorf("threads должно быть в [1, %d]", solution.MaxThreads)
	}
	return int(v), nil
}

func parseMode(text string) (solution.SchedulerMode, error) {
	switch text {
	case "ws":
		return solution.ModeWorkStealing, nil
	case "shared":
		return solution.ModeShared, nil
	default:
		return 0, fmt.Errorf("режим: ожидалось ws или shared")
	}
}

func emit(v any) error {
	return json.NewEncoder(os.Stdout).Encode(v)
}

func emitFib(r solution.FibResult) error {
	return emit(struct {
		Result        uint64   `json:"result"`
		Expected      uint64   `json:"expected"`
		Tasks         uint64   `json:"tasks"`
		ExpectedTasks uint64   `json:"expected_tasks"`
		Steals        uint64   `json:"steals"`
		Aborts        uint64   `json:"aborts"`
		Attempts      uint64   `json:"attempts"`
		Pending       uint64   `json:"pending"`
		MaxPerWorker  uint64   `json:"max_per_worker"`
		MinPerWorker  uint64   `json:"min_per_worker"`
		Threads       int      `json:"threads"`
		PerWorker     []uint64 `json:"per_worker"`
		Mode          string   `json:"mode"`
		Correct       bool     `json:"correct"`
	}{
		r.Result, r.Expected, r.Tasks, r.ExpectedTasks, r.Steals, r.Aborts, r.Attempts,
		r.Pending, r.MaxPerWorker, r.MinPerWorker, r.Threads, r.PerWorker, r.Mode, r.Correct,
	})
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
		fmt.Println(`{"lab":10,"language":"Go","deque":"Chase-Lev"}`)
	case "deque":
		if len(rest) != 1 {
			return fmt.Errorf("использование: deque <operations>")
		}
		ops, err := parseUint(rest[0], "operations")
		if err != nil {
			return err
		}
		r, err := solution.CheckDeque(ops)
		if err != nil {
			return err
		}
		return emit(struct {
			Lifo            bool   `json:"lifo"`
			EmptyPopNull    bool   `json:"empty_pop_null"`
			Grew            bool   `json:"grew"`
			Popped          uint64 `json:"popped"`
			InitialCapacity uint64 `json:"initial_capacity"`
			FinalCapacity   uint64 `json:"final_capacity"`
			RetainedBuffers uint64 `json:"retained_buffers"`
		}{r.Lifo, r.EmptyPopNull, r.Grew, r.Popped, r.InitialCapacity, r.FinalCapacity, r.RetainedBuffers})
	case "steal":
		if len(rest) != 2 {
			return fmt.Errorf("использование: steal <thieves> <items>")
		}
		thieves, err := parseUint(rest[0], "thieves")
		if err != nil {
			return err
		}
		items, err := parseUint(rest[1], "items")
		if err != nil {
			return err
		}
		r, err := solution.CheckSteal(thieves, items)
		if err != nil {
			return err
		}
		return emit(struct {
			Pushed      uint64 `json:"pushed"`
			Retrieved   uint64 `json:"retrieved"`
			Sum         uint64 `json:"sum"`
			ExpectedSum uint64 `json:"expected_sum"`
			Xor         uint64 `json:"xor"`
			ExpectedXor uint64 `json:"expected_xor"`
			Steals      uint64 `json:"steals"`
			Aborts      uint64 `json:"aborts"`
			Attempts    uint64 `json:"attempts"`
			Unique      uint64 `json:"unique"`
			Duplicates  uint64 `json:"duplicates"`
			Thieves     int    `json:"thieves"`
			Correct     bool   `json:"correct"`
		}{r.Pushed, r.Retrieved, r.Sum, r.ExpectedSum, r.Xor, r.ExpectedXor, r.Steals, r.Aborts, r.Attempts, r.Unique, r.Duplicates, r.Thieves, r.Correct})
	case "fib", "stress":
		if cmd == "stress" && len(rest) != 2 {
			return fmt.Errorf("использование: stress <n> <threads>")
		}
		if cmd == "fib" && len(rest) != 2 && len(rest) != 3 {
			return fmt.Errorf("использование: fib <n> <threads> [ws|shared]")
		}
		n, err := parseFib(rest[0])
		if err != nil {
			return err
		}
		threads, err := parseThreads(rest[1])
		if err != nil {
			return err
		}
		mode := solution.ModeWorkStealing
		if len(rest) == 3 {
			if mode, err = parseMode(rest[2]); err != nil {
				return err
			}
		}
		r, err := solution.RunFib(n, threads, mode)
		if err != nil {
			return err
		}
		return emitFib(r)
	case "bench":
		if len(rest) != 2 && len(rest) != 3 {
			return fmt.Errorf("использование: bench <n> <threads> [ws|shared]")
		}
		n, err := parseFib(rest[0])
		if err != nil {
			return err
		}
		threads, err := parseThreads(rest[1])
		if err != nil {
			return err
		}
		mode := solution.ModeWorkStealing
		if len(rest) == 3 {
			if mode, err = parseMode(rest[2]); err != nil {
				return err
			}
		}
		r, err := solution.BenchFib(n, threads, mode)
		if err != nil {
			return err
		}
		return emit(struct {
			Tasks       uint64  `json:"tasks"`
			Seconds     float64 `json:"seconds"`
			TasksPerSec float64 `json:"tasks_per_sec"`
			Correct     bool    `json:"correct"`
			Steals      uint64  `json:"steals"`
			Threads     int     `json:"threads"`
			Mode        string  `json:"mode"`
		}{r.Tasks, r.Seconds, r.TasksPerSec, r.Correct, r.Steals, r.Threads, r.Mode})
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
