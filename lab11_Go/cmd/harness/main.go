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
	value, err := strconv.ParseUint(text, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("аргумент %s: ожидалось целое неотрицательное число, получено %q", what, text)
	}
	return value, nil
}

func parseInt(text, what string) (int, error) {
	value, err := parseUint(text, what)
	if err != nil {
		return 0, err
	}
	maxInt := uint64(^uint(0) >> 1)
	if value > maxInt {
		return 0, fmt.Errorf("аргумент %s слишком велик", what)
	}
	return int(value), nil
}

func emit(value any) error {
	if err := json.NewEncoder(os.Stdout).Encode(value); err != nil {
		return fmt.Errorf("не удалось напечатать JSON: %w", err)
	}
	return nil
}

func run(args []string) error {
	if len(args) == 0 {
		usage()
		return fmt.Errorf("не указана команда")
	}
	command, rest := args[0], args[1:]

	switch command {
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
		rep, err := solution.RunFutureScenario(waiters)
		if err != nil {
			return err
		}
		return emit(rep)
	case "chain":
		if len(rest) != 1 {
			return fmt.Errorf("использование: chain <depth>")
		}
		depth, err := parseUint(rest[0], "depth")
		if err != nil {
			return err
		}
		return emit(solution.RunChainScenario(depth))
	case "parallel", "stress":
		if len(rest) != 2 {
			return fmt.Errorf("использование: %s <tasks> <threads>", command)
		}
		tasks, err := parseUint(rest[0], "tasks")
		if err != nil {
			return err
		}
		threads, err := parseInt(rest[1], "threads")
		if err != nil {
			return err
		}
		rep, err := solution.RunParallelScenario(tasks, threads)
		if err != nil {
			return err
		}
		return emit(rep)
	case "error":
		if len(rest) != 1 {
			return fmt.Errorf("использование: error <depth>")
		}
		depth, err := parseUint(rest[0], "depth")
		if err != nil {
			return err
		}
		return emit(solution.RunErrorScenario(depth))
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
		rep, err := solution.RunBenchScenario(tasks, threads)
		if err != nil {
			return err
		}
		return emit(rep)
	default:
		usage()
		return fmt.Errorf("неизвестная команда: %s", command)
	}
	return nil
}

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintf(os.Stderr, "ошибка: %v\n", err)
		os.Exit(2)
	}
}
