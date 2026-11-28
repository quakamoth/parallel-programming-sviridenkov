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
	value, err := strconv.ParseUint(text, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("аргумент %s: ожидалось целое неотрицательное число, получено %q", what, text)
	}
	return value, nil
}

func parseFib(text string) (uint32, error) {
	value, err := parseUint(text, "n")
	if err != nil {
		return 0, err
	}
	if value > uint64(^uint32(0)) {
		return 0, fmt.Errorf("аргумент n: число не помещается в uint32")
	}
	return uint32(value), nil
}

func parseThreads(text string) (int, error) {
	value, err := parseUint(text, "threads")
	if err != nil {
		return 0, err
	}
	if value == 0 || value > solution.MaxThreads {
		return 0, fmt.Errorf("threads: ожидалось от 1 до %d", solution.MaxThreads)
	}
	return int(value), nil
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
		fmt.Println(`{"lab":10,"language":"Go","deque":"Chase-Lev"}`)
	case "fib":
		if len(rest) != 2 && len(rest) != 3 {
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
			mode, err = parseMode(rest[2])
			if err != nil {
				return err
			}
		}
		report, err := solution.RunFib(n, threads, mode)
		if err != nil {
			return err
		}
		return emit(report)
	case "deque":
		if len(rest) != 1 {
			return fmt.Errorf("использование: deque <operations>")
		}
		operations, err := parseUint(rest[0], "operations")
		if err != nil {
			return err
		}
		report, err := solution.RunDeque(operations)
		if err != nil {
			return err
		}
		return emit(report)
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
		report, err := solution.RunSteal(thieves, items)
		if err != nil {
			return err
		}
		return emit(report)
	case "stress":
		if len(rest) != 2 {
			return fmt.Errorf("использование: stress <n> <threads>")
		}
		n, err := parseFib(rest[0])
		if err != nil {
			return err
		}
		threads, err := parseThreads(rest[1])
		if err != nil {
			return err
		}
		report, err := solution.RunFib(n, threads, solution.ModeWorkStealing)
		if err != nil {
			return err
		}
		return emit(report)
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
			mode, err = parseMode(rest[2])
			if err != nil {
				return err
			}
		}
		report, err := solution.BenchmarkFib(n, threads, mode)
		if err != nil {
			return err
		}
		return emit(report)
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
