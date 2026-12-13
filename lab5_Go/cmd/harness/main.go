package main

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strconv"

	"pp/lab/solution"
)

func usage() {
	fmt.Fprintln(os.Stderr, `использование: harness <команда> [аргументы]

Работа №5 поддерживает:
  info
  stack <T> <ops> [naive]
  aba <naive|guarded>
  drain <items>
  stress <T> <ops>
  bench <T> <ops> [naive]`)
}

func parseInt(text, what string) (int, error) {
	value, err := strconv.Atoi(text)
	if err != nil {
		return 0, fmt.Errorf("аргумент %s: ожидалось число, получено %q", what, text)
	}
	return value, nil
}

func parseThreads(text string) (int, error) {
	threads, err := parseInt(text, "threads")
	if err != nil {
		return 0, err
	}
	if threads < 1 || threads > solution.MaxThreads {
		return 0, fmt.Errorf("аргумент threads: ожидалось число от 1 до %d, получено %d",
			solution.MaxThreads, threads)
	}
	return threads, nil
}

func parseUint(text, what string) (uint64, error) {
	value, err := strconv.ParseUint(text, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("аргумент %s: ожидалось неотрицательное число, получено %q", what, text)
	}
	return value, nil
}

func parseNaive(rest []string) (bool, error) {
	if len(rest) > 3 {
		return false, fmt.Errorf("лишние аргументы команды")
	}
	if len(rest) == 2 {
		return false, nil
	}
	if rest[2] == "naive" {
		return true, nil
	}
	return false, fmt.Errorf("режим %q: ожидалось naive", rest[2])
}

func parseStackArgs(rest []string, usageMsg string) (int, uint64, bool, error) {
	if len(rest) < 2 {
		usage()
		return 0, 0, false, fmt.Errorf("%s", usageMsg)
	}
	threads, err := parseThreads(rest[0])
	if err != nil {
		return 0, 0, false, err
	}
	ops, err := parseUint(rest[1], "ops")
	if err != nil {
		return 0, 0, false, err
	}
	naive, err := parseNaive(rest)
	if err != nil {
		return 0, 0, false, err
	}
	return threads, ops, naive, nil
}

func printJSON(writer io.Writer, payload any) error {
	return json.NewEncoder(writer).Encode(payload)
}

func run(args []string, stdout io.Writer) error {
	if len(args) == 0 {
		usage()
		return fmt.Errorf("не указана команда")
	}

	command, rest := args[0], args[1:]

	switch command {
	case "info":
		if len(rest) != 0 {
			return fmt.Errorf("команда info не принимает аргументов")
		}
		return printJSON(stdout, map[string]any{
			"lab":         5,
			"language":    "go",
			"reclamation": "gc",
		})

	case "stack", "stress":
		threads, ops, naive, err := parseStackArgs(rest, fmt.Sprintf("использование: %s <T> <ops> [naive]", command))
		if err != nil {
			return err
		}

		result := solution.RunStack(threads, ops, naive)
		return printJSON(stdout, map[string]any{
			"pushed":        result.Pushed,
			"popped":        result.Popped,
			"push_sum":      result.PushSum,
			"pop_sum":       result.PopSum,
			"remaining_sum": result.RemainingSum,
			"allocated":     result.Allocated,
			"freed":         result.Freed,
		})

	case "aba":
		if len(rest) != 1 {
			usage()
			return fmt.Errorf("использование: aba <naive|guarded>")
		}
		mode := rest[0]
		if mode != "naive" && mode != "guarded" {
			usage()
			return fmt.Errorf("режим %q: ожидалось naive или guarded", mode)
		}

		result := solution.RunAba(mode)
		return printJSON(stdout, map[string]any{
			"mode":          result.Mode,
			"reproduced":    result.Reproduced,
			"pushed_sum":    result.PushedSum,
			"popped_sum":    result.PoppedSum,
			"remaining_sum": result.RemainingSum,
		})

	case "drain":
		if len(rest) != 1 {
			usage()
			return fmt.Errorf("использование: drain <items>")
		}
		items, err := parseUint(rest[0], "items")
		if err != nil {
			return err
		}

		result := solution.RunDrain(items)
		return printJSON(stdout, map[string]any{
			"popped":           result.Popped,
			"lifo":             result.LIFO,
			"empty_pop_failed": result.EmptyPopFailed,
		})

	case "bench":
		threads, ops, naive, err := parseStackArgs(rest, "использование: bench <T> <ops> [naive]")
		if err != nil {
			return err
		}

		result := solution.RunBench(threads, ops, naive)
		return printJSON(stdout, map[string]any{
			"operations":  result.Operations,
			"seconds":     result.Seconds,
			"ops_per_sec": result.OpsPerSec,
		})

	default:
		usage()
		return fmt.Errorf("неизвестная команда: %s", command)
	}
}

func main() {
	if err := run(os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintf(os.Stderr, "ошибка: %v\n", err)
		os.Exit(2)
	}
}
