package main

import (
	"encoding/json"
	"fmt"
	"os"
	"strconv"

	"pp/lab/solution"
)

func usage() {
	fmt.Fprintln(os.Stderr, `использование: harness <команда> [аргументы]

Работа №4 поддерживает:
  info
  sum <W> <tasks>
  futures <W> <tasks>
  shutdown-wait <W> <tasks> <task_ms>
  shutdown-now <W> <tasks> <task_ms>
  reject <W>
  nested <W> <depth>
  stress <W> <tasks>
  bench <W> <tasks>`)
}

func parseInt(text, what string) (int, error) {
	value, err := strconv.Atoi(text)
	if err != nil {
		return 0, fmt.Errorf("аргумент %s: ожидалось число, получено %q", what, text)
	}
	return value, nil
}

func parseUint(text, what string) (uint64, error) {
	value, err := strconv.ParseUint(text, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("аргумент %s: ожидалось неотрицательное число, получено %q", what, text)
	}
	return value, nil
}

func printJSON(payload any) error {
	return json.NewEncoder(os.Stdout).Encode(payload)
}

func run(args []string) error {
	if len(args) == 0 {
		usage()
		return fmt.Errorf("не указана команда")
	}

	command, rest := args[0], args[1:]

	switch command {
	case "info":
		return printJSON(map[string]any{
			"lab":          4,
			"language":     "go",
			"cancellation": "context",
		})

	case "sum", "stress":
		if len(rest) < 2 {
			usage()
			return fmt.Errorf("использование: %s <W> <tasks>", command)
		}
		threads, err := parseInt(rest[0], "worker")
		if err != nil {
			return err
		}
		tasks, err := parseUint(rest[1], "tasks")
		if err != nil {
			return err
		}

		result := solution.RunSum(threads, tasks)
		return printJSON(map[string]any{
			"completed": result.Completed,
			"total":     result.Total,
			"expected":  result.Expected,
			"rejected":  result.Rejected,
		})

	case "futures":
		if len(rest) < 2 {
			usage()
			return fmt.Errorf("использование: futures <W> <tasks>")
		}
		threads, err := parseInt(rest[0], "worker")
		if err != nil {
			return err
		}
		tasks, err := parseUint(rest[1], "tasks")
		if err != nil {
			return err
		}

		result := solution.RunFutures(threads, tasks)
		return printJSON(map[string]any{
			"sum":       result.Sum,
			"expected":  result.Expected,
			"abandoned": result.Abandoned,
		})

	case "shutdown-wait", "shutdown-now":
		if len(rest) < 3 {
			usage()
			return fmt.Errorf("использование: %s <W> <tasks> <task_ms>", command)
		}
		threads, err := parseInt(rest[0], "worker")
		if err != nil {
			return err
		}
		tasks, err := parseUint(rest[1], "tasks")
		if err != nil {
			return err
		}
		taskMS, err := parseUint(rest[2], "task_ms")
		if err != nil {
			return err
		}

		result := solution.RunShutdown(threads, tasks, taskMS, command == "shutdown-wait")
		return printJSON(map[string]any{
			"submitted":  result.Submitted,
			"completed":  result.Completed,
			"elapsed_ms": result.ElapsedMS,
		})

	case "reject":
		if len(rest) < 1 {
			usage()
			return fmt.Errorf("использование: reject <W>")
		}
		threads, err := parseInt(rest[0], "worker")
		if err != nil {
			return err
		}

		result := solution.RunReject(threads)
		return printJSON(map[string]any{
			"accepted_before": result.AcceptedBefore,
			"accepted_after":  result.AcceptedAfter,
			"rejected":        result.Rejected,
		})

	case "nested":
		if len(rest) < 2 {
			usage()
			return fmt.Errorf("использование: nested <W> <depth>")
		}
		threads, err := parseInt(rest[0], "worker")
		if err != nil {
			return err
		}
		depth, err := parseUint(rest[1], "depth")
		if err != nil {
			return err
		}

		result, err := solution.RunNested(threads, depth)
		if err != nil {
			return err
		}
		return printJSON(map[string]any{
			"completed": result.Completed,
			"expected":  result.Expected,
		})

	case "bench":
		if len(rest) < 2 {
			usage()
			return fmt.Errorf("использование: bench <W> <tasks>")
		}
		threads, err := parseInt(rest[0], "worker")
		if err != nil {
			return err
		}
		tasks, err := parseUint(rest[1], "tasks")
		if err != nil {
			return err
		}

		result, err := solution.RunBench(threads, tasks)
		if err != nil {
			return err
		}
		return printJSON(map[string]any{
			"tasks":         result.Tasks,
			"seconds":       result.Seconds,
			"tasks_per_sec": result.TasksPerSec,
		})

	default:
		usage()
		return fmt.Errorf("неизвестная команда: %s", command)
	}
}

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintf(os.Stderr, "ошибка: %v\n", err)
		os.Exit(2)
	}
}
