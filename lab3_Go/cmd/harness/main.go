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

Работа №3 поддерживает:
  info
  semaphore <T> <permits> <N>
  queue <P> <C> <items> <capacity>
  barrier <T> <rounds>
  latch <T>
  notify-storm <C> <items>
  stress <T> <N>
  bench-queue <P> <C> <items> <capacity>`)
}

func parseInt(text, what string) (int, error) {
	value, err := strconv.Atoi(text)
	if err != nil || value < 0 {
		return 0, fmt.Errorf("аргумент %s: ожидалось неотрицательное целое число, получено %q", what, text)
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
	encoder := json.NewEncoder(os.Stdout)
	return encoder.Encode(payload)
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
			"lab":      3,
			"language": "go",
			"waiting":  "channel_close",
		})

	case "semaphore":
		if len(rest) < 3 {
			usage()
			return fmt.Errorf("использование: semaphore <T> <permits> <N>")
		}
		threads, err := parseInt(rest[0], "threads")
		if err != nil {
			return err
		}
		permits, err := parseUint(rest[1], "permits")
		if err != nil {
			return err
		}
		n, err := parseUint(rest[2], "n")
		if err != nil {
			return err
		}

		result := solution.RunSemaphore(threads, uint32(permits), n)
		return printJSON(map[string]any{
			"total":      result.Total,
			"expected":   result.Expected,
			"max_inside": result.MaxInside,
			"permits":    result.Permits,
		})

	case "queue", "stress":
		producers, consumers, items, capacity := 0, 0, uint64(0), 16

		if command == "stress" {
			if len(rest) < 2 {
				usage()
				return fmt.Errorf("использование: stress <T> <N>")
			}
			threads, err := parseInt(rest[0], "threads")
			if err != nil {
				return err
			}
			items, err = parseUint(rest[1], "items")
			if err != nil {
				return err
			}
			producers, consumers = threads, threads
		} else {
			if len(rest) < 4 {
				usage()
				return fmt.Errorf("использование: queue <P> <C> <items> <capacity>")
			}
			var err error
			if producers, err = parseInt(rest[0], "producers"); err != nil {
				return err
			}
			if consumers, err = parseInt(rest[1], "consumers"); err != nil {
				return err
			}
			if items, err = parseUint(rest[2], "items"); err != nil {
				return err
			}
			if capacity, err = parseInt(rest[3], "capacity"); err != nil {
				return err
			}
		}

		result := solution.RunQueue(producers, consumers, items, capacity)
		return printJSON(map[string]any{
			"produced":     result.Produced,
			"consumed":     result.Consumed,
			"sum":          result.Sum,
			"expected_sum": result.ExpectedSum,
		})

	case "barrier":
		if len(rest) < 2 {
			usage()
			return fmt.Errorf("использование: barrier <T> <rounds>")
		}
		threads, err := parseInt(rest[0], "threads")
		if err != nil {
			return err
		}
		rounds, err := parseUint(rest[1], "rounds")
		if err != nil {
			return err
		}

		result := solution.RunBarrier(threads, rounds)
		return printJSON(map[string]any{
			"leaders":          result.Leaders,
			"violations":       result.Violations,
			"rounds":           result.Rounds,
			"threads":          result.Threads,
			"expected_leaders": result.ExpectedLeaders,
		})

	case "latch":
		if len(rest) < 1 {
			usage()
			return fmt.Errorf("использование: latch <T>")
		}
		threads, err := parseInt(rest[0], "threads")
		if err != nil {
			return err
		}

		result := solution.RunLatch(threads)
		return printJSON(map[string]any{
			"threads":   result.Threads,
			"completed": result.Completed,
			"premature": result.Premature,
		})

	case "notify-storm":
		if len(rest) < 2 {
			usage()
			return fmt.Errorf("использование: notify-storm <C> <items>")
		}
		consumers, err := parseInt(rest[0], "consumers")
		if err != nil {
			return err
		}
		items, err := parseUint(rest[1], "items")
		if err != nil {
			return err
		}

		result := solution.RunNotifyStorm(consumers, items)
		return printJSON(map[string]any{
			"consumed":      result.Consumed,
			"expected":      result.Expected,
			"notifications": result.Notifications,
		})

	case "bench-queue":
		if len(rest) < 4 {
			usage()
			return fmt.Errorf("использование: bench-queue <P> <C> <items> <capacity>")
		}
		producers, err := parseInt(rest[0], "producers")
		if err != nil {
			return err
		}
		consumers, err := parseInt(rest[1], "consumers")
		if err != nil {
			return err
		}
		items, err := parseUint(rest[2], "items")
		if err != nil {
			return err
		}
		capacity, err := parseInt(rest[3], "capacity")
		if err != nil {
			return err
		}

		result := solution.RunBenchQueue(producers, consumers, items, capacity)
		return printJSON(map[string]any{
			"items":         result.Items,
			"seconds":       result.Seconds,
			"items_per_sec": result.ItemsPerSec,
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
