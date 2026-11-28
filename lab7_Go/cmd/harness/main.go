package main

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strconv"

	"pp/lab/solution"
)

type infoOutput struct {
	Lab       int      `json:"lab"`
	Language  string   `json:"language"`
	Schedules []string `json:"schedules"`
}

type mapOutput struct {
	Checksum uint64  `json:"checksum"`
	Expected uint64  `json:"expected"`
	Elements int     `json:"elements"`
	Threads  int     `json:"threads"`
	MaxItems uint64  `json:"max_items"`
	MinItems uint64  `json:"min_items"`
	Schedule string  `json:"schedule"`
	Seconds  float64 `json:"seconds"`
}

type referenceOutput struct {
	Elements int    `json:"elements"`
	Checksum uint64 `json:"checksum"`
	Skew     bool   `json:"skew"`
}

type speedupOutput struct {
	OneThreadSec   float64 `json:"one_thread_sec"`
	ManyThreadsSec float64 `json:"many_threads_sec"`
	Speedup        float64 `json:"speedup"`
	ChecksumsMatch bool    `json:"checksums_match"`
}

type benchOutput struct {
	Elements       int     `json:"elements"`
	Seconds        float64 `json:"seconds"`
	ElementsPerSec float64 `json:"elements_per_sec"`
}

func writeJSON(stdout io.Writer, value any) error {
	data, err := json.Marshal(value)
	if err != nil {
		return err
	}
	data = append(data, '\n')
	_, err = stdout.Write(data)
	return err
}

func requireArgs(args []string, min, max int, usage string) error {
	if len(args) < min || len(args) > max {
		return fmt.Errorf("использование: harness %s", usage)
	}
	return nil
}

func parseSize(text string) (int, error) {
	value, err := strconv.ParseUint(text, 10, 64)
	if err != nil || value > uint64(^uint(0)>>1) {
		return 0, fmt.Errorf("ожидалось неотрицательное целое число: %s", text)
	}
	return int(value), nil
}

func printMap(stdout io.Writer, args []string, skew, stress bool) error {
	maxArgs := 4
	usage := "map <n> <threads> [стратегия]"
	if skew {
		usage = "skew <n> <threads> [стратегия]"
	}
	if stress {
		maxArgs = 3
		usage = "stress <n> <threads>"
	}
	if err := requireArgs(args, 3, maxArgs, usage); err != nil {
		return err
	}
	n, err := parseSize(args[1])
	if err != nil {
		return err
	}
	threads, err := parseSize(args[2])
	if err != nil {
		return err
	}
	schedule := solution.Static
	if !stress && len(args) == 4 {
		schedule, err = solution.ParseSchedule(args[3])
		if err != nil {
			return err
		}
	}
	result, err := solution.ParallelMap(n, threads, schedule, skew)
	if err != nil {
		return err
	}
	expected, err := solution.ReferenceChecksum(n, skew)
	if err != nil {
		return err
	}
	return writeJSON(stdout, mapOutput{
		Checksum: result.Checksum, Expected: expected, Elements: n, Threads: threads,
		MaxItems: result.MaxItems, MinItems: result.MinItems,
		Schedule: schedule.String(), Seconds: result.Seconds,
	})
}

func run(args []string, stdout io.Writer) error {
	if len(args) == 0 {
		return fmt.Errorf("команда не указана; см. info")
	}
	command, rest := args[0], args[1:]
	switch command {
	case "info":
		if err := requireArgs(args, 1, 1, "info"); err != nil {
			return err
		}
		return writeJSON(stdout, infoOutput{7, "go", []string{"static", "dynamic", "guided"}})
	case "map":
		return printMap(stdout, args, false, false)
	case "skew":
		return printMap(stdout, args, true, false)
	case "stress":
		return printMap(stdout, args, false, true)
	case "reference":
		if err := requireArgs(args, 2, 3, "reference <n> [skew]"); err != nil {
			return err
		}
		n, err := parseSize(rest[0])
		if err != nil {
			return err
		}
		skew := false
		if len(rest) == 2 {
			if rest[1] != "skew" {
				return fmt.Errorf("третий аргумент reference: skew")
			}
			skew = true
		}
		checksum, err := solution.ReferenceChecksum(n, skew)
		if err != nil {
			return err
		}
		return writeJSON(stdout, referenceOutput{n, checksum, skew})
	case "speedup":
		if err := requireArgs(args, 3, 3, "speedup <n> <threads>"); err != nil {
			return err
		}
		n, err := parseSize(rest[0])
		if err != nil {
			return err
		}
		threads, err := parseSize(rest[1])
		if err != nil {
			return err
		}
		if threads == 0 {
			return fmt.Errorf("число потоков должно быть больше нуля")
		}
		one, err := solution.MeasureMedian(n, 1, solution.Static, false, 5)
		if err != nil {
			return err
		}
		many, err := solution.MeasureMedian(n, threads, solution.Static, false, 5)
		if err != nil {
			return err
		}
		speedup := 0.0
		if one.Seconds > 0 && many.Seconds > 0 {
			speedup = one.Seconds / many.Seconds
		}
		return writeJSON(stdout, speedupOutput{one.Seconds, many.Seconds, speedup, one.Checksum == many.Checksum})
	case "bench":
		if err := requireArgs(args, 3, 4, "bench <n> <threads> [стратегия]"); err != nil {
			return err
		}
		n, err := parseSize(rest[0])
		if err != nil {
			return err
		}
		threads, err := parseSize(rest[1])
		if err != nil {
			return err
		}
		schedule := solution.Static
		if len(rest) == 3 {
			schedule, err = solution.ParseSchedule(rest[2])
			if err != nil {
				return err
			}
		}
		measured, err := solution.MeasureMedian(n, threads, schedule, false, 5)
		if err != nil {
			return err
		}
		expected, err := solution.ReferenceChecksum(n, false)
		if err != nil {
			return err
		}
		if measured.Checksum != expected {
			return fmt.Errorf("bench: checksum не совпал с эталоном")
		}
		rate := 0.0
		if measured.Seconds > 0 {
			rate = float64(n) / measured.Seconds
		}
		return writeJSON(stdout, benchOutput{n, measured.Seconds, rate})
	default:
		return fmt.Errorf("неизвестная команда: %s", command)
	}
}

func main() {
	if err := run(os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintf(os.Stderr, "ошибка: %v\n", err)
		os.Exit(2)
	}
}
