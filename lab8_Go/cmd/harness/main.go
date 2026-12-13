package main

import (
	"encoding/json"
	"fmt"
	"io"
	"math"
	"os"
	"strconv"
	"strings"

	"pp/lab/solution"
)

type infoOutput struct {
	Lab      int      `json:"lab"`
	Language string   `json:"language"`
	Features []string `json:"features"`
}

type reduceOutput struct {
	Sum      uint64 `json:"sum"`
	Expected uint64 `json:"expected"`
	Elements int    `json:"elements"`
	Threads  int    `json:"threads"`
}

type floatOutput struct {
	Parallel        float64 `json:"parallel"`
	Sequential      float64 `json:"sequential"`
	Exact           float64 `json:"exact"`
	ParallelError   float64 `json:"parallel_error"`
	SequentialError float64 `json:"sequential_error"`
	Kahan           bool    `json:"kahan"`
}

type scanOutput struct {
	Checksum   uint64 `json:"checksum"`
	Expected   uint64 `json:"expected"`
	Mismatches int    `json:"mismatches"`
	Mode       string `json:"mode"`
}

type benchmarkOutput struct {
	Elements       int     `json:"elements"`
	Seconds        float64 `json:"seconds"`
	ElementsPerSec float64 `json:"elements_per_sec"`
}

func requireArity(args []string, minimum, maximum int, usage string) error {
	if len(args) < minimum || len(args) > maximum {
		return fmt.Errorf("использование: %s", usage)
	}
	return nil
}

func parseSize(text, what string) (int, error) {
	if text == "" || strings.IndexFunc(text, func(r rune) bool { return r < '0' || r > '9' }) >= 0 {
		return 0, fmt.Errorf("аргумент %s: ожидалось неотрицательное целое, получено %q", what, text)
	}
	value, err := strconv.ParseUint(text, 10, strconv.IntSize-1)
	if err != nil {
		return 0, fmt.Errorf("аргумент %s: слишком большое целое, получено %q", what, text)
	}
	return int(value), nil
}

func parseThreads(text string) (int, error) {
	threads, err := parseSize(text, "threads")
	if err != nil {
		return 0, err
	}
	if threads == 0 {
		return 0, fmt.Errorf("число потоков должно быть больше нуля")
	}
	return threads, nil
}

func parseScanMode(text string) (solution.ScanMode, error) {
	switch text {
	case "inclusive":
		return solution.Inclusive, nil
	case "exclusive":
		return solution.Exclusive, nil
	default:
		return solution.Inclusive, fmt.Errorf("режим scan: ожидалось inclusive или exclusive")
	}
}

func writeJSON(stdout io.Writer, value any) error {
	encoder := json.NewEncoder(stdout)
	encoder.SetEscapeHTML(false)
	return encoder.Encode(value)
}

func run(args []string, stdout io.Writer) error {
	if len(args) == 0 {
		return fmt.Errorf("не указана команда (попробуйте info)")
	}
	command, rest := args[0], args[1:]

	switch command {
	case "info":
		if err := requireArity(rest, 0, 0, "info"); err != nil {
			return err
		}
		return writeJSON(stdout, infoOutput{8, "go", []string{
			"reduce", "kahan", "scan-inclusive", "scan-exclusive", "stress", "benchmarks",
		}})

	case "reduce":
		if err := requireArity(rest, 2, 2, "reduce <n> <threads>"); err != nil {
			return err
		}
		n, err := parseSize(rest[0], "n")
		if err != nil {
			return err
		}
		threads, err := parseThreads(rest[1])
		if err != nil {
			return err
		}
		data := solution.MakeIntegerData(n)
		expected := solution.SequentialReduce(data)
		sum, err := solution.ReduceParallel(data, threads)
		if err != nil {
			return err
		}
		return writeJSON(stdout, reduceOutput{sum, expected, n, threads})

	case "reduce-float":
		if err := requireArity(rest, 2, 3, "reduce-float <n> <threads> [naive|kahan]"); err != nil {
			return err
		}
		n, err := parseSize(rest[0], "n")
		if err != nil {
			return err
		}
		threads, err := parseThreads(rest[1])
		if err != nil {
			return err
		}
		kahan := false
		if len(rest) == 3 {
			switch rest[2] {
			case "naive":
			case "kahan":
				kahan = true
			default:
				return fmt.Errorf("режим: ожидалось naive или kahan")
			}
		}
		data := solution.MakeFloatData(n)
		parallel, err := solution.ReduceParallelFloat(data, threads, kahan)
		if err != nil {
			return err
		}
		sequential := solution.SequentialReduceFloat(data)
		exact := solution.ExactFloatSum(n)
		return writeJSON(stdout, floatOutput{
			Parallel: parallel, Sequential: sequential, Exact: exact,
			ParallelError: math.Abs(parallel - exact), SequentialError: math.Abs(sequential - exact),
			Kahan: kahan,
		})

	case "scan", "stress":
		usage := "scan <n> <threads> [inclusive|exclusive]"
		maximum := 3
		if command == "stress" {
			usage = "stress <n> <threads>"
			maximum = 2
		}
		if err := requireArity(rest, 2, maximum, usage); err != nil {
			return err
		}
		n, err := parseSize(rest[0], "n")
		if err != nil {
			return err
		}
		threads, err := parseThreads(rest[1])
		if err != nil {
			return err
		}
		mode := solution.Inclusive
		if command == "scan" && len(rest) == 3 {
			mode, err = parseScanMode(rest[2])
			if err != nil {
				return err
			}
		}
		data := solution.MakeIntegerData(n)
		result, err := solution.ScanChecked(data, threads, mode)
		if err != nil {
			return err
		}
		return writeJSON(stdout, scanOutput{result.Checksum, result.Expected, result.Mismatches, mode.String()})

	case "bench-reduce":
		if err := requireArity(rest, 2, 2, "bench-reduce <n> <threads>"); err != nil {
			return err
		}
		n, err := parseSize(rest[0], "n")
		if err != nil {
			return err
		}
		threads, err := parseThreads(rest[1])
		if err != nil {
			return err
		}
		data := solution.MakeIntegerData(n)
		result, err := solution.BenchmarkReduce(data, threads)
		if err != nil {
			return err
		}
		return writeJSON(stdout, benchmarkOutput{n, result.Seconds, result.ElementsPerSec})

	case "bench-scan":
		if err := requireArity(rest, 2, 2, "bench-scan <n> <threads>"); err != nil {
			return err
		}
		n, err := parseSize(rest[0], "n")
		if err != nil {
			return err
		}
		threads, err := parseThreads(rest[1])
		if err != nil {
			return err
		}
		data := solution.MakeIntegerData(n)
		result, err := solution.BenchmarkScan(data, threads)
		if err != nil {
			return err
		}
		return writeJSON(stdout, benchmarkOutput{n, result.Seconds, result.ElementsPerSec})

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
