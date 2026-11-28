package main

import (
	"fmt"
	"os"
	"strconv"

	"pp/lab/solution"
)

func usage() {
	fmt.Fprint(os.Stderr, `Использование: harness <команда> [аргументы]

Работа №9 поддерживает команды:
  info
  sort <n> <threads> <seed> [merge|sample|sequential]
  dataset <n> <threads> <random|sorted|reversed|equal|few-unique> [merge|sample|sequential]
  stress <n> <threads> [merge|sample|sequential]
  bench <n> <threads> [merge|sample|sequential]
`)
}

func requireArgs(args []string, minimum, maximum int, usage string) error {
	if len(args) < minimum || len(args) > maximum {
		return fmt.Errorf("использование: harness %s", usage)
	}
	return nil
}

func parseSize(text, what string) (int, error) {
	value, err := strconv.ParseUint(text, 10, strconv.IntSize-1)
	if err != nil {
		return 0, fmt.Errorf("аргумент %s: ожидалось беззнаковое целое число, получено %q", what, text)
	}
	return int(value), nil
}

func parseSeed(text string) (uint64, error) {
	value, err := strconv.ParseUint(text, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("аргумент seed: ожидалось беззнаковое целое число, получено %q", text)
	}
	return value, nil
}

func optionalAlgorithm(args []string) (solution.Algorithm, error) {
	if len(args) == 0 {
		return solution.AlgorithmMerge, nil
	}
	return solution.ParseAlgorithm(args[0])
}

func printReport(report solution.SortReport) {
	fmt.Printf(
		"{\"sorted\":%t,\"checksum_ok\":%t,\"sum\":%d,\"expected_sum\":%d,\"xor\":%d,\"expected_xor\":%d}\n",
		report.Sorted,
		report.ChecksumOK,
		report.Actual.Sum,
		report.Expected.Sum,
		report.Actual.Xor,
		report.Expected.Xor,
	)
}

func run(args []string) error {
	if len(args) == 0 {
		usage()
		return fmt.Errorf("не указана команда")
	}
	command, rest := args[0], args[1:]

	switch command {
	case "info":
		if err := requireArgs(rest, 0, 0, "info"); err != nil {
			return err
		}
		fmt.Println(`{"lab":9,"language":"Go","algorithms":["merge","sample","sequential"]}`)

	case "sort":
		if err := requireArgs(rest, 3, 4, "sort <n> <threads> <seed> [алгоритм]"); err != nil {
			return err
		}
		n, err := parseSize(rest[0], "n")
		if err != nil {
			return err
		}
		threads, err := parseSize(rest[1], "threads")
		if err != nil {
			return err
		}
		seed, err := parseSeed(rest[2])
		if err != nil {
			return err
		}
		algorithm, err := optionalAlgorithm(rest[3:])
		if err != nil {
			return err
		}
		data := solution.GenerateDataset(n, solution.DatasetRandom, seed)
		report, err := solution.SortAndCheck(data, algorithm, threads)
		if err != nil {
			return err
		}
		printReport(report)

	case "dataset":
		if err := requireArgs(rest, 3, 4, "dataset <n> <threads> <набор> [алгоритм]"); err != nil {
			return err
		}
		n, err := parseSize(rest[0], "n")
		if err != nil {
			return err
		}
		threads, err := parseSize(rest[1], "threads")
		if err != nil {
			return err
		}
		dataset, err := solution.ParseDataset(rest[2])
		if err != nil {
			return err
		}
		algorithm, err := optionalAlgorithm(rest[3:])
		if err != nil {
			return err
		}
		data := solution.GenerateDataset(n, dataset, 777)
		report, err := solution.SortAndCheck(data, algorithm, threads)
		if err != nil {
			return err
		}
		printReport(report)

	case "stress":
		if err := requireArgs(rest, 2, 3, "stress <n> <threads> [алгоритм]"); err != nil {
			return err
		}
		n, err := parseSize(rest[0], "n")
		if err != nil {
			return err
		}
		threads, err := parseSize(rest[1], "threads")
		if err != nil {
			return err
		}
		algorithm, err := optionalAlgorithm(rest[2:])
		if err != nil {
			return err
		}
		data := solution.GenerateDataset(n, solution.DatasetRandom, 777)
		report, err := solution.SortAndCheck(data, algorithm, threads)
		if err != nil {
			return err
		}
		printReport(report)

	case "bench":
		if err := requireArgs(rest, 2, 3, "bench <n> <threads> [алгоритм]"); err != nil {
			return err
		}
		n, err := parseSize(rest[0], "n")
		if err != nil {
			return err
		}
		threads, err := parseSize(rest[1], "threads")
		if err != nil {
			return err
		}
		algorithm, err := optionalAlgorithm(rest[2:])
		if err != nil {
			return err
		}
		result, err := solution.Benchmark(n, threads, algorithm, 777, 5)
		if err != nil {
			return err
		}
		fmt.Printf(
			"{\"elements\":%d,\"seconds\":%.6f,\"elements_per_sec\":%.1f,\"sorted\":%t}\n",
			result.Elements,
			result.Seconds,
			result.ElementsPerSec,
			result.Sorted,
		)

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
