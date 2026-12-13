package main

import (
	"fmt"
	"os"
	"strconv"

	"pp/lab/solution"
)

func usage() {
	fmt.Fprint(os.Stderr, `Использование: harness <команда> [аргументы]
  info
  sort <n> <threads> <seed> [merge|sample|sequential]
  dataset <n> <threads> <random|sorted|reversed|equal|few-unique> [merge|sample|sequential]
  stress <n> <threads> [merge|sample|sequential]
  bench <n> <threads> [merge|sample|sequential]
`)
}

func need(args []string, lo, hi int, u string) error {
	if len(args) < lo || len(args) > hi {
		return fmt.Errorf("использование: harness %s", u)
	}
	return nil
}

func parseSize(text, what string) (int, error) {
	v, err := strconv.ParseUint(text, 10, strconv.IntSize-1)
	if err != nil {
		return 0, fmt.Errorf("аргумент %s: ожидалось целое число, получено %q", what, text)
	}
	return int(v), nil
}

func parseAlg(args []string) (solution.Algorithm, error) {
	if len(args) == 0 {
		return solution.AlgorithmMerge, nil
	}
	return solution.ParseAlgorithm(args[0])
}

func runSort(data []uint64, alg solution.Algorithm, threads int) error {
	r, err := solution.SortAndCheck(data, alg, threads)
	if err != nil {
		return err
	}
	fmt.Printf(
		"{\"sorted\":%t,\"checksum_ok\":%t,\"sum\":%d,\"expected_sum\":%d,\"xor\":%d,\"expected_xor\":%d}\n",
		r.Sorted, r.ChecksumOK, r.Actual.Sum, r.Expected.Sum, r.Actual.Xor, r.Expected.Xor,
	)
	return nil
}

func run(args []string) error {
	if len(args) == 0 {
		usage()
		return fmt.Errorf("не указана команда")
	}
	cmd, rest := args[0], args[1:]
	if cmd == "info" {
		if err := need(rest, 0, 0, "info"); err != nil {
			return err
		}
		fmt.Println(`{"lab":9,"language":"Go","algorithms":["merge","sample","sequential"]}`)
		return nil
	}

	switch cmd {
	case "sort", "dataset", "stress", "bench":
	default:
		usage()
		return fmt.Errorf("неизвестная команда: %s", cmd)
	}

	lo, hi, u := 2, 3, cmd+" <n> <threads> [алгоритм]"
	if cmd == "sort" {
		lo, hi, u = 3, 4, "sort <n> <threads> <seed> [алгоритм]"
	} else if cmd == "dataset" {
		lo, hi, u = 3, 4, "dataset <n> <threads> <набор> [алгоритм]"
	}
	if err := need(rest, lo, hi, u); err != nil {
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
	alg, err := parseAlg(rest[lo:])
	if err != nil {
		return err
	}

	switch cmd {
	case "sort":
		seed, err := strconv.ParseUint(rest[2], 10, 64)
		if err != nil {
			return fmt.Errorf("аргумент seed: ожидалось целое число, получено %q", rest[2])
		}
		return runSort(solution.GenerateDataset(n, solution.DatasetRandom, seed), alg, threads)
	case "dataset":
		ds, err := solution.ParseDataset(rest[2])
		if err != nil {
			return err
		}
		return runSort(solution.GenerateDataset(n, ds, 777), alg, threads)
	case "stress":
		return runSort(solution.GenerateDataset(n, solution.DatasetRandom, 777), alg, threads)
	default:
		r, err := solution.Benchmark(n, threads, alg, 777, 5)
		if err != nil {
			return err
		}
		fmt.Printf(
			"{\"elements\":%d,\"seconds\":%.6f,\"elements_per_sec\":%.1f,\"sorted\":%t}\n",
			r.Elements, r.Seconds, r.ElementsPerSec, r.Sorted,
		)
		return nil
	}
}

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintf(os.Stderr, "ошибка: %v\n", err)
		os.Exit(2)
	}
}
