package main

import (
	"fmt"
	"os"
	"strconv"

	"pp/lab/solution"
)

func usage() {
	fmt.Fprint(os.Stderr, `использование: harness <команда> [аргументы]

Работа №2 поддерживает:
  info
  mutex <T> <N> [mutex|spin|std]
  trylock
  rwlock <R> <W> <N>
  rw-parallel <R> <hold_us>
  rw-nostarve <R> <duration_ms>
  stress <T> <N>
  bench <impl> <T> <N>
`)
}

func requireUint(rest []string, index int, what string) (uint64, error) {
	if index >= len(rest) {
		return 0, fmt.Errorf("отсутствует аргумент %s", what)
	}
	value, err := strconv.ParseUint(rest[index], 10, 64)
	if err != nil {
		return 0, fmt.Errorf("аргумент %s: ожидалось неотрицательное целое число, получено %q", what, rest[index])
	}
	return value, nil
}

func requireInt(rest []string, index int, what string) (int, error) {
	if index >= len(rest) {
		return 0, fmt.Errorf("отсутствует аргумент %s", what)
	}
	value, err := strconv.ParseUint(rest[index], 10, strconv.IntSize-1)
	if err != nil {
		return 0, fmt.Errorf("аргумент %s: ожидалось целое число в пределах int, получено %q", what, rest[index])
	}
	return int(value), nil
}

func parseImpl(text string) (solution.Impl, error) {
	switch text {
	case "mutex":
		return solution.ImplMutex, nil
	case "spin":
		return solution.ImplSpin, nil
	case "std":
		return solution.ImplStd, nil
	}
	return solution.ImplMutex, fmt.Errorf("ожидалось mutex|spin|std, получено: %s", text)
}

func run(args []string) (int, error) {
	if len(args) == 0 {
		usage()
		return 2, fmt.Errorf("не указана команда")
	}
	command, rest := args[0], args[1:]

	switch command {
	case "info":
		fmt.Println(`{"lab":2,"language":"go","waiting":"channels"}`)

	case "mutex", "stress":
		if len(rest) < 2 || len(rest) > 3 {
			usage()
			return 2, fmt.Errorf("использование: %s <T> <N> [mutex|spin|std]", command)
		}
		threads, err := requireInt(rest, 0, "threads")
		if err != nil {
			return 2, err
		}
		n, err := requireUint(rest, 1, "n")
		if err != nil {
			return 2, err
		}
		impl := solution.ImplMutex
		if len(rest) == 3 {
			impl, err = parseImpl(rest[2])
			if err != nil {
				return 2, err
			}
		}

		result := solution.RunMutex(impl, threads, n)
		fmt.Printf(`{"total":%d,"expected":%d,"max_inside":%d,"seconds":%.6f}`+"\n",
			result.Total, result.Expected, result.MaxInside, result.Seconds)

	case "trylock":
		if len(rest) != 0 {
			usage()
			return 2, fmt.Errorf("использование: trylock")
		}
		result := solution.RunTrylock()
		fmt.Printf(`{"ok":%t,"checks":%d}`+"\n", result.OK, result.Checks)
		if !result.OK {
			fmt.Fprintf(os.Stderr, "провалена проверка: %s\n", result.FailedAt)
			return 1, nil
		}

	case "rwlock":
		if len(rest) != 3 {
			usage()
			return 2, fmt.Errorf("использование: rwlock <R> <W> <N>")
		}
		readers, err := requireInt(rest, 0, "readers")
		if err != nil {
			return 2, err
		}
		writers, err := requireInt(rest, 1, "writers")
		if err != nil {
			return 2, err
		}
		n, err := requireUint(rest, 2, "n")
		if err != nil {
			return 2, err
		}

		result := solution.RunRwlock(readers, writers, n)
		fmt.Printf(`{"reads":%d,"writes":%d,"expected_writes":%d,"max_readers":%d,"max_writers":%d,"violations":%d}`+"\n",
			result.Reads, result.Writes, result.ExpectedWrites,
			result.MaxReaders, result.MaxWriters, result.Violations)

	case "rw-parallel":
		if len(rest) != 2 {
			usage()
			return 2, fmt.Errorf("использование: rw-parallel <R> <hold_us>")
		}
		readers, err := requireInt(rest, 0, "readers")
		if err != nil {
			return 2, err
		}
		holdUs, err := requireUint(rest, 1, "hold_us")
		if err != nil {
			return 2, err
		}

		result := solution.RunRwParallel(readers, holdUs)
		fmt.Printf(`{"max_concurrent_readers":%d}`+"\n", result.MaxConcurrentReaders)

	case "rw-nostarve":
		if len(rest) != 2 {
			usage()
			return 2, fmt.Errorf("использование: rw-nostarve <R> <duration_ms>")
		}
		readers, err := requireInt(rest, 0, "readers")
		if err != nil {
			return 2, err
		}
		durationMs, err := requireUint(rest, 1, "duration_ms")
		if err != nil {
			return 2, err
		}

		result := solution.RunRwNostarve(readers, durationMs)
		fmt.Printf(`{"writer_acquisitions":%d,"max_wait_ms":%.3f,"total_ms":%.3f}`+"\n",
			result.WriterAcquisitions, result.MaxWaitMs, result.TotalMs)

	case "bench":
		if len(rest) != 3 {
			usage()
			return 2, fmt.Errorf("использование: bench <impl> <T> <N>")
		}
		impl, err := parseImpl(rest[0])
		if err != nil {
			return 2, err
		}
		threads, err := requireInt(rest, 1, "threads")
		if err != nil {
			return 2, err
		}
		n, err := requireUint(rest, 2, "n")
		if err != nil {
			return 2, err
		}

		result := solution.RunBench(impl, threads, n)
		fmt.Printf(`{"ops":%d,"seconds":%.6f,"ops_per_sec":%.2f}`+"\n",
			result.Ops, result.Seconds, result.OpsPerSec)

	default:
		usage()
		return 2, fmt.Errorf("неизвестная команда: %s", command)
	}

	return 0, nil
}

func main() {
	code, err := run(os.Args[1:])
	if err != nil {
		fmt.Fprintf(os.Stderr, "ошибка: %v\n", err)
	}
	os.Exit(code)
}
