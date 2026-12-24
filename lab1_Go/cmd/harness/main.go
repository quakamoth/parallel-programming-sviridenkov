package main

import (
	"fmt"
	"math"
	"os"
	"strconv"

	"pp/lab/solution"
)

func usage() {
	fmt.Fprint(os.Stderr, `использование: harness <команда> [аргументы]

Работа №1 поддерживает:
  info
  counter <T> <N> <relaxed|seqcst> [--cas]
  litmus <N> <relaxed|seqcst>
  spsc <capacity> <items>
  bench-counter <T> <N> <ordering>
  bench-spsc <capacity> <items>
  capacity <N>
`)
}

func arg(rest []string, index int, what string, fallback uint64) (uint64, error) {
	if index >= len(rest) {
		return fallback, nil
	}
	value, err := strconv.ParseUint(rest[index], 10, 64)
	if err != nil {
		return 0, fmt.Errorf("аргумент %s: ожидалось целое число, получено %q", what, rest[index])
	}
	return value, nil
}

func run(args []string) error {
	if len(args) == 0 {
		usage()
		return fmt.Errorf("не указана команда")
	}
	command, rest := args[0], args[1:]

	switch command {
	case "info":
		fmt.Println(`{"lab":1,"language":"go","model":"sequentially_consistent","cache_line":64}`)

	case "counter":
		if len(rest) < 3 {
			usage()
			return fmt.Errorf("использование: counter <T> <N> <relaxed|seqcst> [--cas]")
		}
		threads, err := arg(rest, 0, "threads", 1)
		if err != nil {
			return err
		}
		if threads > math.MaxInt {
			return fmt.Errorf("аргумент threads: значение слишком велико: %d", threads)
		}
		n, err := arg(rest, 1, "n", 1)
		if err != nil {
			return err
		}
		order, err := solution.ParseOrdering(rest[2])
		if err != nil {
			return err
		}
		cas := false
		for _, item := range rest[3:] {
			if item == "--cas" {
				cas = true
			} else {
				return fmt.Errorf("неизвестный флаг: %s", item)
			}
		}

		total := solution.RunCounter(int(threads), n, cas)
		fmt.Printf(`{"total":%d,"expected":%d,"ordering":%q,"cas":%t}`+"\n",
			total, threads*n, orderingName(order), cas)

	case "litmus":
		if len(rest) < 2 {
			usage()
			return fmt.Errorf("использование: litmus <N> <relaxed|seqcst>")
		}
		iterations, err := arg(rest, 0, "n", 1)
		if err != nil {
			return err
		}
		order, err := solution.ParseOrdering(rest[1])
		if err != nil {
			return err
		}

		result := solution.RunLitmus(iterations, order)
		fmt.Printf(`{"iterations":%d,"both_zero":%d,"r1_only":%d,"r2_only":%d,"both_one":%d}`+"\n",
			result.Iterations, result.BothZero, result.R1Only, result.R2Only, result.BothOne)

	case "spsc":
		if len(rest) < 2 {
			usage()
			return fmt.Errorf("использование: spsc <capacity> <items>")
		}
		capacity, err := arg(rest, 0, "capacity", 1)
		if err != nil {
			return err
		}
		items, err := arg(rest, 1, "items", 0)
		if err != nil {
			return err
		}

		result := solution.RunSpsc(capacity, items)
		fmt.Printf(`{"popped":%d,"sum":%d,"ordered":%t,"capacity":%d,"seconds":%.6f}`+"\n",
			result.Popped, result.Sum, result.Ordered, result.Capacity, result.Seconds)

	case "bench-counter":
		if len(rest) < 3 {
			usage()
			return fmt.Errorf("использование: bench-counter <T> <N> <ordering>")
		}
		threads, err := arg(rest, 0, "threads", 1)
		if err != nil {
			return err
		}
		if threads > math.MaxInt {
			return fmt.Errorf("аргумент threads: значение слишком велико: %d", threads)
		}
		n, err := arg(rest, 1, "n", 1)
		if err != nil {
			return err
		}
		if _, err := solution.ParseOrdering(rest[2]); err != nil {
			return err
		}

		result := solution.BenchCounter(int(threads), n, false)
		fmt.Printf(`{"ops":%d,"seconds":%.6f,"ops_per_sec":%.2f}`+"\n",
			result.Ops, result.Seconds, result.OpsPerSec)

	case "bench-spsc":
		if len(rest) < 2 {
			usage()
			return fmt.Errorf("использование: bench-spsc <capacity> <items>")
		}
		capacity, err := arg(rest, 0, "capacity", 1)
		if err != nil {
			return err
		}
		items, err := arg(rest, 1, "items", 0)
		if err != nil {
			return err
		}

		result := solution.BenchSpsc(capacity, items)
		fmt.Printf(`{"items":%d,"seconds":%.6f,"items_per_sec":%.2f}`+"\n",
			result.Ops, result.Seconds, result.OpsPerSec)

	case "capacity":
		requested, err := arg(rest, 0, "capacity", 1)
		if err != nil {
			return err
		}
		queue := solution.NewSpscQueue[uint64](requested)
		fmt.Printf(`{"requested":%d,"capacity":%d}`+"\n", requested, queue.Capacity())

	default:
		usage()
		return fmt.Errorf("неизвестная команда: %s", command)
	}

	return nil
}

func orderingName(order solution.Ordering) string {
	if order == solution.Relaxed {
		return "relaxed"
	}
	return "seqcst"
}

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintf(os.Stderr, "ошибка: %v\n", err)
		os.Exit(2)
	}
}
