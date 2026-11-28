package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strconv"

	"pp/lab/solution"
)

func usage() {
	fmt.Fprint(os.Stderr, `Использование: harness <команда> [аргументы]
  info
  queue <P> <C> <items> <capacity>
  bounds <requested>
  fifo <items> <capacity>
  stress <P> <C> <items>
  bench <mpmc|mutex|channel> <P> <C> <items> <cap>
`)
}

func parseUint(text, what string) (uint64, error) {
	value, err := strconv.ParseUint(text, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("аргумент %s: ожидалось целое число, получено %q", what, text)
	}
	return value, nil
}

func parseNumbers(args []string, names ...string) ([]uint64, error) {
	if len(args) != len(names) {
		return nil, errors.New("неверное число аргументов")
	}
	values := make([]uint64, len(names))
	for index, name := range names {
		value, err := parseUint(args[index], name)
		if err != nil {
			return nil, err
		}
		values[index] = value
	}
	return values, nil
}

func printJSON(value any) error {
	return json.NewEncoder(os.Stdout).Encode(value)
}

func run(args []string) error {
	if len(args) == 0 {
		usage()
		return errors.New("не указана команда")
	}
	command, rest := args[0], args[1:]

	switch command {
	case "info":
		if len(rest) != 0 {
			return errors.New("использование: info")
		}
		return printJSON(struct {
			Lab       int    `json:"lab"`
			Language  string `json:"language"`
			Algorithm string `json:"algorithm"`
		}{Lab: 6, Language: "go", Algorithm: "vyukov-mpmc"})

	case "queue":
		if len(rest) != 4 {
			return errors.New("использование: queue <P> <C> <items> <capacity>")
		}
		values, err := parseNumbers(rest, "P", "C", "items", "capacity")
		if err != nil {
			return err
		}
		result, err := solution.RunQueue(values[0], values[1], values[2], values[3])
		if err != nil {
			return err
		}
		return printJSON(result)

	case "bounds":
		if len(rest) != 1 {
			return errors.New("использование: bounds <requested>")
		}
		requested, err := parseUint(rest[0], "requested")
		if err != nil {
			return err
		}
		result, err := solution.RunBounds(requested)
		if err != nil {
			return err
		}
		return printJSON(result)

	case "fifo":
		if len(rest) != 2 {
			return errors.New("использование: fifo <items> <capacity>")
		}
		values, err := parseNumbers(rest, "items", "capacity")
		if err != nil {
			return err
		}
		result, err := solution.RunFifo(values[0], values[1])
		if err != nil {
			return err
		}
		return printJSON(result)

	case "stress":
		if len(rest) != 3 {
			return errors.New("использование: stress <P> <C> <items>")
		}
		values, err := parseNumbers(rest, "P", "C", "items")
		if err != nil {
			return err
		}
		result, err := solution.RunStress(values[0], values[1], values[2])
		if err != nil {
			return err
		}
		return printJSON(result)

	case "bench":
		if len(rest) != 5 {
			return errors.New("использование: bench <mpmc|mutex|channel> <P> <C> <items> <cap>")
		}
		values, err := parseNumbers(rest[1:], "P", "C", "items", "cap")
		if err != nil {
			return err
		}
		result, err := solution.RunBench(rest[0], values[0], values[1], values[2], values[3])
		if err != nil {
			return err
		}
		return printJSON(result)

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
