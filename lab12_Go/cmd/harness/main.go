package main

import (
	"encoding/json"
	"fmt"
	"os"
	"strconv"

	"pp/lab/solution"
)

func usage() {
	fmt.Fprint(os.Stderr, `Использование: harness <команда> [аргументы]
  info
  channel <cap> <items> <senders> <receivers>
  pipeline <items> <stages> <cap>
  cancel <stages> <hold_ms>
  scope <children> [fail]
  stress <items> <stages>
  bench <items> <stages> <cap>
`)
}

func parseUint(text, what string) (uint64, error) {
	value, err := strconv.ParseUint(text, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("аргумент %s: ожидалось целое неотрицательное число, получено %q", what, text)
	}
	return value, nil
}

func parseInt(text, what string) (int, error) {
	value, err := parseUint(text, what)
	if err != nil {
		return 0, err
	}
	maxInt := uint64(^uint(0) >> 1)
	if value > maxInt {
		return 0, fmt.Errorf("аргумент %s слишком велик", what)
	}
	return int(value), nil
}

func emit(value any) error {
	if err := json.NewEncoder(os.Stdout).Encode(value); err != nil {
		return fmt.Errorf("не удалось напечатать JSON: %w", err)
	}
	return nil
}

func run(args []string) error {
	if len(args) == 0 {
		usage()
		return fmt.Errorf("не указана команда")
	}
	command, rest := args[0], args[1:]

	switch command {
	case "info":
		if len(rest) != 0 {
			return fmt.Errorf("использование: info")
		}
		fmt.Println(`{"lab":12,"language":"Go","cancellation":"context.Context"}`)
	case "channel":
		if len(rest) != 4 {
			return fmt.Errorf("использование: channel <cap> <items> <senders> <receivers>")
		}
		capVal, err := parseInt(rest[0], "cap")
		if err != nil {
			return err
		}
		items, err := parseUint(rest[1], "items")
		if err != nil {
			return err
		}
		senders, err := parseInt(rest[2], "senders")
		if err != nil {
			return err
		}
		receivers, err := parseInt(rest[3], "receivers")
		if err != nil {
			return err
		}
		rep, err := solution.RunChannelScenario(capVal, items, senders, receivers)
		if err != nil {
			return err
		}
		return emit(rep)
	case "pipeline":
		if len(rest) != 3 {
			return fmt.Errorf("использование: pipeline <items> <stages> <cap>")
		}
		items, err := parseUint(rest[0], "items")
		if err != nil {
			return err
		}
		stages, err := parseInt(rest[1], "stages")
		if err != nil {
			return err
		}
		capVal, err := parseInt(rest[2], "cap")
		if err != nil {
			return err
		}
		rep, err := solution.RunPipelineScenario(items, stages, capVal)
		if err != nil {
			return err
		}
		return emit(rep)
	case "cancel":
		if len(rest) != 2 {
			return fmt.Errorf("использование: cancel <stages> <hold_ms>")
		}
		stages, err := parseInt(rest[0], "stages")
		if err != nil {
			return err
		}
		holdMs, err := parseInt(rest[1], "hold_ms")
		if err != nil {
			return err
		}
		rep, err := solution.RunCancelScenario(stages, holdMs)
		if err != nil {
			return err
		}
		return emit(rep)
	case "scope":
		if len(rest) != 1 && len(rest) != 2 {
			return fmt.Errorf("использование: scope <children> [fail]")
		}
		children, err := parseInt(rest[0], "children")
		if err != nil {
			return err
		}
		fail := false
		if len(rest) == 2 {
			if rest[1] != "fail" {
				return fmt.Errorf("ожидался необязательный флаг fail")
			}
			fail = true
		}
		rep, err := solution.RunScopeScenario(children, fail)
		if err != nil {
			return err
		}
		return emit(rep)
	case "stress":
		if len(rest) != 2 {
			return fmt.Errorf("использование: stress <items> <stages>")
		}
		items, err := parseUint(rest[0], "items")
		if err != nil {
			return err
		}
		stages, err := parseInt(rest[1], "stages")
		if err != nil {
			return err
		}
		rep, err := solution.RunPipelineScenario(items, stages, 8)
		if err != nil {
			return err
		}
		return emit(rep)
	case "bench":
		if len(rest) != 3 {
			return fmt.Errorf("использование: bench <items> <stages> <cap>")
		}
		items, err := parseUint(rest[0], "items")
		if err != nil {
			return err
		}
		stages, err := parseInt(rest[1], "stages")
		if err != nil {
			return err
		}
		capVal, err := parseInt(rest[2], "cap")
		if err != nil {
			return err
		}
		rep, err := solution.RunBenchScenario(items, stages, capVal)
		if err != nil {
			return err
		}
		return emit(rep)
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
