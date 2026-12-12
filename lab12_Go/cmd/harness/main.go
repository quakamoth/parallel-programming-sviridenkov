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
	v, err := strconv.ParseUint(text, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("аргумент %s: ожидалось целое число, получено %q", what, text)
	}
	return v, nil
}

func parseInt(text, what string) (int, error) {
	v, err := parseUint(text, what)
	if err != nil {
		return 0, err
	}
	if v > uint64(^uint(0)>>1) {
		return 0, fmt.Errorf("аргумент %s слишком велик", what)
	}
	return int(v), nil
}

func emit(v any) error {
	return json.NewEncoder(os.Stdout).Encode(v)
}

func run(args []string) error {
	if len(args) == 0 {
		usage()
		return fmt.Errorf("не указана команда")
	}
	cmd, rest := args[0], args[1:]

	switch cmd {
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
		r, err := solution.CheckChannel(capVal, items, senders, receivers)
		if err != nil {
			return err
		}
		return emit(struct {
			Sent                   uint64 `json:"sent"`
			Received               uint64 `json:"received"`
			Sum                    uint64 `json:"sum"`
			ExpectedSum            uint64 `json:"expected_sum"`
			Xor                    uint64 `json:"xor"`
			ExpectedXor            uint64 `json:"expected_xor"`
			SendBlocks             int    `json:"send_blocks"`
			SendAfterCloseRefused  bool   `json:"send_after_close_refused"`
			ReceiveAfterCloseDrain bool   `json:"receive_after_close_drains"`
		}{r.Sent, r.Received, r.Sum, r.ExpectedSum, r.Xor, r.ExpectedXor, r.SendBlocks, r.SendAfterCloseRefused, r.ReceiveAfterCloseDrain})
	case "pipeline", "stress":
		var items uint64
		var stages, capVal int
		var err error
		if cmd == "stress" {
			if len(rest) != 2 {
				return fmt.Errorf("использование: stress <items> <stages>")
			}
			capVal = 8
		} else {
			if len(rest) != 3 {
				return fmt.Errorf("использование: pipeline <items> <stages> <cap>")
			}
			if capVal, err = parseInt(rest[2], "cap"); err != nil {
				return err
			}
		}
		if items, err = parseUint(rest[0], "items"); err != nil {
			return err
		}
		if stages, err = parseInt(rest[1], "stages"); err != nil {
			return err
		}
		r, err := solution.RunPipeline(items, stages, capVal)
		if err != nil {
			return err
		}
		return emit(struct {
			Items    uint64 `json:"items"`
			Stages   int    `json:"stages"`
			Checksum uint64 `json:"checksum"`
			Expected uint64 `json:"expected"`
			Received uint64 `json:"received"`
		}{r.Items, r.Stages, r.Checksum, r.Expected, r.Received})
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
		r, err := solution.RunCancel(stages, holdMs)
		if err != nil {
			return err
		}
		return emit(struct {
			ElapsedMs float64 `json:"elapsed_ms"`
			Processed uint64  `json:"processed"`
			Spawned   int     `json:"spawned"`
			Completed int     `json:"completed"`
			AllJoined bool    `json:"all_joined"`
		}{r.ElapsedMs, r.Processed, r.Spawned, r.Completed, r.AllJoined})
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
				return fmt.Errorf("ожидался флаг fail")
			}
			fail = true
		}
		r, err := solution.CheckScope(children, fail)
		if err != nil {
			return err
		}
		return emit(struct {
			Spawned         int    `json:"spawned"`
			Completed       int    `json:"completed"`
			ErrorPropagated bool   `json:"error_propagated"`
			Message         string `json:"message"`
		}{r.Spawned, r.Completed, r.ErrorPropagated, r.Message})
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
		r, err := solution.BenchPipeline(items, stages, capVal)
		if err != nil {
			return err
		}
		return emit(struct {
			Items       uint64  `json:"items"`
			Seconds     float64 `json:"seconds"`
			ItemsPerSec float64 `json:"items_per_sec"`
			Correct     bool    `json:"correct"`
		}{r.Items, r.Seconds, r.ItemsPerSec, r.Correct})
	default:
		usage()
		return fmt.Errorf("неизвестная команда: %s", cmd)
	}
	return nil
}

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintf(os.Stderr, "ошибка: %v\n", err)
		os.Exit(2)
	}
}
